using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class BroadcastTransfer(MigrationPlanner planner, TextWriter output)
{
    private const int AmsSource = 1;
    private const int MuxSource = 2;
    private const int RmsV2Source = 3;
    private const int GenericSource = 100;

    private static readonly string[] _audit = ["CreatedBy", "CreatedTime", "LastUpdatedBy", "LastUpdatedTime"];

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "open source and target Broadcast databases";
        try
        {
            await using var source = new SqlConnection(configuration.Source.Broadcast.ConnectionString);
            await using var target = new SqlConnection(configuration.Target.Broadcast.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "Broadcast", cancellationToken);

            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var sourceDb = new RmpConfigurationDatabase(read);
            var targetDb = new RmpConfigurationDatabase(write);

            step = "check customer registrations and live source references";
            await RequireCustomerAsync(sourceDb, configuration.Source.CustomerId, "Source", cancellationToken);
            await RequireCustomerAsync(targetDb, configuration.Target.CustomerId, "Target", cancellationToken);
            long omittedHistory = await CheckReferencesAsync(sourceDb, configuration.Source.CustomerId, cancellationToken);

            step = "stage Broadcast records";
            TenantInsertTable[] tables = GetTables(configuration.Source.CustomerId);
            foreach (TenantInsertTable table in tables)
            {
                step = $"stage {table.Table.Name}";
                await RmpTenantStaging.StageAsync(table.Table, read, write, cancellationToken);
            }

            step = "map sites, accounts and live resources";
            if (await HasChannelsAsync(targetDb, cancellationToken))
            {
                await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
                await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
                await sourceGlobal.OpenAsync(cancellationToken);
                await targetGlobal.OpenAsync(cancellationToken);
                var sites = await RmpTenantStaging.MapSitesAsync(sourceGlobal, targetGlobal, configuration, cancellationToken);
                await RmpTenantStaging.StageMapAsync(write, "#BroadcastSites", sites, cancellationToken);
                await targetDb.ExecuteAsync("""
                    IF EXISTS (SELECT [SiteId] FROM [#LiveChannel] EXCEPT SELECT [SourceId] FROM [#BroadcastSites])
                        THROW 51701, 'A Broadcast live channel has no target site mapping.', 1;

                    UPDATE [channel] SET [SiteId] = [site].[TargetId]
                    FROM [#LiveChannel] AS [channel]
                    INNER JOIN [#BroadcastSites] AS [site] ON [site].[SourceId] = [channel].[SiteId];
                    """, cancellationToken);
            }

            await PrepareSourcesAsync(sourceDb, targetDb, write, configuration, cancellationToken);
            await targetDb.ExecuteAsync("""
                UPDATE [#LiveSource] SET [CustomerId] = @customerId;
                UPDATE [#SimulcastTarget] SET [CustomerId] = @customerId;
                UPDATE [#LiveStream] SET [CustomerId] = @customerId;
                UPDATE [#LiveChannel] SET [CustomerId] = @customerId;
                UPDATE [#LiveStreamTemplate] SET [CustomerId] = @customerId;

                -- Keep the channel or template when its optional default source was deleted.
                UPDATE [channel] SET [DefaultLiveSourceId] = NULL
                FROM [#LiveChannel] AS [channel]
                WHERE NOT EXISTS (SELECT 1 FROM [#LiveSource] AS [source] WHERE [source].[SourceId] = [channel].[DefaultLiveSourceId]);

                UPDATE [template] SET [LiveSourceId] = NULL
                FROM [#LiveStreamTemplate] AS [template]
                WHERE NOT EXISTS (SELECT 1 FROM [#LiveSource] AS [source] WHERE [source].[SourceId] = [template].[LiveSourceId]);
                """, cancellationToken, ("customerId", configuration.Target.CustomerId));
            await read.CommitAsync(cancellationToken);

            var counts = new List<(string Table, long Inserted)>();
            foreach (TenantInsertTable table in tables)
            {
                step = $"apply {table.Table.Name}";
                long inserted = await RmpTenantInsert.InsertAsync(write, table, cancellationToken);
                counts.Add((table.Table.Name, inserted));
            }

            step = "commit target Broadcast";
            await write.CommitAsync(cancellationToken);
            foreach ((string table, long inserted) in counts)
            {
                await output.WriteLineAsync($"  {table}: {inserted} inserted");
            }

            if (omittedHistory > 0)
            {
                await output.WriteLineAsync($"  Finished streams skipped because their source was deleted: {omittedHistory}");
            }
        }
        catch (SqlException exception) when (exception.Number is 51701 or 51702 or 51703 or 51704)
        {
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception) when (exception.Number is 51203 or 2601 or 2627)
        {
            throw new PlanException($"Broadcast could not {step}: a target key conflicts with the source.");
        }
        catch (SqlException exception)
        {
            throw new PlanException($"Broadcast could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"Broadcast could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static TenantInsertTable[] GetTables(int customerId)
    {
        string customer = customerId.ToString(CultureInfo.InvariantCulture);
        const string active = "[DeletedTime] IS NULL";

        string Scope(string table, string id, string filter = "") =>
            $"EXISTS (SELECT 1 FROM [ls].[{table}] AS [parent] WHERE [parent].[Id] = {id} AND [parent].[CustomerId] = {customer}{filter})";

        string liveSource = $" AND [parent].{active}";
        string streamSource = Scope("LiveSource", "[stream].[LiveSourceId]", liveSource);
        string stream = $"EXISTS (SELECT 1 FROM [ls].[LiveStream] AS [stream] WHERE [stream].[Id] = [source].[LiveStreamId] "
            + $"AND [stream].[CustomerId] = {customer} AND {streamSource})";
        string channel = Scope("LiveChannel", "[source].[LiveChannelId]", $" AND [parent].{active}");
        string simulcast = Scope("SimulcastTarget", "[source].[SimulcastTargetId]");
        string template = Scope("LiveStreamTemplate", "[source].[LiveStreamTemplateId]");

        TenantInsertTable Item(string name, string[] columns, string extra = "") => new(
            new StageTable(name, $"#{name}", ["CustomerId", .. _audit, .. columns], IncludeSourceId: true,
                SourcePredicate: $"[source].[CustomerId] = {customer}{extra}", Schema: "ls"),
            ["Id"], PreserveIdentity: true);

        static TenantInsertTable Link(string name, string[] key, string filter, bool addedOn = false) => new(
            new StageTable(name, $"#{name}", addedOn ? [.. key, "AddedOn"] : key, SourcePredicate: filter, Schema: "ls"), key);

        return
        [
            Item("LiveSource", ["AmsAccountId", "LiveEventName", "Type", "Title", "Description", "Data"], $" AND {active}"),
            Item("SimulcastTarget", ["DestinationType", "Title", "Description", "IngestUrl", "StreamKey"]),
            Item("LiveChannel", ["Title", "Description", "Path", "SiteId", "DefaultLiveSourceId", "EmailsForQuestions",
                "AllowEmbedding", "ConvertToVOD", "PublishImmediately", "HasCustomSplashImage", "HasLogoImage", "HasBannerImage",
                "BrandingHeader", "Privacy", "Indexing", "Language", "IsFeatured", "PlaylistId"], $" AND {active}"),
            Item("LiveStreamTemplate", ["TemplateName", "Title", "Description", "LiveSourceId", "TimeZoneId", "Duration",
                "PreviewAutoStart", "LiveAutoStart", "Indexing", "Language", "PublishImmediately", "ConvertToVOD", "HasCustomSplashImage"]),
            // Service Bus sequence numbers and RMS run state are local to the source environment.
            Item("LiveStream", ["Title", "Description", "LiveSourceId", "Alias", "TimeZoneId", "ScheduledStart", "Duration",
                "PreviewStartTime", "PreviewEndTime", "LiveStartTime", "LiveEndTime", "PreviewAutoStart", "LiveAutoStart", "Indexing",
                "Language", "PublishImmediately", "ConvertToVOD", "GenerateMeetingMinutes", "HasCustomSplashImage", "OverlayEnabled",
                "OverlayText", "OverlayBackgroundColor", "OverlayTextColor", "OverlayTextSpeed", "MediaId", "StreamAccessCode"],
                $" AND {Scope("LiveSource", "[source].[LiveSourceId]", liveSource)}"),
            Link("LiveStream2Channel", ["LiveStreamId", "LiveChannelId"], $"{stream} AND {channel}"),
            Link("LiveStreamTemplate2Channel", ["LiveStreamTemplateId", "LiveChannelId"], $"{template} AND {channel}"),
            Link("LiveChannel2SimulcastTarget", ["LiveChannelId", "SimulcastTargetId"], $"{channel} AND {simulcast}", addedOn: true),
            Link("LiveStream2SimulcastTarget", ["LiveStreamId", "SimulcastTargetId"], $"{stream} AND {simulcast}", addedOn: true),
        ];
    }

    private static async Task RequireCustomerAsync(
        RmpConfigurationDatabase database, int customerId, string environment, CancellationToken cancellationToken)
    {
        var rows = await database.ReadAsync(
            "SELECT [Id] FROM [ls].[Customer] WHERE [Id] = @customerId;", cancellationToken, ("customerId", customerId));
        if (rows.Count != 1)
        {
            throw new PlanException($"{environment} Broadcast has no registered customer {customerId}.");
        }
    }

    private static async Task<bool> HasChannelsAsync(RmpConfigurationDatabase target, CancellationToken cancellationToken)
    {
        var rows = await target.ReadAsync("SELECT TOP (1) [SourceId] FROM [#LiveChannel];", cancellationToken);
        return rows.Count != 0;
    }

    private static async Task<long> CheckReferencesAsync(
        RmpConfigurationDatabase source, int customerId, CancellationToken cancellationToken)
    {
        var rows = await source.ReadAsync("""
            IF EXISTS (
                SELECT 1 FROM [ls].[LiveStream] AS [stream]
                LEFT JOIN [ls].[LiveSource] AS [source] ON [source].[Id] = [stream].[LiveSourceId]
                WHERE [stream].[CustomerId] = @customerId
                    AND ([source].[Id] IS NULL OR [source].[CustomerId] <> @customerId
                        OR ([source].[DeletedTime] IS NOT NULL AND ([stream].[LiveStartTime] IS NULL OR [stream].[LiveEndTime] IS NULL)))
            )
                THROW 51702, 'A Broadcast stream has a missing, foreign or deleted required live source.', 1;

            IF EXISTS (
                SELECT 1 FROM [ls].[LiveStream] AS [stream]
                WHERE [stream].[CustomerId] = @customerId AND (
                    ([stream].[LiveStartTime] IS NOT NULL AND [stream].[LiveEndTime] IS NULL)
                    OR ([stream].[LiveStartTime] IS NULL AND [stream].[PreviewStartTime] IS NOT NULL AND [stream].[PreviewEndTime] IS NULL))
            )
                THROW 51703, 'Stop active Broadcast streams before applying the migration.', 1;

            IF EXISTS (
                SELECT 1 FROM (
                    SELECT [DefaultLiveSourceId] AS [LiveSourceId]
                    FROM [ls].[LiveChannel] WHERE [CustomerId] = @customerId AND [DeletedTime] IS NULL
                    UNION ALL
                    SELECT [LiveSourceId] FROM [ls].[LiveStreamTemplate] WHERE [CustomerId] = @customerId
                ) AS [reference]
                LEFT JOIN [ls].[LiveSource] AS [source] ON [source].[Id] = [reference].[LiveSourceId]
                WHERE [reference].[LiveSourceId] IS NOT NULL
                    AND ([source].[Id] IS NULL OR [source].[CustomerId] <> @customerId)
            )
                THROW 51704, 'A Broadcast channel or template references a missing or foreign live source.', 1;

            SELECT COUNT_BIG(*) AS [Skipped]
            FROM [ls].[LiveStream] AS [stream]
            INNER JOIN [ls].[LiveSource] AS [source] ON [source].[Id] = [stream].[LiveSourceId]
            WHERE [stream].[CustomerId] = @customerId AND [source].[DeletedTime] IS NOT NULL;
            """, cancellationToken, ("customerId", customerId));
        return (long)rows[0]["Skipped"];
    }

    private async Task PrepareSourcesAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        SqlTransaction write,
        MigrationConfiguration configuration,
        CancellationToken cancellationToken)
    {
        var rows = await target.ReadAsync("""
            SELECT [SourceId], [Type], [AmsAccountId], [LiveEventName], [Data] FROM [#LiveSource];
            """, cancellationToken);
        var sourceAccounts = await source.ReadAsync("""
            SELECT [Id], [Name] FROM [ls].[AmsAccount] WHERE [CustomerId] = @customerId;
            """, cancellationToken, ("customerId", configuration.Source.CustomerId));
        var targetAccounts = await target.ReadAsync("""
            SELECT [Id], [Name], [ResourceGroup], [SubscriptionId],
                CAST(CASE WHEN NULLIF(LTRIM(RTRIM([MuxToken])), '') IS NOT NULL THEN 1 ELSE 0 END AS bit) AS [HasMux]
            FROM [ls].[AmsAccount] WHERE [CustomerId] = @customerId;
            """, cancellationToken, ("customerId", configuration.Target.CustomerId));
        var sourceNames = sourceAccounts.ToDictionary(row => (long)row["Id"], row => row["Name"] as string);
        static bool Same(string? first, object second) =>
            StringComparer.OrdinalIgnoreCase.Equals(first, second as string);

        var mappedSources = new HashSet<long>();
        var mappedAccounts = new HashSet<long>();
        using var data = new DataTable();
        data.Columns.Add("SourceId", typeof(long));
        data.Columns.Add("Data", typeof(string));
        data.Columns.Add("LiveEventName", typeof(string));
        data.Columns.Add("AmsAccountId", typeof(long));

        var groups = rows.GroupBy(row => row["AmsAccountId"] as long?).ToArray();
        int accountCount = groups.Count(group => group.Key.HasValue);
        foreach (var group in groups)
        {
            Dictionary<string, object>? destination = null;
            if (group.Key is long sourceAccountId)
            {
                if (!sourceNames.TryGetValue(sourceAccountId, out string? name))
                {
                    throw new PlanException($"Broadcast account {sourceAccountId} does not belong to the source customer.");
                }

                var matches = targetAccounts.Where(row => !string.IsNullOrWhiteSpace(name) && Same(name, row["Name"])).ToArray();
                if (matches.Length == 0 && accountCount == 1)
                {
                    // Retain the seeded-account lookup when an existing single-account migration uses different names.
                    if (group.Any(row => (int)row["Type"] is AmsSource or RmsV2Source))
                    {
                        var rms = await planner.ResolveRmsAccountAsync("Target", configuration.Target, cancellationToken);
                        matches = targetAccounts.Where(row => Same(rms.Name, row["Name"])
                            && Same(rms.ResourceGroup, row["ResourceGroup"])
                            && Same(rms.SubscriptionId, row["SubscriptionId"])).ToArray();
                    }
                    else
                    {
                        matches = targetAccounts.ToArray();
                    }
                }

                if (matches.Length != 1 || !mappedAccounts.Add((long)matches[0]["Id"]))
                {
                    throw new PlanException($"Broadcast source account {sourceAccountId} ({name}) needs a distinct matching target account.");
                }

                destination = matches[0];
            }

            var eventNames = new Dictionary<string, int>(StringComparer.Ordinal);
            foreach (var row in group)
            {
                long sourceId = (long)row["SourceId"];
                int type = (int)row["Type"];
                string? eventName = row["LiveEventName"] as string;
                if (type is not (AmsSource or RmsV2Source or MuxSource or GenericSource))
                {
                    throw new PlanException($"Broadcast live source {sourceId} has an unsupported provider.");
                }

                if (destination is null && type != GenericSource)
                {
                    throw new PlanException($"Broadcast live source {sourceId} has no source account.");
                }

                if (type == MuxSource && !(bool)destination!["HasMux"])
                {
                    throw new PlanException($"Target Broadcast account {destination["Name"]} needs a Mux token.");
                }

                if (type is AmsSource or RmsV2Source)
                {
                    if (configuration.BroadcastRmsLiveEvents.TryGetValue(sourceId, out string? mappedName))
                    {
                        eventName = mappedName;
                        mappedSources.Add(sourceId);
                    }

                    if (string.IsNullOrWhiteSpace(eventName) || !eventNames.TryAdd(eventName, type))
                    {
                        throw new PlanException($"Broadcast live sources must map to distinct RMS event names within account {destination!["Name"]}.");
                    }
                }

                data.Rows.Add(sourceId, PrepareSourceData(row["Data"], type, eventName),
                    (object?)eventName ?? DBNull.Value, destination?["Id"] ?? DBNull.Value);
            }

            if (eventNames.Count != 0)
            {
                await RequireRmsEventsAsync(configuration.Target, destination!, eventNames, cancellationToken);
            }
        }

        if (mappedSources.Count != configuration.BroadcastRmsLiveEvents.Count)
        {
            throw new PlanException("broadcastRmsLiveEvents includes an ID outside the active RMS live sources of the selected customer.");
        }

        await target.ExecuteAsync("""
            SELECT TOP (0) [SourceId], [Data], [LiveEventName], [AmsAccountId] INTO [#BroadcastSourceData] FROM [#LiveSource];
            """, cancellationToken);
        await RmpTenantStaging.StageRowsAsync(write, "#BroadcastSourceData", data, cancellationToken);
        await target.ExecuteAsync("""
            UPDATE [source] SET [Data] = [clean].[Data], [LiveEventName] = [clean].[LiveEventName], [AmsAccountId] = [clean].[AmsAccountId]
            FROM [#LiveSource] AS [source]
            INNER JOIN [#BroadcastSourceData] AS [clean] ON [clean].[SourceId] = [source].[SourceId];
            """, cancellationToken);
    }

    private static string PrepareSourceData(object value, int type, string? eventName)
    {
        try
        {
            if (value is not string json || JsonNode.Parse(json) is not JsonObject data)
            {
                throw new PlanException("A Broadcast live source has no valid settings object.");
            }

            if (data["Status"] is JsonValue status && status.TryGetValue<int>(out int state) && state is not (0 or 4))
            {
                throw new PlanException("Stop active Broadcast live sources before applying the migration.");
            }

            // Broadcast loads the customer and account from SQL. The JSON can hold stale credentials and runtime state.
            foreach (string field in new[] { "Customer", "AmsAccount", "Broadcast", "EventGridEvents", "StatusChange" })
            {
                data.Remove(field);
            }

            if (type is AmsSource or RmsV2Source)
            {
                if (data["Input"] is JsonObject input)
                {
                    input.Remove("AccessToken");
                    input.Remove("Endpoints");
                }

                if (data["Preview"] is JsonObject preview)
                {
                    preview.Remove("Endpoints");
                    preview.Remove("PreviewLocator");
                }
            }

            data["LiveEventName"] = eventName;
            return data.ToJsonString();
        }
        catch (JsonException)
        {
            throw new PlanException("A Broadcast live source has invalid settings JSON.");
        }
    }

    private static async Task RequireRmsEventsAsync(
        EnvironmentConfiguration target, Dictionary<string, object> account, Dictionary<string, int> names, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(target.Rms.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await using var find = new SqlCommand("""
            SELECT [MediaServiceId] FROM [dbo].[Account]
            WHERE [Name] = @name AND [ResourceGroup] = @resourceGroup AND [SubscriptionId] = @subscriptionId;
            """, connection) { CommandTimeout = 120 };
        find.Parameters.Add("@name", SqlDbType.NVarChar, 256).Value = account["Name"];
        find.Parameters.Add("@resourceGroup", SqlDbType.NVarChar, 256).Value = account["ResourceGroup"];
        find.Parameters.Add("@subscriptionId", SqlDbType.NVarChar, 256).Value = account["SubscriptionId"];
        Guid accountId;
        await using (SqlDataReader matches = await find.ExecuteReaderAsync(cancellationToken))
        {
            if (!await matches.ReadAsync(cancellationToken))
            {
                throw new PlanException($"Target Broadcast account {account["Name"]} has no matching RMS account for its {names.Count} live event(s).");
            }

            accountId = matches.GetGuid(0);
            if (await matches.ReadAsync(cancellationToken))
            {
                throw new PlanException($"Target Broadcast account {account["Name"]} matches more than one RMS account.");
            }
        }

        const string sql = """
            SELECT [Name], CAST(CASE WHEN
                JSON_VALUE([Properties_Input], '$.liveApiVersion') = '2'
                OR JSON_VALUE([Properties_Input], '$.universalIngest') = 'true'
                THEN 1 ELSE 0 END AS bit)
            FROM [dbo].[LiveEvents]
            WHERE [AccountId] = @accountId AND [Properties_ResourceState] = 1;
            """;
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = accountId;
        await using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string name = reader.GetString(0);
            if (names.TryGetValue(name, out int type) && (type == RmsV2Source) == reader.GetBoolean(1))
            {
                names.Remove(name);
            }
        }

        if (names.Count != 0)
        {
            throw new PlanException($"Target RMS account {account["Name"]} is missing {names.Count} required stopped live event(s). Provision them before applying Broadcast.");
        }
    }
}
