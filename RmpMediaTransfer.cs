using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpMediaTransfer(MigrationPlanner planner, TextWriter output)
{
    internal const int PlaylistMediaFlag = 33;

    private static readonly TenantInsertTable[] _tables =
    [
        new(new StageTable("MediaItem", "#SourceMedia",
        [
            "Title", "Description", "CreatedDate", "RecordingDate", "LiveStreamId", "LiveChannelId", "IPAddress",
            "ThumbFileName", "LanguageId", "UserName", "AssetContainerName", "AmsStreamBaseUrl",
            "AmsStreamUrlExpirationDate", "Duration_sec", "MediaType", "Unique", "Alias", "DeletedOn", "DeletedBy",
        ], IncludeSourceId: true, SourcePredicate: NonLive("source")), ["Id"], PreserveIdentity: true),

        new(new StageTable("MediaItemOptions", "#SourceMediaOptions",
        [
            "IsEnabled", "IsComments", "IsRatings", "IsEmbedable", "IsSecureEmbedEnabled", "IsDownloadable",
            "IsDeleted", "Privacy", "PublishOn", "ExpiresOn", "IsExternalViewing", "IsSyndication",
            "HideRelatedMedia", "IsRetentionPolicy",
        ], IncludeSourceId: true, SourcePredicate: ForNonLiveMedia("Id")), ["Id"], "#SourceMedia"),

        new(new StageTable("Site2MediaItem", "#SourceMediaSites",
            ["SiteId", "MediaItemId", "IsFeatured", "IsReviewed"],
            SourcePredicate: ForNonLiveMedia("MediaItemId")), ["MediaItemId", "SiteId"], "#SourceMedia"),
    ];

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "resolve the Tenant databases";
        try
        {
            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            SqlConnectionStringBuilder sourceTenant = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            SqlConnectionStringBuilder targetTenant = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);

            await using var source = new SqlConnection(sourceTenant.ConnectionString);
            await using var target = new SqlConnection(targetTenant.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "RMP Tenant", cancellationToken);

            step = "map sites";
            Dictionary<int, int> sites = await RmpTenantStaging.MapSitesAsync(
                sourceGlobal, targetGlobal, configuration, cancellationToken);

            // A stable source inventory keeps options and publication links aligned with media rows.
            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var sourceDatabase = new RmpConfigurationDatabase(read);
            var targetDatabase = new RmpConfigurationDatabase(write);

            step = "map sites and languages";
            await RmpTenantStaging.StageMapAsync(write, "#SiteMap", sites, cancellationToken);
            await RmpTenantStaging.StageMapAsync(write, "#LanguageMap",
                await RmpTenantStaging.MapLookupAsync(sourceDatabase, targetDatabase, "Language", "Abbreviation", cancellationToken),
                cancellationToken);

            HashSet<string> sourceOptionColumns = await sourceDatabase.GetColumnsAsync("MediaItemOptions", cancellationToken);
            // The Secure Embed schema migration gives pre-existing media this flag's false default.
            Dictionary<string, string>? optionDefaults = sourceOptionColumns.Contains("IsSecureEmbedEnabled")
                ? null
                : new Dictionary<string, string> { ["IsSecureEmbedEnabled"] = "CAST(0 AS bit)" };

            foreach (TenantInsertTable table in _tables)
            {
                step = $"stage {table.Table.Name}";
                await RmpTenantStaging.StageAsync(table.Table, read, write, cancellationToken,
                    table.Table.Name == "MediaItemOptions" ? optionDefaults : null);
            }

            step = "count media reserved for Broadcast";
            await using SqlCommand deferred = RmpTenantStaging.Command(read, $"""
                SELECT COUNT_BIG(*) FROM [dbo].[MediaItem] AS [source] WHERE NOT ({NonLive("source")});
                """);
            var deferredCount = (long)(await deferred.ExecuteScalarAsync(cancellationToken))!;
            await read.CommitAsync(cancellationToken);

            step = "validate media owners, options and target references";
            await MapReferencesAsync(write, cancellationToken);

            step = "verify migrated RMS locators";
            (int verified, int unverified) = await VerifyPlaybackAsync(write, configuration, cancellationToken);

            var counts = new List<(string Table, long Inserted)>();
            foreach (TenantInsertTable table in _tables)
            {
                step = $"apply {table.Table.Name}";
                long inserted = await RmpTenantInsert.InsertAsync(write, table, cancellationToken);
                counts.Add((table.Table.Name, inserted));
            }

            step = "commit target Tenant";
            await write.CommitAsync(cancellationToken);

            foreach ((string table, long inserted) in counts)
            {
                await output.WriteLineAsync($"  {table}: {inserted} inserted");
            }

            await output.WriteLineAsync($"  Broadcast-linked media deferred: {deferredCount}");
            await output.WriteLineAsync($"  RMS playback URLs checked: {verified}; outside the locator check: {unverified}");
        }
        catch (SqlException exception) when (exception.Number == 51203 || exception.Number is 2601 or 2627)
        {
            throw new PlanException($"RMP media could not {step}: an existing target key contains different data.");
        }
        catch (SqlException exception) when (exception.Number == 51204)
        {
            throw new PlanException($"RMP media could not {step}: an existing publication link is absent from the source.");
        }
        catch (SqlException exception) when (exception.Number is >= 51301 and <= 51304)
        {
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP media could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP media could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    internal static string NonLive(string alias) => $"[{alias}].[LiveStreamId] IS NULL AND [{alias}].[LiveChannelId] IS NULL";

    internal static string ForNonLiveMedia(string key, string alias = "source") =>
        $"EXISTS (SELECT 1 FROM [dbo].[MediaItem] AS [media] WHERE [media].[Id] = [{alias}].[{key}] AND {NonLive("media")})";

    private static async Task MapReferencesAsync(SqlTransaction transaction, CancellationToken cancellationToken)
    {
        const string sql = """
            CREATE UNIQUE CLUSTERED INDEX [MigrationMediaId] ON [#SourceMedia] ([SourceId]);
            CREATE UNIQUE CLUSTERED INDEX [MigrationMediaOptionId] ON [#SourceMediaOptions] ([SourceId]);
            CREATE UNIQUE CLUSTERED INDEX [MigrationMediaSite] ON [#SourceMediaSites] ([MediaItemId], [SiteId]);

            IF EXISTS (
                SELECT [UserName] FROM [#SourceMedia] EXCEPT SELECT [UserName] FROM [dbo].[User]
            )
                THROW 51301, 'A source media owner is missing in the target Tenant.', 1;

            IF EXISTS (
                SELECT [LanguageId] FROM [#SourceMedia] WHERE [LanguageId] IS NOT NULL
                EXCEPT SELECT [SourceId] FROM [#LanguageMap]
            )
                THROW 51302, 'A source media language has no mapping in the target Tenant.', 1;

            IF EXISTS (
                SELECT [SiteId] FROM [#SourceMediaSites]
                EXCEPT SELECT [map].[SourceId] FROM [#SiteMap] AS [map]
                INNER JOIN [dbo].[Site] AS [site] ON [site].[Id] = [map].[TargetId]
            )
                THROW 51303, 'A source media publication site has no mapping in the target Tenant.', 1;

            -- RMP consumes publication and privacy settings from the required MediaItemOptions row.
            IF EXISTS (
                SELECT [SourceId] FROM [#SourceMedia] EXCEPT SELECT [SourceId] FROM [#SourceMediaOptions]
            )
                THROW 51304, 'A source media item is missing its MediaItemOptions row.', 1;

            UPDATE [media] SET [LanguageId] = [map].[TargetId]
            FROM [#SourceMedia] AS [media] INNER JOIN [#LanguageMap] AS [map] ON [map].[SourceId] = [media].[LanguageId];

            UPDATE [media] SET [UserName] = [owner].[UserName]
            FROM [#SourceMedia] AS [media] INNER JOIN [dbo].[User] AS [owner] ON [owner].[UserName] = [media].[UserName];

            UPDATE [publication] SET [SiteId] = [map].[TargetId]
            FROM [#SourceMediaSites] AS [publication] INNER JOIN [#SiteMap] AS [map] ON [map].[SourceId] = [publication].[SiteId];
            """;
        await using SqlCommand command = RmpTenantStaging.Command(transaction, sql);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<(int Verified, int Unverified)> VerifyPlaybackAsync(
        SqlTransaction targetTenant, MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        var candidates = new List<(long MediaId, Guid Locator)>();
        var uncheckedUrls = 0;
        await using (SqlCommand command = RmpTenantStaging.Command(targetTenant, """
            SELECT [SourceId], [AmsStreamBaseUrl] FROM [#SourceMedia] WHERE NULLIF(TRIM([AmsStreamBaseUrl]), N'') IS NOT NULL;
            """))
        await using (SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await rows.ReadAsync(cancellationToken))
            {
                if (TryGetLocator(rows.GetString(1), out Guid id))
                {
                    candidates.Add((rows.GetInt64(0), id));
                }
                else
                {
                    uncheckedUrls++;
                }
            }
        }

        if (candidates.Count == 0)
        {
            return (0, uncheckedUrls);
        }

        MigrationPlanner.RmsAccount sourceAccount =
            await planner.ResolveRmsAccountAsync("Source", configuration.Source, cancellationToken);
        MigrationPlanner.RmsAccount targetAccount =
            await planner.ResolveRmsAccountAsync("Target", configuration.Target, cancellationToken);
        Dictionary<Guid, Guid> sourceLocators = await ReadLocatorsAsync(configuration.Source.Rms, sourceAccount.Id, cancellationToken);
        Dictionary<Guid, Guid> targetLocators = await ReadLocatorsAsync(configuration.Target.Rms, targetAccount.Id, cancellationToken);

        var verified = 0;
        foreach ((long mediaId, Guid locator) in candidates)
        {
            if (!sourceLocators.TryGetValue(locator, out Guid sourceAsset))
            {
                uncheckedUrls++;
                continue;
            }

            if (!targetLocators.TryGetValue(locator, out Guid targetAsset) || targetAsset != sourceAsset)
            {
                throw new PlanException($"Target RMS is missing the matching locator and asset for RMP media {mediaId} (locator {locator}).");
            }

            verified++;
        }

        return (verified, uncheckedUrls);
    }

    private static bool TryGetLocator(string value, out Guid locatorId)
    {
        locatorId = Guid.Empty;
        if (!Uri.TryCreate(value, UriKind.Absolute, out Uri? uri) || uri.Scheme is not ("http" or "https"))
        {
            return false;
        }

        string path = uri.AbsolutePath.TrimStart('/');
        int delimiter = path.IndexOf('/');
        return delimiter > 0 && Guid.TryParseExact(path.AsSpan(0, delimiter), "D", out locatorId);
    }

    private static async Task<Dictionary<Guid, Guid>> ReadLocatorsAsync(
        SqlConnectionStringBuilder settings, Guid accountId, CancellationToken cancellationToken)
    {
        // The locator and its asset must both belong to the RMS account selected for this migration.
        const string sql = """
            SELECT [locator].[StreamingLocatorId], [locator].[AssetId]
            FROM [dbo].[StreamingLocators] AS [locator]
            INNER JOIN [dbo].[Assets] AS [asset] ON [asset].[AssetId] = [locator].[AssetId]
                AND [asset].[AccountId] = [locator].[AccountId]
            WHERE [locator].[AccountId] = @accountId;
            """;
        await using var connection = new SqlConnection(settings.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = accountId;
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        var locators = new Dictionary<Guid, Guid>();
        while (await rows.ReadAsync(cancellationToken))
        {
            locators.Add(rows.GetGuid(0), rows.GetGuid(1));
        }

        return locators;
    }
}
