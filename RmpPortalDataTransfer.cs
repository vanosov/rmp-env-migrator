using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpPortalDataTransfer(TextWriter output)
{
    private const byte PlaylistCarouselType = 5;
    private const byte SearchIdType = 6;

    private static readonly TenantInsertTable _followers =
        new(new StageTable("Follower2User", "#Followers", ["UserName", "Follower", "FollowType", "AddedDate"]),
            ["UserName", "Follower"]);

    private static readonly TenantInsertTable _additionalCarousels =
        new(new StageTable("MediaCarousel", "#AdditionalCarousels",
            ["Keyword", "DisplayName", "Type", "Order", "Data", "IsEnabled", "CreatedDate", "CreatedBy"], IncludeSourceId: true),
            ["Id"], PreserveIdentity: true);

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "resolve the Tenant databases";
        try
        {
            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            SqlConnectionStringBuilder sourceSettings = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            SqlConnectionStringBuilder targetSettings = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);
            await using var source = new SqlConnection(sourceSettings.ConnectionString);
            await using var target = new SqlConnection(targetSettings.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "RMP Tenant", cancellationToken);

            step = "map sites for advanced search";
            Dictionary<int, int> sites = await RmpTenantStaging.MapSitesAsync(sourceGlobal, targetGlobal, configuration, cancellationToken);

            // Keep all four source tables consistent while staging them and merge in one target transaction.
            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var sourceDb = new RmpConfigurationDatabase(read);
            var targetDb = new RmpConfigurationDatabase(write);

            step = "stage followers";
            await RmpTenantStaging.StageAsync(_followers.Table, read, write, cancellationToken);

            step = "stage search fields and predefined values";
            var fields = new StageTable("SearchFields", "#SearchFields",
                ["Name", "DisplayName", "Type", "Comparers", "HasLanguage", "LookupPath", "ForbidArbitraryValue", "IsEnabled"]);
            await RmpTenantStaging.StageAsync(fields, read, write, cancellationToken);
            await StageSearchValuesAsync(sourceDb, targetDb, write, configuration, sites, cancellationToken);

            step = "stage carousels";
            await StageCarouselsAsync(sourceDb, targetDb, write, configuration, cancellationToken);
            await read.CommitAsync(cancellationToken);

            step = "apply followers";
            long followers = await RmpTenantInsert.InsertAsync(write, _followers, cancellationToken);
            step = "apply search fields and predefined values";
            await ApplySearchAsync(targetDb, cancellationToken);
            step = "apply seeded and custom carousels";
            await ApplySeededCarouselsAsync(targetDb, cancellationToken);
            long carousels = await RmpTenantInsert.InsertAsync(write, _additionalCarousels, cancellationToken);

            step = "commit target Tenant";
            await write.CommitAsync(cancellationToken);
            await output.WriteLineAsync(
                $"RMP portal data applied: {followers} new follows, search fields and values synchronized, "
                + $"seeded carousels synchronized and {carousels} additional carousels inserted.");
        }
        catch (SqlException exception) when (exception.Number is 51203 or 2601 or 2627)
        {
            throw new PlanException($"RMP portal data could not {step}: an existing target key contains different data.");
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP portal data could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP portal data could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static async Task StageSearchValuesAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        SqlTransaction write,
        MigrationConfiguration configuration,
        Dictionary<int, int> sites,
        CancellationToken cancellationToken)
    {
        List<Dictionary<string, object>> values = await source.ReadAsync("""
            SELECT [entry].[SearchFieldName], [entry].[Value], [field].[Type]
            FROM [dbo].[SearchFieldPredefinedValues] AS [entry]
            LEFT JOIN [dbo].[SearchFields] AS [field] ON [field].[Name] = [entry].[SearchFieldName];
            """, cancellationToken);
        var sourceDefault = RmpPublicIds.Default(configuration.Source.CustomerId);
        var targetDefault = RmpPublicIds.Default(configuration.Target.CustomerId);
        var application = RmpPublicIds.Application();

        using var rows = new DataTable();
        rows.Columns.Add("SearchFieldName", typeof(string));
        rows.Columns.Add("Value", typeof(string));
        var seen = new HashSet<(string? Field, string Value)>();
        foreach (Dictionary<string, object> entry in values)
        {
            string? field = entry["SearchFieldName"] as string;
            var value = (string)entry["Value"];
            if (entry["Type"] is byte type && type == SearchIdType)
            {
                if (StringComparer.OrdinalIgnoreCase.Equals(field, "Site"))
                {
                    if (application.Decode(value) is not [int id] || !sites.TryGetValue(id, out int targetSite))
                    {
                        throw new PlanException("A predefined search site has no target mapping.");
                    }

                    value = application.Encode(targetSite);
                }
                else if (StringComparer.OrdinalIgnoreCase.Equals(field, "Group")
                    || StringComparer.OrdinalIgnoreCase.Equals(field, "Category")
                    || StringComparer.OrdinalIgnoreCase.Equals(field, "Tag"))
                {
                    // The structure and media passes retain these numeric IDs.
                    if (sourceDefault.DecodeLong(value) is not [long id] || id <= 0)
                    {
                        throw new PlanException($"A predefined search value for {field} has an invalid source ID.");
                    }

                    value = targetDefault.EncodeLong(id);
                }
            }

            if (seen.Add((field, value)))
            {
                rows.Rows.Add(entry["SearchFieldName"], value);
            }
        }

        await target.ExecuteAsync(
            "SELECT TOP (0) [SearchFieldName], [Value] INTO [#SearchValues] FROM [dbo].[SearchFieldPredefinedValues];",
            cancellationToken);
        await RmpTenantStaging.StageRowsAsync(write, "#SearchValues", rows, cancellationToken);
    }

    private static async Task StageCarouselsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        SqlTransaction write,
        MigrationConfiguration configuration,
        CancellationToken cancellationToken)
    {
        const string columns = "[Keyword], [DisplayName], [Type], [Order], [Data], [IsEnabled], [CreatedDate], [CreatedBy]";
        List<Dictionary<string, object>> carousels = await source.ReadAsync(
            $"SELECT [Id], {columns} FROM [dbo].[MediaCarousel];", cancellationToken);

        var sourceIds = RmpPublicIds.Media(configuration.Source.CustomerId);
        var targetIds = RmpPublicIds.Media(configuration.Target.CustomerId);
        using var rows = new DataTable();
        rows.Columns.Add("SourceId", typeof(long));
        rows.Columns.Add("Keyword", typeof(string));
        rows.Columns.Add("DisplayName", typeof(string));
        rows.Columns.Add("Type", typeof(byte));
        rows.Columns.Add("Order", typeof(int));
        rows.Columns.Add("Data", typeof(string));
        rows.Columns.Add("IsEnabled", typeof(bool));
        rows.Columns.Add("CreatedDate", typeof(DateTime));
        rows.Columns.Add("CreatedBy", typeof(string));

        foreach (Dictionary<string, object> carousel in carousels)
        {
            var type = (byte)carousel["Type"];
            object data = carousel["Data"];
            if (type == PlaylistCarouselType)
            {
                if (data is not string encoded || sourceIds.DecodeLong(encoded) is not [long playlist] || playlist <= 0)
                {
                    throw new PlanException($"Source carousel {carousel["Id"]} does not contain a valid playlist ID.");
                }

                List<Dictionary<string, object>> targetPlaylist = await target.ReadAsync(
                    "SELECT [Id] FROM [dbo].[MediaItem] WHERE [Id] = @id AND ([MediaType] & @flag) = @flag;",
                    cancellationToken, ("id", playlist), ("flag", RmpMediaTransfer.PlaylistMediaFlag));
                if (targetPlaylist.Count != 1)
                {
                    throw new PlanException($"Source carousel {carousel["Id"]} references playlist {playlist} missing in the target.");
                }

                data = targetIds.EncodeLong(playlist);
            }
            else if (type is < 1 or > 4)
            {
                throw new PlanException($"Source carousel {carousel["Id"]} has an unsupported carousel type.");
            }

            rows.Rows.Add(carousel["Id"], carousel["Keyword"], carousel["DisplayName"], type, carousel["Order"],
                data, carousel["IsEnabled"], carousel["CreatedDate"], carousel["CreatedBy"]);
        }

        await target.ExecuteAsync($"""
            SELECT TOP (0) CONVERT(bigint, [Id]) AS [SourceId], {columns}
                INTO [#Carousels] FROM [dbo].[MediaCarousel];
            """, cancellationToken);
        await RmpTenantStaging.StageRowsAsync(write, "#Carousels", rows, cancellationToken);
    }

    private static Task ApplySearchAsync(RmpConfigurationDatabase target, CancellationToken cancellationToken)
    {
        // A copied field owns its value set. Keep exact matches and leave target-only fields intact.
        const string sql = """
            UPDATE [target]
            SET [DisplayName] = [source].[DisplayName], [Type] = [source].[Type], [Comparers] = [source].[Comparers],
                [HasLanguage] = [source].[HasLanguage], [LookupPath] = [source].[LookupPath],
                [ForbidArbitraryValue] = [source].[ForbidArbitraryValue], [IsEnabled] = [source].[IsEnabled]
            FROM [dbo].[SearchFields] AS [target]
            INNER JOIN [#SearchFields] AS [source] ON [source].[Name] = [target].[Name];

            INSERT INTO [dbo].[SearchFields] ([Name], [DisplayName], [Type], [Comparers], [HasLanguage],
                [LookupPath], [ForbidArbitraryValue], [IsEnabled])
            SELECT [Name], [DisplayName], [Type], [Comparers], [HasLanguage], [LookupPath], [ForbidArbitraryValue], [IsEnabled]
            FROM [#SearchFields] AS [source]
            WHERE NOT EXISTS (SELECT 1 FROM [dbo].[SearchFields] AS [target] WITH (UPDLOCK) WHERE [target].[Name] = [source].[Name]);

            DELETE [target]
            FROM [dbo].[SearchFieldPredefinedValues] AS [target]
            INNER JOIN [#SearchFields] AS [field] ON [field].[Name] = [target].[SearchFieldName]
            WHERE NOT EXISTS (
                SELECT 1 FROM [#SearchValues] AS [source] WHERE [source].[SearchFieldName] = [target].[SearchFieldName]
                    AND CONVERT(varbinary(max), [source].[Value]) = CONVERT(varbinary(max), [target].[Value])
            );

            INSERT INTO [dbo].[SearchFieldPredefinedValues] ([SearchFieldName], [Value])
            SELECT [source].[SearchFieldName], [source].[Value]
            FROM [#SearchValues] AS [source]
            WHERE NOT EXISTS (
                SELECT 1 FROM [dbo].[SearchFieldPredefinedValues] AS [target] WITH (UPDLOCK)
                WHERE ([source].[SearchFieldName] = [target].[SearchFieldName]
                    OR ([source].[SearchFieldName] IS NULL AND [target].[SearchFieldName] IS NULL))
                    AND CONVERT(varbinary(max), [source].[Value]) = CONVERT(varbinary(max), [target].[Value])
            );
            """;
        return target.ExecuteAsync(sql, cancellationToken);
    }

    private static Task ApplySeededCarouselsAsync(RmpConfigurationDatabase target, CancellationToken cancellationToken)
    {
        // The initial migration inserts four carousels into a new identity table. Their types are editable.
        const string sql = """
            UPDATE [target]
            SET [Keyword] = [source].[Keyword], [DisplayName] = [source].[DisplayName], [Type] = [source].[Type],
                [Order] = [source].[Order], [Data] = [source].[Data], [IsEnabled] = [source].[IsEnabled],
                [CreatedDate] = [source].[CreatedDate], [CreatedBy] = [source].[CreatedBy]
            FROM [dbo].[MediaCarousel] AS [target]
            INNER JOIN [#Carousels] AS [source] ON [source].[SourceId] = [target].[Id]
            WHERE [source].[SourceId] BETWEEN 1 AND 4;

            SELECT [source].[SourceId], [source].[Keyword], [source].[DisplayName], [source].[Type], [source].[Order],
                [source].[Data], [source].[IsEnabled], [source].[CreatedDate], [source].[CreatedBy]
            INTO [#AdditionalCarousels]
            FROM [#Carousels] AS [source]
            WHERE NOT EXISTS (
                SELECT 1 FROM [dbo].[MediaCarousel] AS [target]
                WHERE [target].[Id] = [source].[SourceId] AND [target].[Id] BETWEEN 1 AND 4
            );
            """;
        return target.ExecuteAsync(sql, cancellationToken);
    }
}
