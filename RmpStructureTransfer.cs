using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpStructureTransfer(TextWriter output)
{
    private static readonly TenantInsertTable[] _tables =
    [
        new(new StageTable("Group", "#SourceGroups",
        [
            "Name", "Description", "Privacy", "CreatedDate", "IsEnabled", "Icon", "UserName",
            "MediaUploadRule", "HideMembers", "BgColor", "EnablePinned", "SiteId",
        ], IncludeSourceId: true), ["Id"], PreserveIdentity: true),
        new(new StageTable("Category", "#SourceCategories",
            ["Title", "Description", "CreatedDate", "IsRoot", "IsRssFeedEnabled", "SiteId"], IncludeSourceId: true), ["Id"], PreserveIdentity: true),
        new(new StageTable("Folder", "#SourceFolders",
            ["Name", "GroupId", "CreatedDate", "IsDefault", "UserName", "Description"], IncludeSourceId: true), ["Id"], PreserveIdentity: true),
        new(new StageTable("Groups2Members", "#SourceGroupMembers",
            ["GroupId", "UserName", "AddedDate", "InvitedBy", "Status", "IsAdmin"]),
            ["GroupId", "UserName"], "#SourceGroups"),
        new(new StageTable("Category2User", "#SourceCategoryUsers",
            ["CategoryId", "UserName", "Type"]), ["CategoryId", "UserName"], "#SourceCategories"),
        new(new StageTable("PendingGroupMembers", "#SourceGroupInvitations",
            ["GroupId", "Email", "AddedDate", "Status", "InvitedBy"]), ["GroupId", "Email"], "#SourceGroups"),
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

            // A stable read and one target transaction keep ownership, objects and access links coherent.
            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);

            step = "check the target content stage";
            await using (SqlCommand check = RmpTenantStaging.Command(write, """
                IF EXISTS (SELECT 1 FROM [dbo].[MediaItem] WITH (UPDLOCK))
                    THROW 51201, 'Target RMP must have no media before importing its structure.', 1;
                """))
            {
                await check.ExecuteNonQueryAsync(cancellationToken);
            }

            await RmpTenantStaging.StageMapAsync(write, "#SiteMap", sites, cancellationToken);
            var database = new RmpConfigurationDatabase(read);
            HashSet<string> categoryColumns = await database.GetColumnsAsync("Category", cancellationToken);
            // Categories created before the RSS schema migration have the same default as newly migrated rows.
            Dictionary<string, string>? categoryDefaults = categoryColumns.Contains("IsRssFeedEnabled")
                ? null
                : new Dictionary<string, string> { ["IsRssFeedEnabled"] = "CAST(0 AS bit)" };
            foreach (TenantInsertTable table in _tables)
            {
                step = $"stage {table.Table.Name}";
                await RmpTenantStaging.StageAsync(table.Table, read, write, cancellationToken,
                    table.Table.Name == "Category" ? categoryDefaults : null);
            }

            await read.CommitAsync(cancellationToken);

            step = "validate target users and sites";
            await MapReferencesAsync(write, cancellationToken);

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
        }
        catch (SqlException exception) when (exception.Number is 51201 or 51202)
        {
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception) when (exception.Number is 51203 or 2601 or 2627)
        {
            throw new PlanException($"RMP structure could not {step}: an existing target key contains different data.");
        }
        catch (SqlException exception) when (exception.Number == 51204)
        {
            throw new PlanException($"RMP structure could not {step}: an existing target relationship is absent from the source.");
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP structure could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP structure could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static async Task MapReferencesAsync(SqlTransaction transaction, CancellationToken cancellationToken)
    {
        const string sql = """
            IF EXISTS (
                SELECT [SiteId] FROM [#SourceGroups]
                UNION ALL SELECT [SiteId] FROM [#SourceCategories]
                EXCEPT
                SELECT [map].[SourceId] FROM [#SiteMap] AS [map]
                INNER JOIN [dbo].[Site] AS [site] ON [site].[Id] = [map].[TargetId]
            )
                THROW 51202, 'Source groups or categories refer to a site without a target mapping.', 1;

            IF EXISTS (
                SELECT [UserName] FROM [#SourceGroups]
                UNION ALL SELECT [UserName] FROM [#SourceFolders] WHERE [UserName] IS NOT NULL
                UNION ALL SELECT [UserName] FROM [#SourceGroupMembers]
                UNION ALL SELECT [UserName] FROM [#SourceCategoryUsers]
                UNION ALL SELECT [InvitedBy] FROM [#SourceGroupInvitations] WHERE [InvitedBy] IS NOT NULL
                EXCEPT SELECT [UserName] FROM [dbo].[User]
            )
                THROW 51202, 'Source structure refers to users missing in the target Tenant.', 1;

            UPDATE [staged] SET [SiteId] = [map].[TargetId]
            FROM [#SourceGroups] AS [staged] INNER JOIN [#SiteMap] AS [map] ON [map].[SourceId] = [staged].[SiteId];

            UPDATE [staged] SET [SiteId] = [map].[TargetId]
            FROM [#SourceCategories] AS [staged] INNER JOIN [#SiteMap] AS [map] ON [map].[SourceId] = [staged].[SiteId];
            """;
        await using SqlCommand command = RmpTenantStaging.Command(transaction, sql);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

}
