using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpUserTransfer(TextWriter output)
{
    private static readonly StageTable[] _tables =
    [
        new("User", "#Users",
        [
            "UserName", "Password", "PasswordV2", "Email", "FirstName", "LastName", "DisplayName", "PictureName",
            "RegisterDate", "LastLogin", "LanguageId", "DefaultSite", "Status", "ActivationStatus",
            "ZoomImportEnableDate", "IdentityType",
        ]),
        new("User2Role", "#UserRoles", ["UserName", "SiteId", "RoleId"]),
        new("UserMailOptions", "#MailOptions", ["UserName", "GroupRequest", "SharedContent"]),
        new("FavoritesFolder", "#Folders", ["UserName", "Name", "CreatedDate", "IsDefault"], IncludeSourceId: true),
        new("WhitelistDomains", "#Domains", ["Domain", "CreatedBy", "CreatedOn"]),
    ];

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "resolve tenant databases";

        try
        {
            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            SqlConnectionStringBuilder sourceTenantSettings = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            SqlConnectionStringBuilder targetTenantSettings = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);

            await using var source = new SqlConnection(sourceTenantSettings.ConnectionString);
            await using var target = new SqlConnection(targetTenantSettings.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "RMP Tenant", cancellationToken);

            step = "map sites";
            Dictionary<int, int> sites = await RmpTenantStaging.MapSitesAsync(sourceGlobal, targetGlobal, configuration, cancellationToken);

            // Stable source reads and target key-range locks cover the inventories and all inserts in one Tenant transaction.
            await using var sourceTransaction = (SqlTransaction)await source.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);
            await using var targetTransaction = (SqlTransaction)await target.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);
            var sourceDatabase = new RmpConfigurationDatabase(sourceTransaction);
            var targetDatabase = new RmpConfigurationDatabase(targetTransaction);

            step = "map sites, languages and roles";
            await RmpTenantStaging.StageMapAsync(targetTransaction, "#SiteMap", sites, cancellationToken);
            await RmpTenantStaging.StageMapAsync(targetTransaction, "#LanguageMap",
                await RmpTenantStaging.MapLookupAsync(sourceDatabase, targetDatabase, "Language", "Abbreviation", cancellationToken),
                cancellationToken);
            await RmpTenantStaging.StageMapAsync(targetTransaction, "#RoleMap",
                await RmpTenantStaging.MapLookupAsync(sourceDatabase, targetDatabase, "UserRole", "Name", cancellationToken, StringComparer.Ordinal),
                cancellationToken);

            HashSet<string> sourceUserColumns = await sourceDatabase.GetColumnsAsync("User", cancellationToken);
            // A current target can bind a missing PasswordV2 to NULL for users from older releases.
            var legacyUserColumns = new Dictionary<string, string>(StringComparer.Ordinal);
            if (!sourceUserColumns.Contains("PasswordV2"))
            {
                legacyUserColumns.Add("PasswordV2", "CAST(NULL AS nvarchar(255))");
            }

            if (!sourceUserColumns.Contains("ZoomImportEnableDate"))
            {
                legacyUserColumns.Add("ZoomImportEnableDate", "CAST(NULL AS datetime2)");
            }

            foreach (StageTable table in _tables)
            {
                step = $"stage {table.Name}";
                await RmpTenantStaging.StageAsync(table, sourceTransaction, targetTransaction, cancellationToken,
                    table.Name == "User" ? legacyUserColumns : null);
            }

            await sourceTransaction.CommitAsync(cancellationToken);

            step = "apply users, access and favorites";
            TransferCounts counts = await ApplyStagedAsync(targetTransaction, cancellationToken);

            step = "commit target Tenant";
            await targetTransaction.CommitAsync(cancellationToken);

            await output.WriteLineAsync(
                $"RMP users: {counts.Users} inserted, {counts.Roles} role assignments added, "
                + $"{counts.MailOptions} mail options applied, {counts.Folders} folders added and {counts.Domains} domains added.");
        }
        catch (SqlException exception) when (exception.Number is >= 51101 and <= 51111)
        {
            // The transfer script supplies fixed, value-free messages for its validation failures.
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP users could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP users could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static async Task<TransferCounts> ApplyStagedAsync(SqlTransaction transaction, CancellationToken cancellationToken)
    {
        using Stream resource = typeof(RmpUserTransfer).Assembly.GetManifestResourceStream("RmpMigrator.RmpUserTransfer.sql")
            ?? throw new PlanException("The RMP user migration SQL resource is missing from the build.");
        using var reader = new StreamReader(resource);
        await using SqlCommand command = RmpTenantStaging.Command(transaction, await reader.ReadToEndAsync(cancellationToken));
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        if (!await rows.ReadAsync(cancellationToken))
        {
            throw new PlanException("The RMP user transfer returned no counts.");
        }

        return new TransferCounts(rows.GetInt64(0), rows.GetInt64(1), rows.GetInt64(2), rows.GetInt64(3), rows.GetInt64(4));
    }

    private sealed record TransferCounts(long Users, long Roles, long MailOptions, long Folders, long Domains);
}
