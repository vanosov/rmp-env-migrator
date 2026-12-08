using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed partial class MigrationPlanner(TextWriter output)
{
    // A bounded timeout permits counting large tables and stops a stalled plan.
    private const int QueryTimeoutSeconds = 120;

    public async Task InspectAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        var source = await InspectEnvironmentAsync("Source", configuration.Source, cancellationToken);
        var target = await InspectEnvironmentAsync("Target", configuration.Target, cancellationToken);

        var errors = new List<string>();
        CheckAccountCount("RMP Tenant", source.TenantAmsAccounts, target.TenantAmsAccounts, errors);
        CheckAccountCount("Broadcast", source.BroadcastAmsAccounts, target.BroadcastAmsAccounts, errors);
        if (source.RmsError is not null)
        {
            errors.Add(source.RmsError);
        }

        if (target.RmsError is not null)
        {
            errors.Add(target.RmsError);
        }

        if (target.RmsAccount is Guid targetAccount)
        {
            try
            {
                await CheckAes128Async(configuration.Target, source.Applications, target.Applications, targetAccount, cancellationToken);
            }
            catch (PlanException exception)
            {
                errors.Add(exception.Message);
            }
        }

        if (errors.Count != 0)
        {
            throw new PlanException(string.Join(Environment.NewLine, errors));
        }
    }

    private static void CheckAccountCount(string database, long source, long target, List<string> errors)
    {
        if (target < source)
        {
            errors.Add($"Target {database} is missing {source - target} AMS account(s) (source: {source}, target: {target}).");
        }
    }

    private async Task<EnvironmentInventory> InspectEnvironmentAsync(
        string label, EnvironmentConfiguration settings, CancellationToken cancellationToken)
    {
        await output.WriteLineAsync($"{label} (RMP customer ID {settings.CustomerId})");
        string globalLabel = $"{label} RMP Global";
        string tenantLabel = $"{label} RMP Tenant";
        string broadcastLabel = $"{label} Broadcast";
        string rmsLabel = $"{label} RMS";

        var (tenantDatabase, applications) = await ReadDatabaseAsync(
            globalLabel, settings.Global, async (connection, token) =>
            {
                var tenantConnection = await FindTenantAsync(connection, settings.CustomerId, globalLabel, token);
                var playback = await ReadPlaybackApplicationsAsync(connection, settings.CustomerId, token);
                return (tenantConnection, playback);
            }, cancellationToken);

        var (broadcastCustomer, liveSources, liveChannels, broadcastAmsAccounts) = await ReadDatabaseAsync(
            broadcastLabel, settings.Broadcast, (connection, token) =>
                ReadBroadcastAsync(connection, settings.CustomerId, token), cancellationToken);
        await output.WriteLineAsync($"  Broadcast customer registered: {(broadcastCustomer ? "yes" : "no")}");
        await output.WriteLineAsync($"  Broadcast live sources: {liveSources}");
        await output.WriteLineAsync($"  Broadcast live channels: {liveChannels}");
        await output.WriteLineAsync($"  Broadcast AMS accounts: {broadcastAmsAccounts}");

        TenantInventory tenant = await ReadDatabaseAsync(
            tenantLabel, tenantDatabase, ReadTenantAsync, cancellationToken);

        await output.WriteLineAsync($"  RMP users:   {tenant.Users}");
        await output.WriteLineAsync($"  RMP media:   {tenant.Media}");
        await output.WriteLineAsync($"  RMP Tenant AMS accounts: {tenant.AmsAccountCount}");
        await output.WriteLineAsync($"  AES-128 encryption: {DescribeAes128(applications)}");

        Guid? accountId = null;
        string? rmsError = null;
        try
        {
            var (resolvedAccount, assets) = await ReadDatabaseAsync(
                rmsLabel, settings.Rms, (connection, token) => CountRmsAssetsAsync(
                    connection, tenant.Accounts, settings.RmsAccountId, rmsLabel, token), cancellationToken);

            accountId = resolvedAccount;
            await output.WriteLineAsync($"  RMS assets:  {assets} (account ID {accountId})");
        }
        catch (PlanException exception)
        {
            rmsError = exception.Message;
        }

        return new EnvironmentInventory(applications, tenant.AmsAccountCount, broadcastAmsAccounts, accountId, rmsError);
    }

    public async Task<RmsAccount> ResolveRmsAccountAsync(
        string label,
        EnvironmentConfiguration settings,
        CancellationToken cancellationToken)
    {
        string globalLabel = $"{label} RMP Global";
        string rmsLabel = $"{label} RMS";
        SqlConnectionStringBuilder tenant = await ReadDatabaseAsync(
            globalLabel, settings.Global, (connection, token) => FindTenantAsync(
                connection, settings.CustomerId, globalLabel, token), cancellationToken);
        IReadOnlyList<AccountIdentity> accounts = await ReadDatabaseAsync(
            $"{label} RMP Tenant", tenant, ReadTenantAccountsAsync, cancellationToken);
        return await ReadDatabaseAsync(rmsLabel, settings.Rms, (connection, token) => FindRmsAccountAsync(
            connection, accounts, settings.RmsAccountId, rmsLabel, token), cancellationToken);
    }

    private async Task<T> ReadDatabaseAsync<T>(
        string label,
        SqlConnectionStringBuilder settings,
        Func<SqlConnection, CancellationToken, Task<T>> read,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = new SqlConnection(settings.ConnectionString);
            await connection.OpenAsync(cancellationToken);
            T result = await read(connection, cancellationToken);
            await output.WriteLineAsync($"  {label}: OK");
            return result;
        }
        catch (SqlException exception)
        {
            // SQL messages can contain host names, login names or connection details.
            throw new PlanException($"{label}: SQL check failed (error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"{label}: SQL connection settings could not be used.");
        }
    }

    internal static async Task<SqlConnectionStringBuilder> FindTenantAsync(
        SqlConnection connection,
        int customerId,
        string label,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT [db].[ConnectionString]
            FROM [dbo].[Customer] AS [customer]
            LEFT JOIN [dbo].[DBConnection] AS [db] ON [db].[CustomerId] = [customer].[Id]
            WHERE [customer].[Id] = @customerId
            ORDER BY [db].[Id];
            """;

        await using SqlCommand command = CreateCustomerCommand(connection, sql, customerId);
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        if (!await rows.ReadAsync(cancellationToken))
        {
            throw new PlanException($"{label}: customer ID {customerId} was not found.");
        }

        if (await rows.IsDBNullAsync(0, cancellationToken))
        {
            throw new PlanException($"{label}: the selected customer has no Tenant database connection.");
        }

        SqlConnectionStringBuilder tenant =
            MigrationConfiguration.ParseConnection(rows.GetString(0), $"{label} Tenant mapping");

        while (await rows.ReadAsync(cancellationToken))
        {
            SqlConnectionStringBuilder other =
                MigrationConfiguration.ParseConnection(rows.GetString(0), $"{label} Tenant mapping");

            // Tenant tables are database-scoped. Counting across different databases needs a separate plan.
            if (!StringComparer.OrdinalIgnoreCase.Equals(tenant.DataSource, other.DataSource)
                || !StringComparer.Ordinal.Equals(tenant.InitialCatalog, other.InitialCatalog))
            {
                throw new PlanException($"{label}: the selected customer is mapped to multiple Tenant databases.");
            }
        }

        return tenant;
    }

    private static async Task<(bool Registered, long Sources, long Channels, long AmsAccounts)> ReadBroadcastAsync(
        SqlConnection connection,
        int customerId,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT CAST(CASE WHEN EXISTS (
                SELECT 1 FROM [ls].[Customer] WHERE [Id] = @customerId
            ) THEN 1 ELSE 0 END AS bit),
            (SELECT COUNT_BIG(*) FROM [ls].[LiveSource] WHERE [CustomerId] = @customerId AND [DeletedTime] IS NULL),
            (SELECT COUNT_BIG(*) FROM [ls].[LiveChannel] WHERE [CustomerId] = @customerId AND [DeletedTime] IS NULL),
            (SELECT COUNT_BIG(*) FROM [ls].[AmsAccount] WHERE [CustomerId] = @customerId);
            """;

        await using SqlCommand command = CreateCustomerCommand(connection, sql, customerId);
        await using SqlDataReader rows = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken);
        await rows.ReadAsync(cancellationToken);
        return (rows.GetBoolean(0), rows.GetInt64(1), rows.GetInt64(2), rows.GetInt64(3));
    }

    private static async Task<IReadOnlyList<AccountIdentity>> ReadTenantAccountsAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT [MediaServiceName], [ResourceGroupName], [SubscriptionId]
            FROM [dbo].[AmsAccount]
            WHERE [MediaServiceName] IS NOT NULL AND [ResourceGroupName] IS NOT NULL AND [SubscriptionId] IS NOT NULL;

            """;

        await using var command = new SqlCommand(sql, connection) { CommandTimeout = QueryTimeoutSeconds };
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        var accounts = new List<AccountIdentity>();
        while (await rows.ReadAsync(cancellationToken))
        {
            accounts.Add(new AccountIdentity(rows.GetString(0), rows.GetString(1), rows.GetString(2)));
        }

        return accounts;
    }

    private static async Task<TenantInventory> ReadTenantAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<AccountIdentity> accounts = await ReadTenantAccountsAsync(connection, cancellationToken);
        const string sql = """
            SELECT
                (SELECT COUNT_BIG(*) FROM [dbo].[User]),
                (SELECT COUNT_BIG(*) FROM [dbo].[MediaItem]),
                (SELECT COUNT_BIG(*) FROM [dbo].[AmsAccount]);
            """;

        await using var command = new SqlCommand(sql, connection) { CommandTimeout = QueryTimeoutSeconds };
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        await rows.ReadAsync(cancellationToken);
        return new TenantInventory(rows.GetInt64(0), rows.GetInt64(1), rows.GetInt64(2), accounts);
    }

    private static async Task<RmsAccount> FindRmsAccountAsync(
        SqlConnection connection,
        IReadOnlyList<AccountIdentity> linkedAccounts,
        Guid? selectedAccountId,
        string label,
        CancellationToken cancellationToken)
    {
        const string findSql = """
            SELECT [MediaServiceId], [Name], [ResourceGroup], [SubscriptionId]
            FROM [dbo].[Account]
            WHERE [Name] IS NOT NULL AND [ResourceGroup] IS NOT NULL AND [SubscriptionId] IS NOT NULL
                AND (@accountId IS NULL OR [MediaServiceId] = @accountId);
            """;

        await using var find = new SqlCommand(findSql, connection) { CommandTimeout = QueryTimeoutSeconds };
        find.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = (object?)selectedAccountId ?? DBNull.Value;

        var matches = new List<RmsAccount>();
        await using (SqlDataReader rows = await find.ExecuteReaderAsync(cancellationToken))
        {
            while (await rows.ReadAsync(cancellationToken))
            {
                if (linkedAccounts.Any(account => account.Matches(rows.GetString(1), rows.GetString(2), rows.GetString(3))))
                {
                    matches.Add(new RmsAccount(rows.GetGuid(0), rows.GetString(1), rows.GetString(2), rows.GetString(3)));
                }
            }
        }

        if (matches.Count == 0)
        {
            throw new PlanException($"{label}: no RMS account in this database matches the selected RMP customer and account selection.");
        }

        if (matches.Count > 1)
        {
            throw new PlanException($"{label}: multiple linked RMS accounts match. Set rmsAccountId to one of: {string.Join(", ", matches.Select(account => account.Id))}.");
        }

        return matches[0];
    }

    private static async Task<(Guid AccountId, long Assets)> CountRmsAssetsAsync(
        SqlConnection connection,
        IReadOnlyList<AccountIdentity> linkedAccounts,
        Guid? selectedAccountId,
        string label,
        CancellationToken cancellationToken)
    {
        RmsAccount account = await FindRmsAccountAsync(connection, linkedAccounts, selectedAccountId, label, cancellationToken);
        Guid accountId = account.Id;
        const string countSql = "SELECT COUNT_BIG(*) FROM [dbo].[Assets] WHERE [AccountId] = @accountId;";
        await using var count = new SqlCommand(countSql, connection) { CommandTimeout = QueryTimeoutSeconds };
        count.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = accountId;
        return (accountId, (long)(await count.ExecuteScalarAsync(cancellationToken))!);
    }

    private static SqlCommand CreateCustomerCommand(SqlConnection connection, string sql, int customerId)
    {
        var command = new SqlCommand(sql, connection) { CommandTimeout = QueryTimeoutSeconds };
        command.Parameters.Add("@customerId", SqlDbType.Int).Value = customerId;
        return command;
    }

    internal sealed record RmsAccount(Guid Id, string Name, string ResourceGroup, string SubscriptionId);

    private sealed record EnvironmentInventory(
        IReadOnlyList<PlaybackApplication> Applications, long TenantAmsAccounts, long BroadcastAmsAccounts, Guid? RmsAccount, string? RmsError);

    private sealed record TenantInventory(long Users, long Media, long AmsAccountCount, IReadOnlyList<AccountIdentity> Accounts);

    private sealed record AccountIdentity(string Name, string ResourceGroup, string Subscription)
    {
        public bool Matches(string name, string resourceGroup, string subscription)
        {
            return StringComparer.OrdinalIgnoreCase.Equals(Name, name)
                && StringComparer.OrdinalIgnoreCase.Equals(ResourceGroup, resourceGroup)
                && StringComparer.OrdinalIgnoreCase.Equals(Subscription, subscription);
        }
    }
}
