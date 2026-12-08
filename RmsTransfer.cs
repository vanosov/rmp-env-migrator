using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed partial class RmsTransfer(TextWriter output)
{
    // A bounded timeout permits large transfers and allows a stalled transaction to be retried.
    private const int TransferTimeoutSeconds = 600;
    private const int PrimaryStorageType = 1;
    private const string StorageColumn = "Properties_StorageAccountName";
    private const string ApiVersionColumn = "CreatedByApiVersion";

    private const string SourceAssetJoin = """
        INNER JOIN [dbo].[Assets] AS [asset]
            ON [asset].[AssetId] = [source].[AssetId] AND [asset].[AccountId] = @sourceAccount
        """;

    private static readonly string[] _systemColumns =
    [
        "SystemData_CreatedAt", "SystemData_CreatedBy", "SystemData_CreatedByType",
        "SystemData_LastModifiedAt", "SystemData_LastModifiedBy", "SystemData_LastModifiedByType",
    ];

    private static readonly ResourceTable[] _tables =
    [
        new("Assets", "AssetId",
        [
            "AssetId", "AccountId", "Name", ApiVersionColumn, "Properties_AlternateId", "Properties_Container",
            "Properties_Created", "Properties_Description", "Properties_EncryptionScope", "Properties_LastModified",
            StorageColumn, "Properties_StorageEncryptionFormat", .. _systemColumns,
        ]),
        new("StreamingLocators", "StreamingLocatorId",
        [
            "StreamingLocatorId", "AccountId", "AssetId", "Name", "Created", "Properties_AlternativeMediaId",
            "Properties_AssetName", "Properties_ContentKeys", "Properties_Created",
            "Properties_DefaultContentKeyPolicyName", "Properties_EndTime", "Properties_Filters",
            "Properties_StreamingPolicyName", .. _systemColumns,
        ]),
        new("AssetTracks", "AssetTrackId",
        [
            "AssetTrackId", "AccountId", "AssetId", "Name", "Properties_ProvisioningState", "Properties_Track",
            .. _systemColumns,
        ]),
    ];

    public async Task ApplyAsync(
        MigrationConfiguration configuration,
        Guid sourceAccount,
        Guid targetAccount,
        CancellationToken cancellationToken)
    {
        string step = "connect to the source RMS database";
        try
        {
            await using var source = new SqlConnection(configuration.Source.Rms.ConnectionString);
            await source.OpenAsync(cancellationToken);
            step = "connect to the target RMS database";
            await using var target = new SqlConnection(configuration.Target.Rms.ConnectionString);
            await target.OpenAsync(cancellationToken);

            if (StringComparer.OrdinalIgnoreCase.Equals(source.DataSource, target.DataSource)
                && StringComparer.OrdinalIgnoreCase.Equals(source.Database, target.Database))
            {
                throw new PlanException("Source and target RMS must use different databases.");
            }

            // Keep the source inventory stable until staged, and serialize target writes and primary storage selection.
            await using SqlTransaction sourceTransaction =
                (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using SqlTransaction targetTransaction =
                (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);

            step = "read the target primary storage";
            string storage = await FindPrimaryStorageAsync(targetTransaction, targetAccount, cancellationToken);
            await output.WriteLineAsync($"RMS {sourceAccount} -> {targetAccount}; primary storage: {storage}");

            step = "check the source RMS schema";
            bool hasApiVersion = await CheckSourceSchemaAsync(sourceTransaction, cancellationToken);

            step = "count locators with missing source policies";
            long skippedSourceLocators = await CountMissingSourcePoliciesAsync(sourceTransaction, sourceAccount, cancellationToken);

            foreach (ResourceTable table in _tables)
            {
                step = $"stage {table.Name}";
                await StageAsync(table, sourceTransaction, targetTransaction,
                    sourceAccount, targetAccount, storage, hasApiVersion, cancellationToken);
            }

            step = "stage LiveEvents";
            await StageLiveEventsAsync(sourceTransaction, targetTransaction, sourceAccount, targetAccount, storage, hasApiVersion, configuration.RmsLive, cancellationToken);
            await sourceTransaction.CommitAsync(cancellationToken);

            step = "skip locators with missing target policies";
            long skippedTargetLocators = await SkipMissingTargetPoliciesAsync(targetTransaction, targetAccount, cancellationToken);
            var counts = new List<(string Table, long Inserted, long Existing)>(_tables.Length + 1);
            foreach (ResourceTable table in _tables)
            {
                step = $"insert {table.Name}";
                (long inserted, long existing) = await InsertAsync(table, targetTransaction, cancellationToken);
                counts.Add((table.Name, inserted, existing));
            }

            step = "insert LiveEvents";
            await ValidateLiveEventNamesAsync(targetTransaction, cancellationToken);
            (long liveInserted, long liveExisting) = await InsertAsync(_liveEvents, targetTransaction, cancellationToken);
            counts.Add((_liveEvents.Name, liveInserted, liveExisting));

            step = "commit the target RMS transaction";
            await targetTransaction.CommitAsync(cancellationToken);

            foreach ((string table, long inserted, long existing) in counts)
            {
                await output.WriteLineAsync($"  {table}: {inserted} inserted, {existing} already present");
            }

            if (skippedSourceLocators > 0)
            {
                await output.WriteLineAsync($"  Streaming locators skipped because a policy is missing in Source RMS: {skippedSourceLocators}");
            }

            if (skippedTargetLocators > 0)
            {
                await output.WriteLineAsync($"  Streaming locators skipped because a policy is missing in Target RMS: {skippedTargetLocators}");
            }
        }
        catch (SqlException exception) when (exception.Number is 2601 or 2627)
        {
            throw new PlanException($"RMS transfer could not {step}: a target row already uses a unique key.");
        }
        catch (SqlException exception)
        {
            // Driver errors can include connection details or row values.
            throw new PlanException(
                $"RMS transfer could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMS transfer could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static async Task<string> FindPrimaryStorageAsync(
        SqlTransaction transaction,
        Guid account,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT [Name]
            FROM [dbo].[StorageAccounts] WITH (UPDLOCK)
            WHERE [AccountId] = @accountId AND [Type] = @primaryType;
            """;

        await using SqlCommand command = CreateCommand(transaction, sql);
        command.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = account;
        command.Parameters.Add("@primaryType", SqlDbType.Int).Value = PrimaryStorageType;
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        if (!await rows.ReadAsync(cancellationToken) || await rows.IsDBNullAsync(0, cancellationToken))
        {
            throw new PlanException("Target RMS account has no named primary storage account.");
        }

        string storage = rows.GetString(0);
        if (string.IsNullOrWhiteSpace(storage) || await rows.ReadAsync(cancellationToken))
        {
            throw new PlanException("Target RMS account must have exactly one named primary storage account.");
        }

        return storage;
    }

    private static async Task<bool> CheckSourceSchemaAsync(SqlTransaction transaction, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT CAST(CASE WHEN OBJECT_ID(N'dbo.AssetTracks', N'U') IS NULL THEN 0 ELSE 1 END AS bit),
                   CAST(CASE WHEN COL_LENGTH(N'dbo.Assets', N'CreatedByApiVersion') IS NULL THEN 0 ELSE 1 END AS bit);
            """;

        await using SqlCommand command = CreateCommand(transaction, sql);
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        await rows.ReadAsync(cancellationToken);
        if (!rows.GetBoolean(0))
        {
            throw new PlanException("Source RMS AssetTracks is missing or inaccessible. Transfer requires the AssetTracks schema.");
        }

        return rows.GetBoolean(1);
    }

    private static async Task StageAsync(
        ResourceTable table,
        SqlTransaction source,
        SqlTransaction target,
        Guid sourceAccount,
        Guid targetAccount,
        string storage,
        bool hasApiVersion,
        CancellationToken cancellationToken)
    {
        // Column names come only from the resource definitions. SQL owns IntId and RowVersion generation.
        await using SqlCommand create = CreateCommand(target, $"""
            SELECT TOP (0) {table.ColumnNames} INTO {table.StageName} FROM {table.TargetName};
            CREATE UNIQUE CLUSTERED INDEX [MigrationId] ON {table.StageName} ([{table.Key}]);
            """);
        SqlStagingCollation collations = await SqlStagingCollation.ReadAsync(create, table.StageName, cancellationToken);

        string projection = string.Join(", ", table.Columns.Select(column =>
            collations.Project(column, column switch
            {
                "AccountId" => "@targetAccount",
                StorageColumn => "@storage",
                ApiVersionColumn when !hasApiVersion => "CAST(NULL AS tinyint)",
                _ => $"[source].[{column}]",
            })));

        // Child rows must belong to the selected account and its assets.
        string assetJoin = table.Columns.Contains("AssetId") && table.Key != "AssetId" ? SourceAssetJoin : string.Empty;
        string policyFilter = table.Name == "StreamingLocators"
            ? $"AND NOT ({MissingLocatorPolicy("source", "@sourceAccount")})"
            : string.Empty;
        await using SqlCommand read = CreateCommand(source, $"""
            SELECT {projection}
            FROM {table.TargetName} AS [source]
            {assetJoin}
            WHERE [source].[AccountId] = @sourceAccount
            {policyFilter};
            """);
        read.Parameters.Add("@sourceAccount", SqlDbType.UniqueIdentifier).Value = sourceAccount;
        read.Parameters.Add("@targetAccount", SqlDbType.UniqueIdentifier).Value = targetAccount;
        read.Parameters.Add("@storage", SqlDbType.NVarChar, 50).Value = storage;

        await using SqlDataReader rows = await read.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken);
        using var copy = new SqlBulkCopy(target.Connection!, SqlBulkCopyOptions.KeepNulls, target)
        {
            DestinationTableName = table.StageName,
            EnableStreaming = true,
            BulkCopyTimeout = TransferTimeoutSeconds,
        };

        foreach (string column in table.Columns)
        {
            copy.ColumnMappings.Add(column, column);
        }

        await copy.WriteToServerAsync(rows, cancellationToken);
    }

    private static async Task<long> CountMissingSourcePoliciesAsync(
        SqlTransaction transaction, Guid sourceAccount, CancellationToken cancellationToken)
    {
        await using SqlCommand command = CreateCommand(transaction, $"""
            SELECT COUNT_BIG(*) FROM [dbo].[StreamingLocators] AS [source]
            {SourceAssetJoin}
            WHERE [source].[AccountId] = @sourceAccount AND ({MissingLocatorPolicy("source", "@sourceAccount")});
            """);
        command.Parameters.Add("@sourceAccount", SqlDbType.UniqueIdentifier).Value = sourceAccount;
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static string MissingLocatorPolicy(string alias, string accountParameter) => $"""
            ([{alias}].[Properties_StreamingPolicyName] IS NOT NULL
             AND [{alias}].[Properties_StreamingPolicyName] NOT IN (
                N'Predefined_DownloadAndClearStreaming', N'Predefined_ClearStreamingOnly',
                N'Predefined_DownloadOnly', N'Predefined_ClearKey',
                N'Predefined_MultiDrmCencStreaming', N'Predefined_MultiDrmStreaming')
             AND NOT EXISTS (
                 SELECT 1 FROM [dbo].[StreamingPolicies] AS [policy]
                 WHERE [policy].[AccountId] = {accountParameter}
                     AND [policy].[Name] = [{alias}].[Properties_StreamingPolicyName]))
            OR
            (NULLIF([{alias}].[Properties_DefaultContentKeyPolicyName], N'') IS NOT NULL
             AND NOT EXISTS (
                 SELECT 1 FROM [dbo].[ContentKeyPolicies] AS [policy]
                 WHERE [policy].[AccountId] = {accountParameter}
                     AND [policy].[Name] = [{alias}].[Properties_DefaultContentKeyPolicyName]))
        """;

    private static async Task<long> SkipMissingTargetPoliciesAsync(
        SqlTransaction transaction, Guid targetAccount, CancellationToken cancellationToken)
    {
        // Remove only staged locators. Assets, tracks and existing target rows are unaffected.
        await using SqlCommand command = CreateCommand(transaction, $"""
            SET NOCOUNT ON;
            DELETE [locator]
            FROM [#RmsMigrationStreamingLocators] AS [locator]
            WHERE {MissingLocatorPolicy("locator", "@accountId")};
            SELECT ROWCOUNT_BIG();
            """);
        command.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = targetAccount;
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task<(long Inserted, long Existing)> InsertAsync(
        ResourceTable table, SqlTransaction transaction, CancellationToken cancellationToken)
    {
        string Match(string alias) => $"[{alias}].[{table.Key}] = [staged].[{table.Key}]";

        // Compare bytes so a case-insensitive SQL collation cannot hide differences in paths or content keys.
        string Values(string alias) => string.Join(", ", table.Columns.Select(
            column => $"CONVERT(varbinary(max), [{alias}].[{column}])"));
        await using SqlCommand command = CreateCommand(transaction, $"""
            SELECT TOP (1) [staged].[{table.Key}]
            FROM {table.StageName} AS [staged]
            INNER JOIN {table.TargetName} AS [existing] ON {Match("existing")}
            WHERE EXISTS (SELECT {Values("staged")} EXCEPT SELECT {Values("existing")});
            """);
        if (await command.ExecuteScalarAsync(cancellationToken) is Guid conflict)
        {
            throw new PlanException($"Target RMS {table.Name} contains GUID {conflict} with different data.");
        }

        command.CommandText = $"""
            DECLARE @total bigint = (SELECT COUNT_BIG(*) FROM {table.StageName});
            INSERT INTO {table.TargetName} ({table.ColumnNames})
            SELECT {table.ColumnNames}
            FROM {table.StageName} AS [staged]
            WHERE NOT EXISTS (SELECT 1 FROM {table.TargetName} AS [existing] WHERE {Match("existing")});
            SELECT ROWCOUNT_BIG(), @total;
            """;
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);
        await rows.ReadAsync(cancellationToken);
        long inserted = rows.GetInt64(0);
        return (inserted, rows.GetInt64(1) - inserted);
    }

    private static SqlCommand CreateCommand(SqlTransaction transaction, string sql)
    {
        return new SqlCommand(sql, transaction.Connection, transaction) { CommandTimeout = TransferTimeoutSeconds };
    }

    private sealed record ResourceTable(string Name, string Key, string[] Columns)
    {
        public string TargetName => $"[dbo].[{Name}]";

        public string StageName => $"[#RmsMigration{Name}]";

        public string ColumnNames { get; } = string.Join(", ", Columns.Select(column => $"[{column}]"));
    }
}
