using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal static class RmpTenantStaging
{
    // Bound individual bulk operations so an interrupted transfer can be retried.
    private const int TimeoutSeconds = 600;

    public static async Task<Dictionary<int, int>> MapSitesAsync(
        SqlConnection source,
        SqlConnection target,
        MigrationConfiguration configuration,
        CancellationToken cancellationToken)
    {
        await using var sourceTransaction = (SqlTransaction)await source.BeginTransactionAsync(cancellationToken);
        await using var targetTransaction = (SqlTransaction)await target.BeginTransactionAsync(cancellationToken);
        return await RmpConfigurationTransfer.MapApplicationsAsync(
            new RmpConfigurationDatabase(sourceTransaction),
            new RmpConfigurationDatabase(targetTransaction),
            configuration.Source.CustomerId,
            configuration.Target.CustomerId,
            cancellationToken);
    }

    public static async Task<Dictionary<int, int>> MapLookupAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        string table,
        string key,
        CancellationToken cancellationToken,
        StringComparer? keyComparer = null)
    {
        string sql = $"SELECT [Id], [{key}] FROM [dbo].[{table}];";
        List<Dictionary<string, object>> origins = await source.ReadAsync(sql, cancellationToken);
        List<Dictionary<string, object>> destinations = await target.ReadAsync(sql, cancellationToken);
        var targetByKey = destinations.ToLookup(row => (string)row[key], keyComparer ?? StringComparer.OrdinalIgnoreCase);
        var matched = new HashSet<int>();
        var map = new Dictionary<int, int>();
        foreach (Dictionary<string, object> row in origins)
        {
            Dictionary<string, object>[] matches = targetByKey[(string)row[key]].Take(2).ToArray();
            if (matches.Length == 0)
            {
                continue;
            }

            if (matches.Length > 1 || !matched.Add((int)matches[0]["Id"]))
            {
                throw new PlanException($"Cannot match RMP {table} by {key}. Resolve duplicate names or codes before applying.");
            }

            map.Add((int)row["Id"], (int)matches[0]["Id"]);
        }

        return map;
    }

    public static async Task StageMapAsync(
        SqlTransaction target,
        string table,
        Dictionary<int, int> mapping,
        CancellationToken cancellationToken)
    {
        await using SqlCommand create = Command(target, $"CREATE TABLE {table} ([SourceId] int PRIMARY KEY, [TargetId] int NOT NULL);");
        await create.ExecuteNonQueryAsync(cancellationToken);
        using var rows = new DataTable();
        rows.Columns.Add("SourceId", typeof(int));
        rows.Columns.Add("TargetId", typeof(int));
        foreach ((int source, int destination) in mapping)
        {
            rows.Rows.Add(source, destination);
        }

        using SqlBulkCopy copy = OpenBulkCopy(target, table, ["SourceId", "TargetId"]);
        await copy.WriteToServerAsync(rows, cancellationToken);
    }

    public static async Task StageAsync(
        StageTable table,
        SqlTransaction source,
        SqlTransaction target,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? sourceExpressions = null)
    {
        string columns = string.Join(", ", table.Columns.Select(column => $"[{column}]"));
        string delimiter = table.Columns.Length == 0 ? string.Empty : ", ";
        string sourceId = table.IncludeSourceId ? "[Id] AS [SourceId]" + delimiter : string.Empty;
        string stagingId = table.IncludeSourceId ? "CONVERT(bigint, [Id]) AS [SourceId]" + delimiter : string.Empty;
        await using SqlCommand create = Command(target,
            $"SELECT TOP (0) {stagingId}{columns} INTO {table.Stage} FROM [{table.Schema}].[{table.Name}];");
        SqlStagingCollation collations = await SqlStagingCollation.ReadAsync(create, table.Stage, cancellationToken);

        string sourceColumns = string.Join(", ", table.Columns.Select(column =>
            collations.Project(column, sourceExpressions?.TryGetValue(column, out string? value) == true ? value : $"[{column}]")));
        string filter = table.SourcePredicate is null ? string.Empty : $"WHERE {table.SourcePredicate}";
        await using SqlCommand read = Command(source, $"SELECT {sourceId}{sourceColumns} FROM [{table.Schema}].[{table.Name}] AS [source] {filter};");
        await using SqlDataReader rows = await read.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken);
        string[] mapping = table.IncludeSourceId ? ["SourceId", .. table.Columns] : table.Columns;
        using SqlBulkCopy copy = OpenBulkCopy(target, table.Stage, mapping);
        try
        {
            await copy.WriteToServerAsync(rows, cancellationToken);
        }
        catch (InvalidOperationException exception)
        {
            throw new PlanException($"Could not stage {table.Name}: {DescribeBulkCopyFailure(exception)}.");
        }
    }

    private static string DescribeBulkCopyFailure(InvalidOperationException exception)
    {
        string message = exception.Message;
        if (message.Contains("locale", StringComparison.OrdinalIgnoreCase)
            || message.Contains("collation", StringComparison.OrdinalIgnoreCase))
        {
            return "SQL bulk copy reported a locale or collation mismatch";
        }

        if (message.Contains("ColumnMapping", StringComparison.OrdinalIgnoreCase))
        {
            return "SQL bulk copy could not match a source column to the staging table";
        }

        if (message.Contains("DBNull", StringComparison.OrdinalIgnoreCase))
        {
            return "SQL bulk copy rejected a NULL value";
        }

        if (message.Contains("convert", StringComparison.OrdinalIgnoreCase)
            || message.Contains("truncat", StringComparison.OrdinalIgnoreCase)
            || message.Contains("length", StringComparison.OrdinalIgnoreCase))
        {
            return "SQL bulk copy rejected a value type or length";
        }

        if (exception.InnerException is SqlException sql)
        {
            return $"SQL bulk copy failed with SQL error {sql.Number}, state {sql.State}";
        }

        return $"SQL bulk copy failed ({exception.GetType().Name}, HRESULT 0x{exception.HResult:X8})";
    }

    public static async Task StageRowsAsync(
        SqlTransaction target, string stage, DataTable rows, CancellationToken cancellationToken)
    {
        using SqlBulkCopy copy = OpenBulkCopy(target, stage, rows.Columns.Cast<DataColumn>().Select(column => column.ColumnName).ToArray());
        await copy.WriteToServerAsync(rows, cancellationToken);
    }

    public static SqlCommand Command(SqlTransaction transaction, string sql) =>
        new(sql, transaction.Connection, transaction) { CommandTimeout = TimeoutSeconds };

    private static SqlBulkCopy OpenBulkCopy(SqlTransaction transaction, string table, string[] columns)
    {
        var copy = new SqlBulkCopy(transaction.Connection!, SqlBulkCopyOptions.KeepNulls, transaction)
        {
            DestinationTableName = table,
            EnableStreaming = true,
            BulkCopyTimeout = TimeoutSeconds,
        };
        foreach (string column in columns)
        {
            copy.ColumnMappings.Add(column, column);
        }

        return copy;
    }
}

internal sealed record StageTable(string Name, string Stage, string[] Columns, bool IncludeSourceId = false, string? SourcePredicate = null, string Schema = "dbo");
