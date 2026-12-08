using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpConfigurationDatabase(SqlTransaction transaction)
{
    private const int CommandTimeoutSeconds = 120;

    public async Task<List<Dictionary<string, object>>> ReadAsync(
        string sql, CancellationToken cancellationToken, params (string Name, object Value)[] parameters)
    {
        await using SqlCommand command = Command(sql, parameters);
        await using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<Dictionary<string, object>>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = new Dictionary<string, object>(StringComparer.Ordinal);
            for (int column = 0; column < reader.FieldCount; column++)
            {
                row.Add(reader.GetName(column), reader.GetValue(column));
            }

            rows.Add(row);
        }

        return rows;
    }

    public async Task ExecuteAsync(
        string sql, CancellationToken cancellationToken, params (string Name, object Value)[] parameters)
    {
        await using SqlCommand command = Command(sql, parameters);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<long> MergeAsync(
        string table,
        Dictionary<string, object> row,
        string[] key,
        CancellationToken cancellationToken,
        StringComparison? keyComparison = null)
    {
        string match = string.Join(" AND ", key.Select(column => row[column] switch
        {
            DBNull => $"[{column}] IS NULL",
            string when keyComparison == StringComparison.Ordinal => $"CONVERT(varbinary(max), [{column}]) = CONVERT(varbinary(max), @{column})",
            string when keyComparison == StringComparison.OrdinalIgnoreCase => $"[{column}] COLLATE Latin1_General_100_CI_AS = @{column}",
            _ => $"[{column}] = @{column}",
        }));
        List<Dictionary<string, object>> matches = await ReadAsync(
            $"SELECT TOP (2) [Id] FROM [dbo].[{table}] WITH (UPDLOCK) WHERE {match};",
            cancellationToken,
            key.Where(column => row[column] is not DBNull).Select(column => (column, row[column])).ToArray());
        if (matches.Count > 1)
        {
            throw new PlanException($"Target {table} has more than one row for a migration key.");
        }

        if (matches.Count == 1)
        {
            long id = Convert.ToInt64(matches[0]["Id"]);
            await UpdateSeededAsync(table, id, row, cancellationToken);
            return id;
        }

        string columns = string.Join(", ", row.Keys.Select(column => $"[{column}]"));
        string values = string.Join(", ", row.Keys.Select(column => $"@{column}"));
        List<Dictionary<string, object>> inserted = await ReadAsync(
            $"INSERT INTO [dbo].[{table}] ({columns}) OUTPUT INSERTED.[Id] VALUES ({values});",
            cancellationToken,
            row.Select(entry => (entry.Key, entry.Value)).ToArray());
        return Convert.ToInt64(inserted.Single()["Id"]);
    }

    public async Task UpdateSeededAsync(
        string table, long id, Dictionary<string, object> fields, CancellationToken cancellationToken)
    {
        if (fields.Count == 0)
        {
            return;
        }

        string assignment = string.Join(", ", fields.Keys.Select(column => $"[{column}] = @{column}"));
        await using SqlCommand command = Command(
            $"UPDATE [dbo].[{table}] SET {assignment} WHERE [Id] = @migrationId;",
            [.. fields.Select(entry => (entry.Key, entry.Value)), ("migrationId", id)]);
        if (await command.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new PlanException($"Target {table} is missing the expected row with ID {id}.");
        }
    }

    public async Task<HashSet<string>> GetColumnsAsync(string table, CancellationToken cancellationToken)
    {
        const string sql = "SELECT [name] FROM sys.columns WHERE object_id = OBJECT_ID(@table, N'U');";
        List<Dictionary<string, object>> rows = await ReadAsync(sql, cancellationToken, ("table", $"dbo.{table}"));
        if (rows.Count == 0)
        {
            throw new PlanException($"RMP table {table} is missing or inaccessible.");
        }

        return rows.Select(row => (string)row["name"]).ToHashSet(StringComparer.Ordinal);
    }

    private SqlCommand Command(string sql, (string Name, object Value)[] parameters)
    {
        var command = new SqlCommand(sql, transaction.Connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        foreach ((string name, object value) in parameters)
        {
            command.Parameters.AddWithValue($"@{name}", value);
        }

        return command;
    }
}
