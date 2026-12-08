using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class SqlStagingCollation(Dictionary<string, string> collations)
{
    public static async Task<SqlStagingCollation> ReadAsync(
        SqlCommand create, string stage, CancellationToken cancellationToken)
    {
        // Create the temp table in session scope, outside the parameterized metadata batch.
        await create.ExecuteNonQueryAsync(cancellationToken);
        await using var query = new SqlCommand("""

            SELECT [name], [collation_name] FROM tempdb.sys.columns
            WHERE [object_id] = OBJECT_ID(@stagingTable) AND [collation_name] IS NOT NULL;
            """, create.Connection, create.Transaction) { CommandTimeout = create.CommandTimeout };
        query.Parameters.Add("@stagingTable", System.Data.SqlDbType.NVarChar, 256).Value = $"tempdb..{stage}";

        var metadataCollations = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using SqlDataReader metadata = await query.ExecuteReaderAsync(cancellationToken);
        while (await metadata.ReadAsync(cancellationToken))
        {
            string collation = metadata.GetString(1);
            if (!collation.All(character => char.IsAsciiLetterOrDigit(character) || character == '_'))
            {
                throw new PlanException("The target staging table has an invalid SQL collation name.");
            }

            metadataCollations.Add(metadata.GetString(0), collation);
        }

        return new SqlStagingCollation(metadataCollations);
    }

    // SqlBulkCopy requires compatible locales when streaming text from a SQL reader.
    public string Project(string column, string expression) =>
        collations.TryGetValue(column, out string? collation)
            ? $"({expression}) COLLATE {collation} AS [{column}]"
            : $"{expression} AS [{column}]";
}
