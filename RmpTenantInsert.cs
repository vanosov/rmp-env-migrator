using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal static class RmpTenantInsert
{
    public static async Task<long> InsertAsync(
        SqlTransaction transaction, TenantInsertTable table, CancellationToken cancellationToken)
    {
        string targetName = $"[{table.Table.Schema}].[{table.Table.Name}]";
        string stage = table.Table.Stage;
        string[] columns = table.Table.IncludeSourceId ? ["Id", .. table.Table.Columns] : table.Table.Columns;

        string Staged(string column) => column == "Id" ? "[staged].[SourceId]" : $"[staged].[{column}]";

        string targetColumns = string.Join(", ", columns.Select(column => $"[{column}]"));
        string stagedColumns = string.Join(", ", columns.Select(Staged));
        string match = string.Join(" AND ", table.Key.Select(column => $"[existing].[{column}] = {Staged(column)}"));
        string[] payload = columns.Except(table.Key).ToArray();
        string expected = string.Join(", ", payload.Select(column => $"CONVERT(varbinary(max), {Staged(column)})"));
        string existing = string.Join(", ", payload.Select(column => $"CONVERT(varbinary(max), [existing].[{column}])"));

        string checkConflict = payload.Length == 0 ? string.Empty : $"""
            IF EXISTS (
                SELECT 1 FROM {stage} AS [staged]
                INNER JOIN {targetName} AS [existing] WITH (UPDLOCK) ON {match}
                WHERE EXISTS (SELECT {expected} EXCEPT SELECT {existing})
            )
                THROW 51203, 'Target key contains different data.', 1;
            """;

        string checkExtraLinks = table.ParentStage is null ? string.Empty : $"""
            IF EXISTS (
                SELECT 1 FROM {targetName} AS [existing] WITH (UPDLOCK)
                INNER JOIN {table.ParentStage} AS [parent] ON [parent].[SourceId] = [existing].[{table.Key[0]}]
                WHERE NOT EXISTS (SELECT 1 FROM {stage} AS [staged] WHERE {match})
            )
                THROW 51204, 'Target access or invitation is absent from the source.', 1;
            """;

        string insert = $"""
            INSERT INTO {targetName} ({targetColumns})
            SELECT {stagedColumns} FROM {stage} AS [staged]
            WHERE NOT EXISTS (SELECT 1 FROM {targetName} AS [existing] WITH (UPDLOCK) WHERE {match});
            SET @inserted = ROWCOUNT_BIG();
            """;

        if (table.PreserveIdentity)
        {
            insert = $"""
                SET IDENTITY_INSERT {targetName} ON;
                BEGIN TRY
                    {insert}
                END TRY
                BEGIN CATCH
                    SET IDENTITY_INSERT {targetName} OFF;
                    THROW;
                END CATCH;
                SET IDENTITY_INSERT {targetName} OFF;
                """;
        }

        // Compare exact values on rerun, including case-sensitive file names on case-insensitive databases.
        await using SqlCommand command = RmpTenantStaging.Command(transaction, $"""
            SET NOCOUNT ON;
            {checkConflict}
            {checkExtraLinks}
            DECLARE @inserted bigint;
            {insert}
            SELECT @inserted;
            """);
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }
}

internal sealed record TenantInsertTable(StageTable Table, string[] Key, string? ParentStage = null, bool PreserveIdentity = false);
