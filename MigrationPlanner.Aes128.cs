using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed partial class MigrationPlanner
{
    private const string ContentKeyPolicySetting = "PlaybackProtection.Aes128.ContentKeyPolicyName";
    private const string DefaultContentKeyPolicy = "rmp-aes128-policy";

    private static string DescribeAes128(IReadOnlyList<PlaybackApplication> applications)
    {
        int protectedCount = applications.Count(application => application.UsesAes128);
        return protectedCount == 0
            ? "Disabled"
            : $"Enabled ({protectedCount}/{applications.Count} active applications)";
    }

    private async Task CheckAes128Async(
        EnvironmentConfiguration target, IReadOnlyList<PlaybackApplication> sources, IReadOnlyList<PlaybackApplication> targets,
        Guid targetAccount, CancellationToken cancellationToken)
    {
        PlaybackApplication[] protectedSources = sources.Where(application => application.UsesAes128).ToArray();
        int protectedTargetCount = targets.Count(application => application.UsesAes128);
        if (protectedSources.Length != protectedTargetCount)
        {
            throw new PlanException($"AES-128 encryption mismatch. Source: {DescribeAes128(sources)}. Target: {DescribeAes128(targets)}.");
        }

        if (protectedSources.Length == 0)
        {
            return;
        }

        var policies = new HashSet<string>(StringComparer.Ordinal);
        var matchedTargets = new HashSet<int>();
        foreach (PlaybackApplication source in protectedSources)
        {
            PlaybackApplication? match = PortalApplication.Match(source, sources, targets);
            if (match is null || !match.UsesAes128 || !matchedTargets.Add(match.Id))
            {
                throw new PlanException($"AES-128 encryption mismatch. Source application {source.Id} ({source.Title}) has no matching AES-128-enabled target application.");
            }

            if (!StringComparer.OrdinalIgnoreCase.Equals(source.Policy, match.Policy))
            {
                throw new PlanException(
                    $"Target RMP application {match.Id} must use content key policy '{source.Policy}' for retained locators; configured policy is '{match.Policy}'.");
            }

            policies.Add(source.Policy);
            policies.Add(match.Policy);
        }

        int verifiedPolicies = await ReadDatabaseAsync(
            "Target RMS AES-128 policies", target.Rms, (connection, token) =>
                CheckContentKeyPoliciesAsync(connection, targetAccount, policies, token), cancellationToken);

        await output.WriteLineAsync($"  AES-128 content key policies verified in Target RMS: {verifiedPolicies}.");
    }

    private static async Task<IReadOnlyList<PlaybackApplication>> ReadPlaybackApplicationsAsync(
        SqlConnection connection,
        int customerId,
        CancellationToken cancellationToken)
    {
        // RMP releases before AES-128 have Settings without the PlaybackProtectionType column.
        const string detectSql = """
            SELECT TOP (0) [Id] FROM [dbo].[Settings];
            SELECT COL_LENGTH(N'dbo.Settings', N'PlaybackProtectionType');
            """;
        await using (var detect = new SqlCommand(detectSql, connection) { CommandTimeout = QueryTimeoutSeconds })
        await using (SqlDataReader schema = await detect.ExecuteReaderAsync(cancellationToken))
        {
            await schema.NextResultAsync(cancellationToken);
            await schema.ReadAsync(cancellationToken);
            if (await schema.IsDBNullAsync(0, cancellationToken))
            {
                return [];
            }
        }

        const string sql = """
            SELECT [app].[Id], [app].[Type], [app].[Title], [settings].[PlaybackProtectionType], [policy].[Value]
            FROM [dbo].[Application] AS [app]
            INNER JOIN [dbo].[Settings] AS [settings] ON [settings].[Id] = [app].[Id]
            OUTER APPLY (
                SELECT TOP (1) [configuration].[Value]
                FROM [dbo].[ApplicationConfigurationSetting] AS [configuration]
                WHERE [configuration].[CustomerId] = @customerId
                    AND [configuration].[Name] COLLATE Latin1_General_100_BIN2 = @policySetting
                    AND ([configuration].[ApplicationId] = [app].[Id] OR [configuration].[ApplicationId] IS NULL)
                ORDER BY [configuration].[ApplicationId] DESC, [configuration].[Id]
            ) AS [policy]
            WHERE [app].[CustomerId] = @customerId AND [app].[IsEnabled] = 1
            ORDER BY [app].[Id];
            """;

        await using SqlCommand command = CreateCustomerCommand(connection, sql, customerId);
        command.Parameters.Add("@policySetting", SqlDbType.NVarChar, 50).Value = ContentKeyPolicySetting;
        await using SqlDataReader rows = await command.ExecuteReaderAsync(cancellationToken);

        var applications = new List<PlaybackApplication>();
        while (await rows.ReadAsync(cancellationToken))
        {
            string? protection = rows.IsDBNull(3) ? null : rows.GetString(3);
            string? policy = rows.IsDBNull(4) ? null : rows.GetString(4);
            bool usesAes128 = StringComparer.OrdinalIgnoreCase.Equals(protection?.Trim(), "AES128")
                || (int.TryParse(protection, out int mode) && mode == 1);

            applications.Add(new PlaybackApplication(
                rows.GetInt32(0),
                rows.GetByte(1),
                rows.IsDBNull(2) ? null : rows.GetString(2),
                usesAes128,
                string.IsNullOrWhiteSpace(policy) ? DefaultContentKeyPolicy : policy));
        }

        return applications;
    }

    private static async Task<int> CheckContentKeyPoliciesAsync(
        SqlConnection connection,
        Guid accountId,
        HashSet<string> policies,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT TOP (1) 1
            FROM [dbo].[ContentKeyPolicies]
            WHERE [AccountId] = @accountId AND [Name] = @policyName;
            """;

        await using var command = new SqlCommand(sql, connection) { CommandTimeout = QueryTimeoutSeconds };
        command.Parameters.Add("@accountId", SqlDbType.UniqueIdentifier).Value = accountId;
        SqlParameter name = command.Parameters.Add("@policyName", SqlDbType.NVarChar, -1);
        foreach (string policy in policies)
        {
            name.Value = policy;
            if (await command.ExecuteScalarAsync(cancellationToken) is null)
            {
                throw new PlanException($"Target RMS account {accountId} is missing AES-128 content key policy '{policy}'.");
            }
        }

        return policies.Count;
    }

    private sealed record PlaybackApplication(int Id, byte Type, string? Title, bool UsesAes128, string Policy)
        : PortalApplication(Id, Type, Title);
}
