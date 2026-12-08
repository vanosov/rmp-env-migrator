using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed record MigrationConfiguration(
    EnvironmentConfiguration Source,
    EnvironmentConfiguration Target,
    IReadOnlyDictionary<long, string> BroadcastRmsLiveEvents,
    RmsLiveConfiguration RmsLive)
{
    public static async Task<(MigrationConfiguration Configuration, string Fingerprint)> LoadAsync(string path, CancellationToken cancellationToken)
    {
        byte[] file = await File.ReadAllBytesAsync(path, cancellationToken);
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        };

        ConfigurationFile? config = JsonSerializer.Deserialize<ConfigurationFile>(file, options);
        var errors = new List<string>();
        ValidateEnvironment(config?.Source, "source", errors);
        ValidateEnvironment(config?.Target, "target", errors);
        if (config?.Source?.RmsLive is not null)
        {
            errors.Add("RMS live settings belong under target.rmsLive.");
        }

        Dictionary<long, string> liveEvents = config?.BroadcastRmsLiveEvents ?? [];
        if (liveEvents.Any(item => item.Key <= 0 || string.IsNullOrWhiteSpace(item.Value) || item.Value.Length > 32
            || !StringComparer.Ordinal.Equals(item.Value, item.Value.Trim())))
        {
            errors.Add("broadcastRmsLiveEvents must map positive Broadcast source IDs to target RMS live event names.");
        }

        var live = config?.Target?.RmsLive ?? new RmsLiveConfiguration();
        if (live.DirectSrtPorts is < 1 or > 55536)
        {
            errors.Add("target.rmsLive.directSrtPorts must be between 1 and 55536 when provided.");
        }

        if (errors.Count != 0)
        {
            throw new PlanException("Correct these fields in migration.json:" + Environment.NewLine
                + string.Join(Environment.NewLine, errors.Select(error => $"  - {error}")));
        }

        var configuration = new MigrationConfiguration(Resolve(config!.Source!), Resolve(config.Target!), liveEvents, live);
        return (configuration, Convert.ToHexString(SHA256.HashData(file)));
    }

    internal static SqlConnectionStringBuilder ParseConnection(string? value, string label)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new PlanException($"{label}: SQL connection string is missing.");
        }

        SqlConnectionStringBuilder connection;
        try
        {
            connection = new SqlConnectionStringBuilder(value);
        }
        catch (ArgumentException)
        {
            throw new PlanException($"{label}: invalid SQL connection string.");
        }

        if (string.IsNullOrWhiteSpace(connection.DataSource) || string.IsNullOrWhiteSpace(connection.InitialCatalog))
        {
            throw new PlanException($"{label}: the connection must specify a SQL server and database.");
        }

        connection.PersistSecurityInfo = false;
        return connection;
    }

    private static void ValidateEnvironment(EnvironmentFile? environment, string key, List<string> errors)
    {
        if (environment?.CustomerId is not > 0)
        {
            errors.Add($"{key}.customerId must be a positive RMP Global customer ID.");
        }

        if (environment?.RmsAccountId == Guid.Empty)
        {
            errors.Add($"{key}.rmsAccountId must be a non-empty GUID when provided.");
        }

        ValidateConnection(environment?.GlobalConnectionString, $"{key}.globalConnectionString", errors);
        ValidateConnection(environment?.BroadcastConnectionString, $"{key}.broadcastConnectionString", errors);
        ValidateConnection(environment?.RmsConnectionString, $"{key}.rmsConnectionString", errors);
    }

    private static void ValidateConnection(string? value, string key, List<string> errors)
    {
        try
        {
            ParseConnection(value, key);
        }
        catch (PlanException exception)
        {
            errors.Add(exception.Message);
        }
    }

    private static EnvironmentConfiguration Resolve(EnvironmentFile file) => new(
        file.CustomerId,
        file.RmsAccountId,
        ParseConnection(file.GlobalConnectionString, "RMP Global"),
        ParseConnection(file.BroadcastConnectionString, "Broadcast"),
        ParseConnection(file.RmsConnectionString, "RMS"));

    private sealed record ConfigurationFile(
        EnvironmentFile? Source,
        EnvironmentFile? Target,
        Dictionary<long, string>? BroadcastRmsLiveEvents);

    private sealed record EnvironmentFile(
        int CustomerId,
        Guid? RmsAccountId,
        string? GlobalConnectionString,
        string? BroadcastConnectionString,
        string? RmsConnectionString,
        RmsLiveConfiguration? RmsLive);
}

internal sealed record EnvironmentConfiguration(
    int CustomerId,
    Guid? RmsAccountId,
    SqlConnectionStringBuilder Global,
    SqlConnectionStringBuilder Broadcast,
    SqlConnectionStringBuilder Rms);

internal sealed record RmsLiveConfiguration(
    string? IngestHost = null,
    string? OmePassphrase = null,
    string? DirectSrtHost = null,
    int? DirectSrtPorts = null,
    string? RtspSignId = null,
    string? RtspSignApp = null,
    string? RtspSignPassphrase = null);

internal sealed class PlanException(string message) : Exception(message);
