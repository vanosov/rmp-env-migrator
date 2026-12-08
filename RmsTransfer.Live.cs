using System.Data;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed partial class RmsTransfer
{
    private static readonly ResourceTable _liveEvents = new("LiveEvents", "LiveEventId",
    [
        "LiveEventId", "AccountId", "Name", "Location", "Properties_Created", "Properties_CrossSiteAccessPolicies",
        "Properties_Description", "Properties_Encoding", "Properties_Input", "Properties_LastModified", "Properties_Preview",
        "Properties_ProvisioningState", "Properties_ResourceState", "Properties_StreamOptions", "Properties_Transcriptions",
        "Properties_UseStaticHostname", .. _systemColumns,
    ]);

    private static async Task StageLiveEventsAsync(
        SqlTransaction source,
        SqlTransaction target,
        Guid sourceAccount,
        Guid targetAccount,
        string storage,
        bool hasApiVersion,
        RmsLiveConfiguration liveConfiguration,
        CancellationToken cancellationToken)
    {
        var sourceDb = new RmpConfigurationDatabase(source);
        var active = await sourceDb.ReadAsync("""
            SELECT TOP (1) [LiveEventId] FROM [dbo].[LiveEvents]
            WHERE [AccountId] = @account
                AND (COALESCE([Properties_ResourceState], 0) <> 1 OR [OperationState] = 3);
            """, cancellationToken, ("account", sourceAccount));
        if (active.Count > 0)
        {
            throw new PlanException("Stop all live events and wait for pending operations on the source RMS account before applying.");
        }

        await StageAsync(_liveEvents, source, target, sourceAccount, targetAccount, storage, hasApiVersion, cancellationToken);

        var targetDb = new RmpConfigurationDatabase(target);
        var rows = await targetDb.ReadAsync("""
            SELECT [LiveEventId], [Properties_Input], [Properties_Preview] FROM [#RmsMigrationLiveEvents];
            """, cancellationToken);
        if (rows.Count == 0)
        {
            return;
        }

        var settings = new LiveEventTargetSettings(targetDb, targetAccount, liveConfiguration);
        using var prepared = new DataTable();
        prepared.Columns.Add("LiveEventId", typeof(Guid));
        prepared.Columns.Add("Properties_Input", typeof(string));
        prepared.Columns.Add("Properties_Preview", typeof(string));
        foreach (var row in rows)
        {
            Guid eventId = (Guid)row["LiveEventId"];
            JsonObject input = ReadEventJson(row["Properties_Input"], eventId);
            JsonObject preview = ReadEventJson(row["Properties_Preview"], eventId);
            await PrepareLiveEventAsync(input, preview, eventId, settings, cancellationToken);
            prepared.Rows.Add(eventId, input.ToJsonString(), preview.ToJsonString());
        }

        await targetDb.ExecuteAsync("""
            SELECT TOP (0) [LiveEventId], [Properties_Input], [Properties_Preview]
            INTO [#RmsLiveEventSettings] FROM [#RmsMigrationLiveEvents];

            UPDATE [event]
            SET [Location] = [account].[Location], [Properties_ProvisioningState] = N'Succeeded',
                [Properties_UseStaticHostname] = COALESCE([event].[Properties_UseStaticHostname], 1)
            FROM [#RmsMigrationLiveEvents] AS [event]
            INNER JOIN [dbo].[Account] AS [account] ON [account].[MediaServiceId] = [event].[AccountId];
            """, cancellationToken);
        await RmpTenantStaging.StageRowsAsync(target, "#RmsLiveEventSettings", prepared, cancellationToken);
        await targetDb.ExecuteAsync("""
            UPDATE [event]
            SET [Properties_Input] = [prepared].[Properties_Input], [Properties_Preview] = [prepared].[Properties_Preview]
            FROM [#RmsMigrationLiveEvents] AS [event]
            INNER JOIN [#RmsLiveEventSettings] AS [prepared] ON [prepared].[LiveEventId] = [event].[LiveEventId];
            """, cancellationToken);
    }

    private static async Task PrepareLiveEventAsync(
        JsonObject input,
        JsonObject preview,
        Guid eventId,
        LiveEventTargetSettings settings,
        CancellationToken cancellationToken)
    {
        foreach (string field in new[]
        {
            "runId", "forceStopOperationId", "forceStopPreviousOperationId", "resetOperationId", "startExecutionDeadline",
            "ingestAdmission", "whipCodecRejection", "recordingPersistence", "recordingShareName", "recordingAssetId",
            "deployedNodeVersion", "timedMetadataEndpoints",
        })
        {
            input.Remove(field);
        }

        bool v2 = input["liveApiVersion"]?.ToString() == "2" || input["universalIngest"]?.ToString() == "true";
        bool webRtc = v2 && input["ingestMode"]?.ToString() is "webrtc" or "1";
        string protocol = input["streamingProtocol"]?.ToString() ?? string.Empty;
        string key = v2 ? RequireV2StreamKey(input, eventId) : eventId.ToString("D");
        input["accessToken"] = key;
        input["endpoints"] = (v2, webRtc, protocol) switch
        {
            (true, true, _) => ClearSrtSettings(input),
            (true, false, _) => await BuildOmeEndpointsAsync(input, key, settings, universal: true, cancellationToken),
            (false, _, "3" or "SRT" or "SRTEnum") => await BuildLegacySrtAsync(input, eventId, settings, cancellationToken),
            (false, _, "4" or "RTSPPush" or "RTSPPushEnum") => await BuildRtspPushAsync(input, key, settings, cancellationToken),
            (false, _, "5" or "RTSPPull" or "RTSPPullEnum") => RequirePullEndpoint(input, eventId),
            (false, _, "" or "1" or "2" or "FragmentedMP4" or "FragmentedMP4Enum" or "RTMP" or "RTMPEnum") =>
                BuildLegacyRtmp(input, (await settings.ReadAsync(cancellationToken)).Host),
            _ => throw new PlanException($"RMS live event {eventId} uses an unsupported legacy ingest protocol."),
        };

        if (v2)
        {
            input.Remove("streamingProtocol");
            preview.Remove("endpoints");
            preview.Remove("previewLocator");
        }
        else if (preview["endpoints"] is JsonArray { Count: > 0 } endpoints)
        {
            string previewHost = await settings.PreviewHostAsync(cancellationToken);
            foreach (JsonNode? endpoint in endpoints)
            {
                if (!Uri.TryCreate(endpoint?["url"]?.ToString(), UriKind.Absolute, out Uri? url) || url.Scheme != "https"
                    || !string.IsNullOrEmpty(url.UserInfo))
                {
                    throw new PlanException($"RMS live event {eventId} has an invalid preview endpoint.");
                }

                endpoint!["url"] = new UriBuilder(url) { Host = previewHost, Port = -1, Query = "", Fragment = "" }.Uri.AbsoluteUri;
            }
        }
    }

    private static JsonObject ReadEventJson(object value, Guid eventId)
    {
        try
        {
            if (value is DBNull)
            {
                return new JsonObject();
            }

            if (value is string json && JsonNode.Parse(json) is JsonObject settings)
            {
                return settings;
            }
        }
        catch (JsonException)
        {
            // Report the event identity without echoing JSON that can contain credentials.
        }

        throw new PlanException($"RMS live event {eventId} has invalid settings JSON.");
    }

    private static string RequireV2StreamKey(JsonObject input, Guid eventId)
    {
        string? key = input["accessToken"]?.ToString();
        if (key?.Length != 59 || key[36] != '_' || !Guid.TryParseExact(key.AsSpan(0, 36), "D", out Guid id) || id != eventId
            || key.AsSpan(37).IndexOfAnyExcept("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".AsSpan()) >= 0)
        {
            throw new PlanException($"RMS live event {eventId} has no valid V2 stream key. Rotate the key before migrating.");
        }

        return key;
    }

    private static JsonArray ClearSrtSettings(JsonObject input)
    {
        foreach (string field in new[] { "srtPassphrase", "srtStreamId", "srtNodePassphrase", "srtLatency", "srtMaxBW" })
        {
            input.Remove(field);
        }

        return [];
    }

    private static JsonArray BuildLegacyRtmp(JsonObject input, string host)
    {
        ClearSrtSettings(input);
        return RtmpEndpoints(host);
    }

    private static JsonArray RtmpEndpoints(string host) =>
    [
        Endpoint("RTMP", new UriBuilder("rtmp", host, 1935, "live").Uri.AbsoluteUri),
        Endpoint("RTMPS", new UriBuilder("rtmps", host, 1936, "live").Uri.AbsoluteUri),
    ];

    private static async Task<JsonArray> BuildOmeEndpointsAsync(
        JsonObject input, string key, LiveEventTargetSettings settings, bool universal, CancellationToken cancellationToken)
    {
        var configuration = await settings.ReadAsync(cancellationToken);
        string srtUrl = new UriBuilder("srt", configuration.Host, 9710).Uri.GetLeftPart(UriPartial.Authority);
        string streamId = $"rms/srt/{key}";
        input["srtPassphrase"] = RequireSetting(settings.Configuration.OmePassphrase, "omePassphrase");
        input["srtStreamId"] = streamId;
        SetSrtTiming(input, configuration);
        if (!universal)
        {
            return [Endpoint("SRT", srtUrl)];
        }

        var endpoints = RtmpEndpoints(configuration.Host);
        endpoints.Add(Endpoint("SRT",
            $"{srtUrl}?streamid={Uri.EscapeDataString(streamId)}&mode=caller&latency={configuration.Latency}&pbkeylen=16"));
        return endpoints;
    }

    private static async Task<JsonArray> BuildLegacySrtAsync(
        JsonObject input, Guid eventId, LiveEventTargetSettings settings, CancellationToken cancellationToken)
    {
        var configuration = await settings.ReadAsync(cancellationToken);
        if (configuration.Ome)
        {
            return await BuildOmeEndpointsAsync(input, eventId.ToString("D"), settings, universal: false, cancellationToken);
        }

        string host = ValidateHost(RequireSetting(settings.Configuration.DirectSrtHost, "directSrtHost"));
        int port = await settings.ReserveSrtPortAsync(eventId, cancellationToken);
        input["srtStreamId"] = eventId.ToString("D");
        input["srtPassphrase"] = input["srtNodePassphrase"]?.DeepClone()
            ?? throw new PlanException($"RMS live event {eventId} is missing the node passphrase required by direct SRT.");
        SetSrtTiming(input, configuration);
        return [Endpoint("SRT", new UriBuilder("srt", host, port).Uri.GetLeftPart(UriPartial.Authority))];
    }

    private static async Task<JsonArray> BuildRtspPushAsync(
        JsonObject input, string key, LiveEventTargetSettings settings, CancellationToken cancellationToken)
    {
        ClearSrtSettings(input);
        string host = (await settings.ReadAsync(cancellationToken)).Host;
        string id = RequireSetting(settings.Configuration.RtspSignId, "rtspSignId");
        string app = RequireSetting(settings.Configuration.RtspSignApp, "rtspSignApp");
        string phrase = RequireSetting(settings.Configuration.RtspSignPassphrase, "rtspSignPassphrase");
        // RMS v1 RTSP Push uses its existing publish-sign format with the target signing options.
        string checksum = Convert.ToBase64String(MD5.HashData(Encoding.UTF8.GetBytes($"{id}/{app}/{key}{phrase}")));
        string sign = Convert.ToBase64String(Encoding.UTF8.GetBytes($"id={id}&sign={checksum}&ip="));
        return [Endpoint("RTSPPush", new UriBuilder("rtsp", host, 554, $"/rmpproxy/{key}")
        {
            Query = $"publishsign={sign}",
        }.Uri.AbsoluteUri)];
    }

    private static JsonArray RequirePullEndpoint(JsonObject input, Guid eventId)
    {
        ClearSrtSettings(input);
        if (input["endpoints"] is JsonArray { Count: 1 } endpoints
            && Uri.TryCreate(endpoints[0]?["url"]?.ToString(), UriKind.Absolute, out Uri? url)
            && url.Scheme is "rtsp" or "rtsps")
        {
            return (JsonArray)endpoints.DeepClone();
        }

        throw new PlanException($"RMS live event {eventId} has an invalid RTSP Pull endpoint.");
    }

    private static void SetSrtTiming(JsonObject input, LiveIngestSettings settings)
    {
        input["srtLatency"] = settings.Latency;
        input["srtMaxBW"] = settings.MaxBandwidth;
    }

    private static JsonObject Endpoint(string protocol, string url) => new() { ["protocol"] = protocol, ["url"] = url };

    private static string RequireSetting(string? value, string name) => string.IsNullOrWhiteSpace(value)
        ? throw new PlanException($"Fill in target.rmsLive.{name} in migration.json for target RMS live ingest.")
        : value;

    private static string ValidateHost(string host)
    {
        return Uri.CheckHostName(host) is UriHostNameType.Unknown
            ? throw new PlanException("The target RMS live hostname is invalid.")
            : host;
    }

    private static async Task ValidateLiveEventNamesAsync(SqlTransaction target, CancellationToken cancellationToken)
    {
        await using SqlCommand command = CreateCommand(target, """
            SELECT TOP (1) 1
            FROM [#RmsMigrationLiveEvents] AS [event]
            WHERE EXISTS (
                SELECT 1 FROM [dbo].[LiveEvents] AS [existing]
                WHERE [existing].[AccountId] = [event].[AccountId] AND [existing].[Name] = [event].[Name]
                    AND [existing].[LiveEventId] <> [event].[LiveEventId]
            )
            OR EXISTS (
                SELECT 1 FROM [#RmsMigrationLiveEvents] AS [other]
                WHERE [other].[Name] = [event].[Name] AND [other].[LiveEventId] <> [event].[LiveEventId]
            );
            """);
        if (await command.ExecuteScalarAsync(cancellationToken) is not null)
        {
            throw new PlanException("An RMS live event name is associated with more than one GUID in the selected account.");
        }
    }

    private sealed record LiveIngestSettings(string Host, bool Ome, int Latency, long MaxBandwidth);

    private sealed class LiveEventTargetSettings(RmpConfigurationDatabase target, Guid account, RmsLiveConfiguration configuration)
    {
        private LiveIngestSettings? _settings;
        private string? _previewHost;

        public RmsLiveConfiguration Configuration { get; } = configuration;

        public async Task<LiveIngestSettings> ReadAsync(CancellationToken cancellationToken)
        {
            if (_settings is not null)
            {
                return _settings;
            }

            var rows = await target.ReadAsync("""
                SELECT LOWER([Key]) AS [Key], [Value] FROM [dbo].[Settings]
                WHERE LOWER([Key]) IN ('live.ingest.host', 'live.srt.proxy.type', 'live.srt.latency', 'live.srt.maxbw');
                """, cancellationToken);
            string? Get(string key) => rows.SingleOrDefault(row => (string)row["Key"] == key)?["Value"] as string;
            string host = ValidateHost((Get("live.ingest.host") ?? RequireSetting(Configuration.IngestHost, "ingestHost")).Trim());
            bool ome = StringComparer.OrdinalIgnoreCase.Equals(Get("live.srt.proxy.type")?.Trim(), "ome");
            int latency = int.TryParse(Get("live.srt.latency"), out int value) && value > 0 ? value : 1000;
            long maxBandwidth = long.TryParse(Get("live.srt.maxbw"), out long length) && length > 0 ? length : 50000000;
            _settings = new LiveIngestSettings(host, ome, latency, maxBandwidth);
            return _settings;
        }

        public async Task<string> PreviewHostAsync(CancellationToken cancellationToken)
        {
            if (_previewHost is not null)
            {
                return _previewHost;
            }

            var rows = await target.ReadAsync("""
                SELECT [Properties_HostName] AS [HostName] FROM [dbo].[StreamingEndpoints]
                WHERE [AccountId] = @account AND [Name] = N'default';
                """, cancellationToken, ("account", account));
            if (rows.Count != 1 || rows[0]["HostName"] is not string host)
            {
                throw new PlanException("Target RMS has no unique default playback endpoint for the migrated live events.");
            }

            _previewHost = ValidateHost(host);
            return _previewHost;
        }

        public async Task<int> ReserveSrtPortAsync(Guid eventId, CancellationToken cancellationToken)
        {
            if (Configuration.DirectSrtPorts is not int count)
            {
                throw new PlanException("Fill in target.rmsLive.directSrtPorts in migration.json with the target RMS SRT port count.");
            }

            var rows = await target.ReadAsync("""
                DECLARE @port int = (SELECT [Port] FROM [dbo].[SrtPorts] WITH (UPDLOCK) WHERE [EventId] = @eventId);
                IF @port IS NULL
                BEGIN
                    SET @port = 10000;
                    WHILE @port <= @last AND EXISTS (SELECT 1 FROM [dbo].[SrtPorts] WITH (UPDLOCK) WHERE [Port] = @port)
                        SET @port += 1;
                    IF @port <= @last
                        INSERT INTO [dbo].[SrtPorts] ([EventId], [Port]) VALUES (@eventId, @port);
                END;
                SELECT @port AS [Port] WHERE @port BETWEEN 10000 AND @last;
                """, cancellationToken, ("eventId", eventId), ("last", 10000 + count - 1));
            if (rows.Count != 1)
            {
                throw new PlanException("Target RMS has no available direct SRT port for the migrated live events.");
            }

            return (int)rows[0]["Port"];
        }
    }
}
