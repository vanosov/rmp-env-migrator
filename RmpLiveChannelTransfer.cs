using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpLiveChannelTransfer(TextWriter output)
{
    private static readonly TenantInsertTable _participants =
        new(new StageTable("LiveChannelParticipant", "#ChannelParticipants", ["LiveChannelId", "Username", "GroupId"],
            IncludeSourceId: true), ["Id"], PreserveIdentity: true);

    private static readonly TenantInsertTable _playlists =
        new(new StageTable("LiveChannelPlaylists", "#ChannelPlaylists", ["LiveChannelId", "PlaylistId"]),
            ["LiveChannelId"], ParentStage: "#ChannelScope");

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "resolve databases";
        try
        {
            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await using var sourceBroadcast = new SqlConnection(configuration.Source.Broadcast.ConnectionString);
            await using var targetBroadcast = new SqlConnection(configuration.Target.Broadcast.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            await sourceBroadcast.OpenAsync(cancellationToken);
            await targetBroadcast.OpenAsync(cancellationToken);

            var sourceSettings = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            var targetSettings = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);
            await using var source = new SqlConnection(sourceSettings.ConnectionString);
            await using var target = new SqlConnection(targetSettings.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "RMP Tenant", cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(sourceBroadcast, targetBroadcast, "Broadcast", cancellationToken);

            step = "verify the Broadcast channel scope";
            // Keep both live channel inventories stable while copying the Tenant relationships.
            await using var sourceChannels = (SqlTransaction)await sourceBroadcast.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var targetChannels = (SqlTransaction)await targetBroadcast.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var channels = await ReadChannelsAsync(sourceChannels, configuration.Source.CustomerId, cancellationToken);
            var destination = await ReadChannelsAsync(targetChannels, configuration.Target.CustomerId, cancellationToken);
            if (!channels.IsSubsetOf(destination))
            {
                throw new PlanException("Target Broadcast is missing live channels. Run apply-broadcast first.");
            }

            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var targetDb = new RmpConfigurationDatabase(write);
            await targetDb.ExecuteAsync("CREATE TABLE [#ChannelScope] ([SourceId] bigint PRIMARY KEY);", cancellationToken);
            using var scope = new DataTable();
            scope.Columns.Add("SourceId", typeof(long));
            foreach (long id in channels)
            {
                scope.Rows.Add(id);
            }

            await RmpTenantStaging.StageRowsAsync(write, "#ChannelScope", scope, cancellationToken);

            step = "stage live channel participants and playlists";
            await RmpTenantStaging.StageAsync(_participants.Table, read, write, cancellationToken);
            await RmpTenantStaging.StageAsync(_playlists.Table, read, write, cancellationToken);
            await targetDb.ExecuteAsync("""
                DELETE [participant] FROM [#ChannelParticipants] AS [participant]
                WHERE NOT EXISTS (SELECT 1 FROM [#ChannelScope] AS [channel] WHERE [channel].[SourceId] = [participant].[LiveChannelId]);

                DELETE [playlist] FROM [#ChannelPlaylists] AS [playlist]
                WHERE NOT EXISTS (SELECT 1 FROM [#ChannelScope] AS [channel] WHERE [channel].[SourceId] = [playlist].[LiveChannelId]);

                IF EXISTS (
                    SELECT 1 FROM [#ChannelPlaylists] AS [playlist]
                    WHERE NOT EXISTS (
                        SELECT 1 FROM [dbo].[MediaItem] AS [media]
                        WHERE [media].[Id] = [playlist].[PlaylistId] AND ([media].[MediaType] & @playlistFlag) = @playlistFlag
                    )
                )
                    THROW 51801, 'A live channel playlist is missing in the target. Run apply-rmp-media first.', 1;

                -- An extra participant can grant access that the source channel did not grant.
                IF EXISTS (
                    SELECT 1 FROM [dbo].[LiveChannelParticipant] AS [participant]
                    INNER JOIN [#ChannelScope] AS [channel] ON [channel].[SourceId] = [participant].[LiveChannelId]
                    WHERE NOT EXISTS (
                        SELECT 1 FROM [#ChannelParticipants] AS [staged]
                        WHERE [staged].[SourceId] = [participant].[Id] AND [staged].[LiveChannelId] = [participant].[LiveChannelId]
                    )
                )
                    THROW 51204, 'A target live channel participant is absent from the source.', 1;
                """, cancellationToken, ("playlistFlag", RmpMediaTransfer.PlaylistMediaFlag));
            await read.CommitAsync(cancellationToken);

            step = "apply live channel participants";
            long participants = await RmpTenantInsert.InsertAsync(write, _participants, cancellationToken);
            step = "apply live channel playlists";
            long playlists = await RmpTenantInsert.InsertAsync(write, _playlists, cancellationToken);

            step = "commit target RMP Tenant";
            await write.CommitAsync(cancellationToken);
            await output.WriteLineAsync($"  LiveChannelParticipant: {participants} inserted");
            await output.WriteLineAsync($"  LiveChannelPlaylists: {playlists} inserted");
        }
        catch (SqlException exception) when (exception.Number == 51801)
        {
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception) when (exception.Number is 51203 or 51204 or 2601 or 2627)
        {
            throw new PlanException($"RMP live channels could not {step}: a target relationship conflicts with the source.");
        }
        catch (SqlException exception) when (exception.Number == 547)
        {
            throw new PlanException($"RMP live channels could not {step}: check that the referenced users, groups and playlists are present.");
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP live channels could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP live channels could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static async Task<HashSet<long>> ReadChannelsAsync(
        SqlTransaction transaction, int customerId, CancellationToken cancellationToken)
    {
        var database = new RmpConfigurationDatabase(transaction);
        var rows = await database.ReadAsync("""
            SELECT [Id] FROM [ls].[LiveChannel]
            WHERE [CustomerId] = @customerId AND [DeletedTime] IS NULL;
            """, cancellationToken, ("customerId", customerId));
        return rows.Select(row => (long)row["Id"]).ToHashSet();
    }
}
