using System.Data;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpMediaDependentsTransfer(TextWriter output)
{
    private static readonly TenantInsertTable[] _details =
    [
        MediaRows("CC", ["MediaId", "LanguageId", "CcType", "Status"], ["MediaId", "LanguageId", "CcType"]),
        MediaRows("Attachment", ["MediaId", "LiveStreamId", "LiveStreamTemplateId", "Kind", "Name", "OriginalFileName",
            "UploadedBy", "UploadedDate"], ["Id"], preserveIdentity: true),
        MediaRows("MediaAudioTrack", ["MediaId", "LanguageId", "Title", "TrackType", "Status", "Source",
            "UploadedFileName", "Duration", "BitRate", "CreatedDate", "CreatedBy", "Error"], ["Id"], preserveIdentity: true),
        MediaRows("MetaDataFieldValue", ["MediaId", "LiveStreamId", "LiveStreamTemplateId", "MetaDataFieldId", "Value", "Order"],
            ["Id"], preserveIdentity: true),
    ];

    private static readonly TenantInsertTable[] _links =
    [
        new(new StageTable("Tags", "#Tags", ["Name", "CreatedDate"], IncludeSourceId: true,
            SourcePredicate: $"EXISTS (SELECT 1 FROM [dbo].[Medias2Tags] AS [link] WHERE [link].[TagId] = [source].[Id] "
                + $"AND {RmpMediaTransfer.ForNonLiveMedia("MediaId", "link")})"), ["Id"], PreserveIdentity: true),
        new(new StageTable("MediaQuality", "#MediaQuality",
            ["Name", "Width", "Height", "Bitrate", "OrderIndex", "IsDefault", "TranscodingType", "QualityType"],
            SourcePredicate: $"EXISTS (SELECT 1 FROM [dbo].[Media2Quality] AS [link] WHERE [link].[QualityName] = [source].[Name] "
                + $"AND {RmpMediaTransfer.ForNonLiveMedia("MediaId", "link")})"), ["Name"]),
        MediaRows("Group2Media", ["MediaId", "GroupId", "AddedDate", "IsEnabled", "UserName", "IsPinned", "PinnedOrder", "FolderId"],
            ["MediaId", "GroupId"], protectScope: true),
        MediaRows("Category2Media", ["MediaId", "CategoryId"], ["MediaId", "CategoryId"], protectScope: true),
        MediaRows("FavoritesMedia", ["MediaId", "UserName", "FolderId", "AddedDate"], ["MediaId", "UserName"]),
        MediaRows("Medias2Tags", ["MediaId", "TagId"], ["MediaId", "TagId"]),
        MediaRows("MediaPermissions", ["MediaId", "UserName"], ["MediaId", "Id"], preserveIdentity: true, protectScope: true),
        MediaRows("FeaturedVideos", ["MediaItemId", "SiteId", "Odrer"], ["Id"], "MediaItemId", preserveIdentity: true),
        MediaRows("MediaOrigin", ["MediaId", "Unique", "FileSize", "OriginalFileName", "IsActive", "UploadedBy",
            "UploadedDate", "WatchFolderSourceLocation", "UploadedFileName"], ["Id"], preserveIdentity: true),
        MediaRows("Media2Quality", ["MediaId", "QualityName", "QualityType", "Bitrate", "Width", "Height",
            "FileSize", "Uri", "OrderIndex", "IsDefault"], ["MediaId", "QualityName"]),
        MediaRows("ExternalMediaItem", ["PublicId", "ExternalId"], ["Id"], "Id"),
        MediaRows("MediaStats", ["Views", "Uploads", "CommentsCount", "PlaylistVideosCount", "LikesCount", "MobileViews"], ["Id"], "Id"),
        MediaRows("PlayList2Videos", ["PlayListId", "VideoId", "AddedDate", "Order"], ["PlayListId", "VideoId", "Order"],
            "PlayListId", otherMediaId: "VideoId"),
        MediaRows("MediaRelations", ["MediaIdA", "MediaIdB"], ["MediaIdA", "MediaIdB"], "MediaIdA", otherMediaId: "MediaIdB"),
        MediaRows("RelatedLinks", ["MediaId", "Link", "Description"], ["Id"], preserveIdentity: true),
        MediaRows("MediaLike", ["MediaId", "UserName", "AddedDate"], ["MediaId", "UserName"]),
        MediaRows("MediaHistory", ["UserName", "MediaId", "CreatedDate"], ["MediaId", "UserName"]),
        MediaRows("AbuseReport", ["MediaId", "UserName", "Reason", "CreatedDate", "Comment"], ["MediaId", "UserName"]),
        MediaRows("CommentItem", ["Text", "CreatedDate", "MediaId", "UpdatedDate", "UserName", "ParentId", "ReplyTo"],
            ["Id"], preserveIdentity: true),
        new(new StageTable("CommentRating", "#CommentRating", ["IsLike", "CreatedDate", "UserName", "CommentId"], IncludeSourceId: true,
            SourcePredicate: $"EXISTS (SELECT 1 FROM [dbo].[CommentItem] AS [comment] WHERE [comment].[Id] = [source].[CommentId] "
                + $"AND {RmpMediaTransfer.ForNonLiveMedia("MediaId", "comment")})"), ["Id"], PreserveIdentity: true),
        MediaRows("MediaMeetingMinutes", ["MediaId", "Status", "ErrorMessage", "IsEnabled", "LanguageId", "CreatedDate", "CreatedBy"],
            ["Id"], preserveIdentity: true),
    ];

    private static readonly TenantInsertTable _aliases =
        new(new StageTable("MediaAlias", "#MediaAlias", ["Alias", "EncryptedMediaId"]), ["Alias"]);

    public async Task ApplyAsync(MigrationConfiguration configuration, bool details, CancellationToken cancellationToken)
    {
        string step = "resolve the Tenant databases";
        try
        {
            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            SqlConnectionStringBuilder sourceTenant = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            SqlConnectionStringBuilder targetTenant = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);
            await using var source = new SqlConnection(sourceTenant.ConnectionString);
            await using var target = new SqlConnection(targetTenant.ConnectionString);
            await source.OpenAsync(cancellationToken);
            await target.OpenAsync(cancellationToken);
            await RmpConfigurationTransfer.RequireDifferentDatabasesAsync(source, target, "RMP Tenant", cancellationToken);

            // Each pass reads a stable inventory and commits its dependent rows together.
            await using var read = (SqlTransaction)await source.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            await using var write = (SqlTransaction)await target.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken);
            var sourceDb = new RmpConfigurationDatabase(read);
            var targetDb = new RmpConfigurationDatabase(write);

            step = "check prerequisites from the first media pass";
            var scope = new StageTable("MediaItem", "#MediaScope", [], IncludeSourceId: true, SourcePredicate: RmpMediaTransfer.NonLive("source"));
            await RmpTenantStaging.StageAsync(scope, read, write, cancellationToken);
            await targetDb.ExecuteAsync("""
                CREATE UNIQUE CLUSTERED INDEX [MigrationMedia] ON [#MediaScope] ([SourceId]);
                IF EXISTS (
                    SELECT [SourceId] FROM [#MediaScope]
                    EXCEPT
                    SELECT [media].[Id] FROM [dbo].[MediaItem] AS [media]
                    INNER JOIN [dbo].[MediaItemOptions] AS [options] ON [options].[Id] = [media].[Id]
                    WHERE [media].[LiveStreamId] IS NULL AND [media].[LiveChannelId] IS NULL
                )
                    THROW 51401, 'Target media or options are missing. Run apply-rmp-media first.', 1;
                """, cancellationToken);

            var tables = new List<TenantInsertTable>();
            foreach (TenantInsertTable table in details ? _details : _links)
            {
                step = $"stage {table.Table.Name}";
                if (table.Table.Name == "MediaMeetingMinutes"
                    && !await HasTableAsync(sourceDb, table.Table.Name, cancellationToken))
                {
                    continue;
                }

                if (table.Table.Name is "Attachment" or "MetaDataFieldValue")
                {
                    await StageMediaOnlyAsync(table.Table, read, write, sourceDb, cancellationToken);
                }
                else
                {
                    await RmpTenantStaging.StageAsync(table.Table, read, write, cancellationToken);
                }

                tables.Add(table);
            }

            if (!details)
            {
                step = "translate media aliases to the target customer ID";
                bool hasSourceAliases = await HasTableAsync(sourceDb, _aliases.Table.Name, cancellationToken);
                if (hasSourceAliases || configuration.Source.CustomerId != configuration.Target.CustomerId)
                {
                    await StageAliasesAsync(sourceDb, targetDb, write, configuration, hasSourceAliases, cancellationToken);
                    tables.Add(_aliases);
                }
            }

            step = "map languages and dependent references";
            if (details || tables.Any(table => table.Table.Name == "MediaMeetingMinutes"))
            {
                await RmpTenantStaging.StageMapAsync(write, "#LanguageMap",
                    await RmpTenantStaging.MapLookupAsync(sourceDb, targetDb, "Language", "Abbreviation", cancellationToken),
                    cancellationToken);
            }

            if (details)
            {
                await RmpTenantStaging.StageMapAsync(write, "#FieldMap",
                    await RmpTenantStaging.MapLookupAsync(sourceDb, targetDb, "MetaDataField", "Name", cancellationToken),
                    cancellationToken);
                await RemapAsync(targetDb, "#CC", "LanguageId", "#LanguageMap", cancellationToken);
                await RemapAsync(targetDb, "#MediaAudioTrack", "LanguageId", "#LanguageMap", cancellationToken);
                await RemapAsync(targetDb, "#MetaDataFieldValue", "MetaDataFieldId", "#FieldMap", cancellationToken);
            }
            else
            {
                Dictionary<int, int> sites = await RmpTenantStaging.MapSitesAsync(sourceGlobal, targetGlobal, configuration, cancellationToken);
                await RmpTenantStaging.StageMapAsync(write, "#SiteMap", sites, cancellationToken);
                await RemapAsync(targetDb, "#FeaturedVideos", "SiteId", "#SiteMap", cancellationToken);
                if (tables.Any(table => table.Table.Name == "MediaMeetingMinutes"))
                {
                    await RemapAsync(targetDb, "#MediaMeetingMinutes", "LanguageId", "#LanguageMap", cancellationToken);
                }

                await targetDb.ExecuteAsync("""
                    IF EXISTS (
                        SELECT 1 FROM [#FavoritesMedia] AS [source]
                        LEFT JOIN [dbo].[FavoritesFolder] AS [folder]
                            ON [folder].[Id] = [source].[FolderId] AND [folder].[UserName] = [source].[UserName]
                        WHERE [folder].[Id] IS NULL
                    )
                        THROW 51403, 'A favorite references a missing folder or a folder owned by a different user.', 1;
                    """, cancellationToken);
            }

            await read.CommitAsync(cancellationToken);

            var counts = new List<(string Table, long Inserted)>();
            foreach (TenantInsertTable table in tables)
            {
                step = $"apply {table.Table.Name}";
                long count = await RmpTenantInsert.InsertAsync(write, table, cancellationToken);
                counts.Add((table.Table.Name, count));
            }

            step = "commit target Tenant";
            await write.CommitAsync(cancellationToken);

            foreach ((string table, long inserted) in counts)
            {
                await output.WriteLineAsync($"  {table}: {inserted} inserted");
            }
        }
        catch (SqlException exception) when (exception.Number is 51401 or 51402 or 51403 or 51405)
        {
            throw new PlanException(exception.Message);
        }
        catch (SqlException exception) when (exception.Number is 51203 or 2601 or 2627)
        {
            throw new PlanException($"RMP media could not {step}: an existing target key contains different data.");
        }
        catch (SqlException exception) when (exception.Number == 51204)
        {
            throw new PlanException($"RMP media could not {step}: an existing target relationship is absent from the source.");
        }
        catch (SqlException exception)
        {
            throw new PlanException($"RMP media could not {step} (SQL error {exception.Number}, state {exception.State}).");
        }
        catch (InvalidOperationException)
        {
            throw new PlanException($"RMP media could not {step}: SQL connection or transaction is unavailable.");
        }
    }

    private static TenantInsertTable MediaRows(
        string table,
        string[] columns,
        string[] key,
        string mediaId = "MediaId",
        bool preserveIdentity = false,
        bool protectScope = false,
        string? otherMediaId = null)
    {
        string filter = RmpMediaTransfer.ForNonLiveMedia(mediaId);
        if (otherMediaId is not null)
        {
            filter += $" AND {RmpMediaTransfer.ForNonLiveMedia(otherMediaId)}";
        }

        return new TenantInsertTable(
            new StageTable(table, $"#{table}", columns, IncludeSourceId: key.Contains("Id"), SourcePredicate: filter),
            key, protectScope ? "#MediaScope" : null, preserveIdentity);
    }

    private static async Task StageMediaOnlyAsync(
        StageTable table,
        SqlTransaction read,
        SqlTransaction write,
        RmpConfigurationDatabase source,
        CancellationToken cancellationToken)
    {
        HashSet<string> columns = await source.GetColumnsAsync(table.Name, cancellationToken);
        var overrides = new Dictionary<string, string>(StringComparer.Ordinal);
        string predicate = table.SourcePredicate!;
        foreach (string column in new[] { "LiveStreamId", "LiveStreamTemplateId" })
        {
            if (columns.Contains(column))
            {
                predicate += $" AND [source].[{column}] IS NULL";
            }
            else
            {
                overrides.Add(column, "CAST(NULL AS bigint)");
            }
        }

        await RmpTenantStaging.StageAsync(table with { SourcePredicate = predicate }, read, write, cancellationToken, overrides);
    }

    private static async Task<bool> HasTableAsync(
        RmpConfigurationDatabase database, string name, CancellationToken cancellationToken)
    {
        List<Dictionary<string, object>> rows = await database.ReadAsync(
            "SELECT OBJECT_ID(@name, N'U') AS [Id];", cancellationToken, ("name", $"dbo.{name}"));
        return rows[0]["Id"] is not DBNull;
    }

    private static Task RemapAsync(
        RmpConfigurationDatabase target,
        string table,
        string column,
        string map,
        CancellationToken cancellationToken)
    {
        return target.ExecuteAsync($"""
            IF EXISTS (SELECT [{column}] FROM [{table}] EXCEPT SELECT [SourceId] FROM [{map}])
                THROW 51402, 'A media dependency has no mapping in the target Tenant.', 1;
            UPDATE [row] SET [{column}] = [map].[TargetId]
            FROM [{table}] AS [row] INNER JOIN [{map}] AS [map] ON [map].[SourceId] = [row].[{column}];
            """, cancellationToken);
    }

    private static async Task StageAliasesAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        SqlTransaction transaction,
        MigrationConfiguration configuration,
        bool hasSourceAliases,
        CancellationToken cancellationToken)
    {
        var sourceIds = RmpPublicIds.Media(configuration.Source.CustomerId);
        var targetIds = RmpPublicIds.Media(configuration.Target.CustomerId);
        List<Dictionary<string, object>> scope = await target.ReadAsync("SELECT [SourceId] FROM [#MediaScope];", cancellationToken);
        HashSet<long> media = scope.Select(row => (long)row["SourceId"]).ToHashSet();
        List<Dictionary<string, object>> aliases = hasSourceAliases
            ? await source.ReadAsync("SELECT [Alias], [EncryptedMediaId] FROM [dbo].[MediaAlias];", cancellationToken)
            : [];
        var mappings = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Dictionary<string, object> alias in aliases)
        {
            if (sourceIds.DecodeLong((string)alias["EncryptedMediaId"]) is not [long id] || id <= 0)
            {
                throw new PlanException("A source media alias cannot be decoded using the selected customer's media ID settings.");
            }

            if (media.Contains(id))
            {
                mappings.Add((string)alias["Alias"], targetIds.EncodeLong(id));
            }
        }

        if (configuration.Source.CustomerId != configuration.Target.CustomerId)
        {
            List<Dictionary<string, object>> targetRows = await target.ReadAsync("SELECT [Id] FROM [dbo].[MediaItem];", cancellationToken);
            HashSet<long> targetMedia = targetRows.Select(row => (long)row["Id"]).ToHashSet();
            foreach (long id in media)
            {
                string oldId = sourceIds.EncodeLong(id);
                string newId = targetIds.EncodeLong(id);
                // RMP resolves a current public ID before it tries the alias table.
                if (targetIds.DecodeLong(oldId) is [long directMatch] && directMatch != id && targetMedia.Contains(directMatch))
                {
                    throw new PlanException("A source public media ID already points to different media in the target.");
                }

                if (!mappings.TryAdd(oldId, newId) && mappings[oldId] != newId)
                {
                    throw new PlanException("A source public media ID conflicts with an existing source alias.");
                }
            }
        }

        using var translated = new DataTable();
        translated.Columns.Add("Alias", typeof(string));
        translated.Columns.Add("EncryptedMediaId", typeof(string));
        foreach ((string alias, string encryptedMediaId) in mappings)
        {
            translated.Rows.Add(alias, encryptedMediaId);
        }

        await target.ExecuteAsync("SELECT TOP (0) [Alias], [EncryptedMediaId] INTO [#MediaAlias] FROM [dbo].[MediaAlias];", cancellationToken);
        await RmpTenantStaging.StageRowsAsync(transaction, "#MediaAlias", translated, cancellationToken);

        // RMP compares alias strings exactly even when the database key is case-insensitive.
        await target.ExecuteAsync("""
            IF EXISTS (
                SELECT 1 FROM [#MediaAlias] AS [staged]
                INNER JOIN [dbo].[MediaAlias] AS [existing] ON [existing].[Alias] = [staged].[Alias]
                WHERE CONVERT(varbinary(max), [existing].[Alias]) <> CONVERT(varbinary(max), [staged].[Alias])
            )
                THROW 51405, 'A target media alias conflicts with the exact spelling of a source alias.', 1;
            """, cancellationToken);
    }
}
