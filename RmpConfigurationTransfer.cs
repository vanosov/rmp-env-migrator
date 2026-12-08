using System.Data;
using System.Globalization;

using Microsoft.Data.SqlClient;

namespace RmpMigrator;

internal sealed class RmpConfigurationTransfer(MigrationPlanner planner, TextWriter output)
{
    private static readonly (string Table, string[] Fields)[] _portalSettings =
    [
        ("Settings",
        [
            "AdminMail", "EmailDoMainManagement", "SupportEmail", "ReleaseNotesUrl", "LandingPageUri", "ContactUs",
            "TermsAndConditions", "PrivacyPolicy", "KnowledgeBase", "EnableLegacyEmbed", "IsSecureEmbedEnabled",
            "SecureEmbedTokenLifetimeCapHours",
        ]),
        ("MainSettings",
        [
            "IsAudios", "IsChannels", "IsGroups", "IsFaq", "IsPhotos", "IsSmComments", "IsSmRating", "IsSmRelated",
            "IsSmStatistics", "IsSubscriptions", "IsUploads", "IsVideos", "IsEmailDomainManagement", "IsSignoutEnabled",
            "IsPrivacyPolicy", "IsTermsAndConditions", "EnableEmbedByDefault", "EnableSecureEmbedByDefault",
            "EnableDownloadByDefault", "IsLoginMessageActive", "IsCategories", "IsMultiSites", "IsClosedCaptions",
            "EnableExtractEmbeddedCc", "EnableCcAutoTranslations", "VideoTranscriptionsByDefault", "IsWebLogin",
            "IsUserRegistration", "IsDocuments", "IsCustomDomainUrl", "IsContactInfo", "IsMediaExternalViewing",
            "IsUnlistedFeature", "IsFeaturedCarousels", "IsFeaturedVideos", "IsAdvancedSearch", "IsSyndication",
            "IsExternalAccess", "IsDrmDownloadEnabled", "IsEmailNotifications", "IsMetadata", "IsUserCreationEnabled",
            "IsDashboardEnabled", "IsTagsEnabled", "IsAbuseReportEnabled", "IsRolesEnabled", "IsContentProvenanceEnabled",
            "IsAiDescriptions", "IsLivePlaylistsEnabled", "IsOpenAiChapters", "IsFeaturedVideosEnabled",
            "IsFeaturedCarouselsEnabled", "IsSettingsPageEnabled", "IsGenerateMeetingMinutes",
            "GenerateMeetingMinutesByDefault", "IsFuzzySearchEnabled", "IsRssFeedEnabled",
        ]),
        ("AudioSettings", ["Bitrate", "Formats", "MaxSize"]),
        ("VideoSettings", ["Formats", "MaxeSize"]),
        ("PhotoSettings", ["Formats", "MaxSize"]),
        ("DocumentSettings", ["Formats", "MaxSize"]),
    ];

    // Tenant settings can contain integration secrets, absolute storage URLs and serialized IDs.
    private static readonly Dictionary<string, HashSet<string>> _tenantSettingKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        ["CCAutoTranslation"] = new(StringComparer.OrdinalIgnoreCase) { "IsEnabled", "Languages" },
        ["ExpirationPolicy"] = new(StringComparer.OrdinalIgnoreCase)
        {
            "IsExpirationPolicy", "SetExpirationDate", "IsAutoDelete", "IsAutoPurge", "IsDeleteFailedUploads",
        },
        ["RssFeed"] = new(StringComparer.OrdinalIgnoreCase) { "CacheTime", "ItemsToReturn" },
        ["Captcha"] = new(StringComparer.OrdinalIgnoreCase) { "BlockTimeMinutes" },
        ["OpenAiChapters"] = new(StringComparer.OrdinalIgnoreCase) { "SummarizeChat", "ConsolidateChat" },
        ["OpenAiDescription"] = new(StringComparer.OrdinalIgnoreCase) { "SummarizeChat", "ConsolidateChat" },

    };

    public async Task ApplyAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        string step = "resolve deployment databases";
        bool tenantCommitted = false;
        try
        {
            MigrationPlanner.RmsAccount sourceRms =
                await planner.ResolveRmsAccountAsync("Source", configuration.Source, cancellationToken);
            MigrationPlanner.RmsAccount targetRms =
                await planner.ResolveRmsAccountAsync("Target", configuration.Target, cancellationToken);

            await using var sourceGlobal = new SqlConnection(configuration.Source.Global.ConnectionString);
            await using var targetGlobal = new SqlConnection(configuration.Target.Global.ConnectionString);
            await sourceGlobal.OpenAsync(cancellationToken);
            await targetGlobal.OpenAsync(cancellationToken);
            await RequireDifferentDatabasesAsync(sourceGlobal, targetGlobal, "RMP Global", cancellationToken);

            SqlConnectionStringBuilder sourceTenantSettings = await MigrationPlanner.FindTenantAsync(
                sourceGlobal, configuration.Source.CustomerId, "Source RMP Global", cancellationToken);
            SqlConnectionStringBuilder targetTenantSettings = await MigrationPlanner.FindTenantAsync(
                targetGlobal, configuration.Target.CustomerId, "Target RMP Global", cancellationToken);
            await using var sourceTenant = new SqlConnection(sourceTenantSettings.ConnectionString);
            await using var targetTenant = new SqlConnection(targetTenantSettings.ConnectionString);
            await sourceTenant.OpenAsync(cancellationToken);
            await targetTenant.OpenAsync(cancellationToken);
            await RequireDifferentDatabasesAsync(sourceTenant, targetTenant, "RMP Tenant", cancellationToken);

            // Stable reads and key-range locks ensure mappings and merges cannot change under the operation.
            await using var sourceGlobalTransaction = (SqlTransaction)await sourceGlobal.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);
            await using var sourceTenantTransaction = (SqlTransaction)await sourceTenant.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);
            await using var targetGlobalTransaction = (SqlTransaction)await targetGlobal.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);
            await using var targetTenantTransaction = (SqlTransaction)await targetTenant.BeginTransactionAsync(
                IsolationLevel.Serializable, cancellationToken);

            var readGlobal = new RmpConfigurationDatabase(sourceGlobalTransaction);
            var readTenant = new RmpConfigurationDatabase(sourceTenantTransaction);
            var writeGlobal = new RmpConfigurationDatabase(targetGlobalTransaction);
            var writeTenant = new RmpConfigurationDatabase(targetTenantTransaction);

            step = "map seeded applications";
            Dictionary<int, int> applications = await MapApplicationsAsync(
                readGlobal, writeGlobal, configuration.Source.CustomerId, configuration.Target.CustomerId, cancellationToken);

            step = "copy portal settings";
            await CopyPortalSettingsAsync(readGlobal, writeGlobal, applications, cancellationToken);

            step = "copy attachment settings";
            int attachments = await CopyAttachmentSettingsAsync(readGlobal, writeGlobal,
                configuration.Source.CustomerId, configuration.Target.CustomerId, cancellationToken);

            step = "copy languages and roles";
            Dictionary<int, int> languages = await MergeRowsAsync(readTenant, writeTenant, "Language",
                "SELECT [Id], [Abbreviation], [LocalName], [IsLocalized], [Indexable], [PluralRule] FROM [dbo].[Language];",
                ["Abbreviation"], cancellationToken);
            Dictionary<int, int> roles = await CopyRolesAsync(readTenant, writeTenant, cancellationToken);

            step = "copy sites, tenant settings and RMS links";
            int sites = await CopySitesAsync(readTenant, writeTenant, applications, roles, cancellationToken);
            int settings = await CopyTenantSettingsAsync(readTenant, writeTenant, applications, cancellationToken);
            int links = await CopySiteRmsLinksAsync(
                readTenant, writeTenant, sourceRms, targetRms, applications, cancellationToken);

            step = "copy metadata";
            await CopyMetadataAsync(readTenant, writeTenant, cancellationToken);

            await sourceGlobalTransaction.CommitAsync(cancellationToken);
            await sourceTenantTransaction.CommitAsync(cancellationToken);

            // Azure SQL uses separate transactions. Publish Global feature settings after their Tenant rows.
            step = "commit target Tenant";
            await targetTenantTransaction.CommitAsync(cancellationToken);
            tenantCommitted = true;
            step = "commit target Global";
            await targetGlobalTransaction.CommitAsync(cancellationToken);

            await output.WriteLineAsync(
                $"RMP configuration applied: {applications.Count} applications, {attachments} attachment settings, "
                + $"{languages.Count} languages, {roles.Count} roles, {sites} sites, {settings} tenant settings, {links} RMS links and metadata.");
        }
        catch (SqlException exception)
        {
            string recovery = tenantCommitted ? " Target Tenant committed. Rerun the command to complete Global." : string.Empty;
            throw new PlanException($"RMP configuration could not {step} (SQL error {exception.Number}, state {exception.State}).{recovery}");
        }
        catch (InvalidOperationException)
        {
            string recovery = tenantCommitted ? " Target Tenant committed. Rerun the command to complete Global." : string.Empty;
            throw new PlanException($"RMP configuration could not {step}: SQL connection or transaction is unavailable.{recovery}");
        }
        catch (OperationCanceledException) when (tenantCommitted)
        {
            throw new PlanException("RMP configuration interrupted after the target Tenant commit. Rerun to complete Global.");
        }
    }

    internal static async Task RequireDifferentDatabasesAsync(
        SqlConnection source, SqlConnection target, string label, CancellationToken cancellationToken)
    {
        const string sql = "SELECT CONCAT(CONVERT(nvarchar(256), SERVERPROPERTY('ServerName')), N'/', DB_NAME());";
        await using var sourceCommand = new SqlCommand(sql, source);
        await using var targetCommand = new SqlCommand(sql, target);
        var sourceDatabase = (string?)await sourceCommand.ExecuteScalarAsync(cancellationToken);
        var targetDatabase = (string?)await targetCommand.ExecuteScalarAsync(cancellationToken);
        if (StringComparer.OrdinalIgnoreCase.Equals(sourceDatabase, targetDatabase))
        {
            throw new PlanException($"Source and target {label} must use different databases.");
        }
    }

    internal static async Task<Dictionary<int, int>> MapApplicationsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        int sourceCustomer,
        int targetCustomer,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT [Id], [Type], [Title] FROM [dbo].[Application] WHERE [CustomerId] = @customerId ORDER BY [Id];
            """;
        static PortalApplication ToApplication(Dictionary<string, object> row) =>
            new((int)row["Id"], (byte)row["Type"], row["Title"] as string);

        PortalApplication[] sources = (await source.ReadAsync(sql, cancellationToken, ("customerId", sourceCustomer)))
            .Select(ToApplication).ToArray();
        PortalApplication[] targets = (await target.ReadAsync(sql, cancellationToken, ("customerId", targetCustomer)))
            .Select(ToApplication).ToArray();
        if (sources.Length == 0)
        {
            throw new PlanException("Source RMP customer has no applications to map.");
        }

        var ids = new Dictionary<int, int>();
        foreach (PortalApplication application in sources)
        {
            PortalApplication match = PortalApplication.Match(application, sources, targets)
                ?? throw new PlanException($"Cannot match source RMP application {application.Id} to one seeded target application.");
            ids.Add(application.Id, match.Id);
        }

        return ids;
    }

    private static async Task CopyPortalSettingsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        Dictionary<int, int> applications,
        CancellationToken cancellationToken)
    {
        foreach ((string table, string[] fields) in _portalSettings)
        {
            HashSet<string> sourceColumns = await source.GetColumnsAsync(table, cancellationToken);
            string[] existingFields = fields.Where(sourceColumns.Contains).ToArray();
            if (existingFields.Length == 0)
            {
                continue;
            }

            string projection = string.Join(", ", existingFields.Select(field => $"[{field}]"));
            foreach ((int sourceId, int targetId) in applications)
            {
                List<Dictionary<string, object>> rows = await source.ReadAsync(
                    $"SELECT {projection} FROM [dbo].[{table}] WHERE [Id] = @id;", cancellationToken, ("id", sourceId));
                if (rows.Count != 1)
                {
                    throw new PlanException($"Source Global {table} is missing settings for application {sourceId}.");
                }

                await target.UpdateSeededAsync(table, targetId, rows[0], cancellationToken);
            }
        }
    }

    private static async Task<int> CopyAttachmentSettingsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        int sourceCustomer,
        int targetCustomer,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT [Kind], [AcceptTypes], [IsPlural], [MaxSize], [IsLive]
            FROM [dbo].[AttachmentSettings] WHERE [CustomerId] = @customerId;
            """;
        List<Dictionary<string, object>> rows =
            await source.ReadAsync(sql, cancellationToken, ("customerId", sourceCustomer));
        var matched = new HashSet<long>();
        foreach (Dictionary<string, object> row in rows)
        {
            row["CustomerId"] = targetCustomer;
            await MergeUniqueAsync(target, "AttachmentSettings", row, ["CustomerId", "Kind", "IsLive"], matched, cancellationToken);
        }

        return rows.Count;
    }

    private static async Task<Dictionary<int, int>> CopyRolesAsync(
        RmpConfigurationDatabase source, RmpConfigurationDatabase target, CancellationToken cancellationToken)
    {
        List<Dictionary<string, object>> defaults = await source.ReadAsync(
            "SELECT TOP (2) [Id] FROM [dbo].[UserRole] WHERE [IsDefault] = 1;", cancellationToken);
        if (defaults.Count != 1)
        {
            throw new PlanException("Source RMP Tenant must have exactly one default user role.");
        }

        Dictionary<int, int> roles = await MergeRowsAsync(source, target, "UserRole",
            "SELECT [Id], [Name], [Description], [Permissions], [IsDefault], [IsPredefined] FROM [dbo].[UserRole];",
            ["Name"], cancellationToken, StringComparison.Ordinal);
        int defaultId = MapId(roles, (int)defaults[0]["Id"], "default role");

        // RMP selects the first default role. A target-only seed role must not compete with the imported default.
        await target.ExecuteAsync("UPDATE [dbo].[UserRole] SET [IsDefault] = 0 WHERE [IsDefault] = 1 AND [Id] <> @id;",
            cancellationToken, ("id", defaultId));
        return roles;
    }

    private static async Task<int> CopySitesAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        Dictionary<int, int> applications,
        Dictionary<int, int> roles,
        CancellationToken cancellationToken)
    {
        List<Dictionary<string, object>> rows = await source.ReadAsync(
            "SELECT [Id], [Title], [DefaultMemberRoleId] FROM [dbo].[Site];", cancellationToken);
        foreach (Dictionary<string, object> row in rows)
        {
            int id = (int)row["Id"];
            int site = MapId(applications, id, "site's application");
            row.Remove("Id");
            row["DefaultMemberRoleId"] = MapId(roles, (int)row["DefaultMemberRoleId"], "site's default role");
            await target.UpdateSeededAsync("Site", site, row, cancellationToken);
        }

        return rows.Count;
    }

    private static async Task<int> CopyTenantSettingsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        Dictionary<int, int> applications,
        CancellationToken cancellationToken)
    {
        List<Dictionary<string, object>> rows =
            await source.ReadAsync("SELECT [Group], [Key], [Value] FROM [dbo].[Settings];", cancellationToken);
        var matched = new HashSet<long>();
        foreach (Dictionary<string, object> row in rows)
        {
            var key = (string)row["Key"];
            bool watchFolderSites = key.Equals("SitesForPublish", StringComparison.OrdinalIgnoreCase);
            bool tenantWideKey = watchFolderSites || key.Equals("LogoImage", StringComparison.OrdinalIgnoreCase)
                || key.Equals("BannerImage", StringComparison.OrdinalIgnoreCase);
            if (!tenantWideKey &&
                (row["Group"] is not string group || !_tenantSettingKeys.TryGetValue(group, out HashSet<string>? keys)
                 || !keys.Contains(key)))
            {
                continue;
            }

            if (watchFolderSites && row["Value"] is string sites && !string.IsNullOrWhiteSpace(sites))
            {
                row["Value"] = string.Join(",", sites.Split(',', StringSplitOptions.RemoveEmptyEntries)
                    .Select(site => int.TryParse(site, CultureInfo.InvariantCulture, out int id)
                        ? MapId(applications, id, "WatchFolder publication site").ToString(CultureInfo.InvariantCulture)
                        : throw new PlanException("Source WatchFolder.SitesForPublish contains an invalid application ID.")));
            }

            // These RMP readers resolve tenant-wide keys without considering the group column.
            string[] mergeKey = tenantWideKey ? ["Key"] : ["Group", "Key"];
            await MergeUniqueAsync(target, "Settings", row, mergeKey, matched, cancellationToken, keyComparison: StringComparison.OrdinalIgnoreCase);
        }

        return matched.Count;
    }

    private static async Task<int> CopySiteRmsLinksAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        MigrationPlanner.RmsAccount sourceRms,
        MigrationPlanner.RmsAccount targetRms,
        Dictionary<int, int> applications,
        CancellationToken cancellationToken)
    {
        const string query = "SELECT [SiteId] FROM [dbo].[Site2AmsAccount] WHERE [AmsAccountId] = @id;";
        const string insert = """
            IF NOT EXISTS (
                SELECT 1 FROM [dbo].[Site2AmsAccount] WITH (UPDLOCK)
                WHERE [SiteId] = @site AND [AmsAccountId] = @account)
                INSERT INTO [dbo].[Site2AmsAccount] ([SiteId], [AmsAccountId]) VALUES (@site, @account);
            """;

        long sourceId = await FindTenantRmsIdAsync(source, sourceRms, "Source", cancellationToken);
        long targetId = await FindTenantRmsIdAsync(target, targetRms, "Target", cancellationToken);
        List<Dictionary<string, object>> rows = await source.ReadAsync(query, cancellationToken, ("id", sourceId));
        foreach (Dictionary<string, object> row in rows)
        {
            int site = MapId(applications, (int)row["SiteId"], "RMS link's site");
            await target.ExecuteAsync(insert, cancellationToken, ("site", site), ("account", targetId));
        }

        return rows.Count;
    }

    private static async Task<long> FindTenantRmsIdAsync(
        RmpConfigurationDatabase database,
        MigrationPlanner.RmsAccount account,
        string label,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT TOP (2) [Id] FROM [dbo].[AmsAccount]
            WHERE [MediaServiceName] COLLATE Latin1_General_100_CI_AS = @name
                AND [ResourceGroupName] COLLATE Latin1_General_100_CI_AS = @resourceGroup
                AND [SubscriptionId] COLLATE Latin1_General_100_CI_AS = @subscription;
            """;
        List<Dictionary<string, object>> rows = await database.ReadAsync(sql, cancellationToken,
            ("name", account.Name), ("resourceGroup", account.ResourceGroup), ("subscription", account.SubscriptionId));
        if (rows.Count != 1)
        {
            throw new PlanException($"{label} RMP Tenant must have exactly one record for selected RMS account {account.Id}.");
        }

        return (long)rows[0]["Id"];
    }

    private static async Task CopyMetadataAsync(
        RmpConfigurationDatabase source, RmpConfigurationDatabase target, CancellationToken cancellationToken)
    {
        Dictionary<int, int> fields = await MergeRowsAsync(source, target, "MetaDataField",
            "SELECT [Id], [Name], [Type], [Description], [CreatedDate], [AllowFreeEntryValue] FROM [dbo].[MetaDataField];",
            ["Name"], cancellationToken);
        Dictionary<int, int> templates = await MergeRowsAsync(source, target, "MetaDataTemplate",
            "SELECT [Id], [Name], [Description], [CreatedDate] FROM [dbo].[MetaDataTemplate];", ["Name"], cancellationToken);

        List<Dictionary<string, object>> values = await source.ReadAsync(
            "SELECT [MetaDataFieldId], [Value], [IsDefault] FROM [dbo].[MetaDataPredefinedValue];", cancellationToken);
        var matched = new HashSet<long>();
        foreach (Dictionary<string, object> value in values)
        {
            value["MetaDataFieldId"] = MapId(fields, (int)value["MetaDataFieldId"], "metadata predefined value's field");
            await MergeUniqueAsync(target, "MetaDataPredefinedValue", value, ["MetaDataFieldId", "Value"], matched, cancellationToken);
        }

        const string insert = """
            IF NOT EXISTS (
                SELECT 1 FROM [dbo].[MetaDataTemplateFields] WITH (UPDLOCK)
                WHERE [MetaDataFieldId] = @field AND [TemplateId] = @template)
                INSERT INTO [dbo].[MetaDataTemplateFields] ([MetaDataFieldId], [TemplateId]) VALUES (@field, @template);
            """;
        List<Dictionary<string, object>> links = await source.ReadAsync(
            "SELECT [MetaDataFieldId], [TemplateId] FROM [dbo].[MetaDataTemplateFields];", cancellationToken);
        foreach (Dictionary<string, object> row in links)
        {
            await target.ExecuteAsync(insert, cancellationToken,
                ("field", MapId(fields, (int)row["MetaDataFieldId"], "metadata template's field")),
                ("template", MapId(templates, (int)row["TemplateId"], "metadata field's template")));
        }
    }

    private static async Task<Dictionary<int, int>> MergeRowsAsync(
        RmpConfigurationDatabase source,
        RmpConfigurationDatabase target,
        string table,
        string query,
        string[] key,
        CancellationToken cancellationToken,
        StringComparison? keyComparison = null)
    {
        List<Dictionary<string, object>> rows = await source.ReadAsync(query, cancellationToken);
        var ids = new Dictionary<int, int>();
        var matched = new HashSet<long>();
        foreach (Dictionary<string, object> row in rows)
        {
            int sourceId = (int)row["Id"];
            row.Remove("Id");
            long id = await MergeUniqueAsync(target, table, row, key, matched, cancellationToken, keyComparison);
            ids.Add(sourceId, checked((int)id));
        }

        return ids;
    }

    private static async Task<long> MergeUniqueAsync(
        RmpConfigurationDatabase target,
        string table,
        Dictionary<string, object> row,
        string[] key,
        HashSet<long> matched,
        CancellationToken cancellationToken,
        StringComparison? keyComparison = null)
    {
        long id = await target.MergeAsync(table, row, key, cancellationToken, keyComparison);
        if (!matched.Add(id))
        {
            throw new PlanException($"Source {table} has multiple rows for the same migration key.");
        }

        return id;
    }

    private static int MapId(Dictionary<int, int> mapping, int id, string reference)
    {
        return mapping.TryGetValue(id, out int target)
            ? target
            : throw new PlanException($"No target mapping for {reference} {id}.");
    }
}
