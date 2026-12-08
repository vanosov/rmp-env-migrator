SET NOCOUNT ON;

-- Seed folder identities can be reassigned only before the target receives content.
IF EXISTS (SELECT 1 FROM [dbo].[MediaItem] WITH (UPDLOCK))
OR EXISTS (SELECT 1 FROM [dbo].[FavoritesMedia] WITH (UPDLOCK))
    THROW 51111, 'Target RMP must have no media or favorites media before importing users with source FolderIds.', 1;

-- Seed identities retain their credentials, profile and grants in the target deployment.
SELECT [UserName] INTO [#ProtectedUsers] FROM [#Users]
WHERE [UserName] COLLATE Latin1_General_100_CI_AS IN (N'administrator', N'formeruser');

IF EXISTS (
    SELECT 1 FROM [#ProtectedUsers] AS [source]
    WHERE NOT EXISTS (SELECT 1 FROM [dbo].[User] AS [target] WHERE [target].[UserName] = [source].[UserName])
)
    THROW 51101, 'The target is missing a seeded user.', 1;

IF EXISTS (
    SELECT 1 FROM [#Users] AS [source]
    INNER JOIN [dbo].[User] AS [target] WITH (UPDLOCK) ON [target].[UserName] = [source].[UserName]
    WHERE NOT EXISTS (SELECT 1 FROM [#ProtectedUsers] AS [protected] WHERE [protected].[UserName] = [source].[UserName])
        AND ([target].[Email] <> [source].[Email] OR [target].[IdentityType] <> [source].[IdentityType]
            OR [target].[Status] <> [source].[Status] OR [target].[ActivationStatus] <> [source].[ActivationStatus]
            OR CONVERT(varbinary(100), [target].[UserName]) <> CONVERT(varbinary(100), [source].[UserName]))
)
OR EXISTS (
    SELECT 1 FROM [#Users] AS [source]
    INNER JOIN [dbo].[User] AS [target] WITH (UPDLOCK) ON [target].[Email] = [source].[Email]
    WHERE NOT EXISTS (SELECT 1 FROM [#ProtectedUsers] AS [protected] WHERE [protected].[UserName] = [source].[UserName])
        AND [target].[UserName] <> [source].[UserName]
)
    THROW 51102, 'An existing target user conflicts with a source username, email, identity type or status.', 1;

IF EXISTS (
    SELECT 1 FROM [#Users] AS [source]
    WHERE NOT EXISTS (SELECT 1 FROM [#ProtectedUsers] AS [protected] WHERE [protected].[UserName] = [source].[UserName])
        AND (
            ([source].[DefaultSite] IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM [#SiteMap] AS [map] INNER JOIN [dbo].[Site] AS [site] ON [site].[Id] = [map].[TargetId]
                WHERE [map].[SourceId] = [source].[DefaultSite]))
            OR ([source].[LanguageId] IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM [#LanguageMap] WHERE [SourceId] = [source].[LanguageId]))
        )
)
    THROW 51103, 'A source user refers to a language or default site without a target mapping.', 1;

INSERT INTO [dbo].[User] (
    [UserName], [Password], [PasswordV2], [Email], [FirstName], [LastName], [DisplayName], [PictureName],
    [RegisterDate], [LastLogin], [LanguageId], [DefaultSite], [Status], [ActivationStatus],
    [ZoomImportEnableDate], [IdentityType]
)
SELECT
    [source].[UserName], [source].[Password], [source].[PasswordV2], [source].[Email],
    [source].[FirstName], [source].[LastName], [source].[DisplayName], [source].[PictureName],
    [source].[RegisterDate], [source].[LastLogin], [language].[TargetId], [site].[TargetId],
    [source].[Status], [source].[ActivationStatus], [source].[ZoomImportEnableDate], [source].[IdentityType]
FROM [#Users] AS [source]
LEFT JOIN [#LanguageMap] AS [language] ON [language].[SourceId] = [source].[LanguageId]
LEFT JOIN [#SiteMap] AS [site] ON [site].[SourceId] = [source].[DefaultSite]
WHERE NOT EXISTS (SELECT 1 FROM [dbo].[User] AS [target] WITH (UPDLOCK) WHERE [target].[UserName] = [source].[UserName]);

DECLARE @users bigint = ROWCOUNT_BIG();

SELECT [source].[UserName] AS [SourceName], [target].[UserName] AS [TargetName],
       CAST(CASE WHEN [protected].[UserName] IS NULL THEN 0 ELSE 1 END AS bit) AS [Protected]
INTO [#UserMap]
FROM [#Users] AS [source]
INNER JOIN [dbo].[User] AS [target] ON [target].[UserName] = [source].[UserName]
LEFT JOIN [#ProtectedUsers] AS [protected] ON [protected].[UserName] = [source].[UserName];
CREATE UNIQUE INDEX [MigrationUser] ON [#UserMap] ([SourceName]);

IF EXISTS (
    SELECT [UserName] FROM [#UserRoles]
    UNION ALL SELECT [UserName] FROM [#MailOptions]
    UNION ALL SELECT [UserName] FROM [#Folders]
    UNION ALL SELECT [CreatedBy] FROM [#Domains] WHERE [CreatedBy] IS NOT NULL
    EXCEPT SELECT [SourceName] FROM [#UserMap]
)
    THROW 51110, 'Source roles, mail options, favorites or whitelist refer to an unmapped user.', 1;

IF EXISTS (
    SELECT 1 FROM [#UserRoles] AS [source]
    INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName] AND [owner].[Protected] = 0
    WHERE NOT EXISTS (
            SELECT 1 FROM [#SiteMap] AS [map] INNER JOIN [dbo].[Site] AS [site] ON [site].[Id] = [map].[TargetId]
            WHERE [map].[SourceId] = [source].[SiteId])
        OR NOT EXISTS (SELECT 1 FROM [#RoleMap] WHERE [SourceId] = [source].[RoleId])
)
    THROW 51104, 'A source role assignment has no matching target site or role.', 1;

SELECT [owner].[TargetName] AS [UserName], [site].[TargetId] AS [SiteId], [role].[TargetId] AS [RoleId]
INTO [#MappedRoles]
FROM [#UserRoles] AS [source]
INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName] AND [owner].[Protected] = 0
INNER JOIN [#SiteMap] AS [site] ON [site].[SourceId] = [source].[SiteId]
INNER JOIN [#RoleMap] AS [role] ON [role].[SourceId] = [source].[RoleId];

IF EXISTS (
    SELECT 1 FROM [dbo].[User2Role] AS [target]
    INNER JOIN [#UserMap] AS [owner] ON [owner].[TargetName] = [target].[UserName] AND [owner].[Protected] = 0
    WHERE NOT EXISTS (
        SELECT 1 FROM [#MappedRoles] AS [source]
        WHERE [source].[UserName] = [target].[UserName] AND [source].[SiteId] = [target].[SiteId]
            AND [source].[RoleId] = [target].[RoleId])
)
    THROW 51105, 'A matched target user already has a role assignment outside the source access set.', 1;

INSERT INTO [dbo].[User2Role] ([UserName], [SiteId], [RoleId])
SELECT [source].[UserName], [source].[SiteId], [source].[RoleId]
FROM [#MappedRoles] AS [source]
WHERE NOT EXISTS (
    SELECT 1 FROM [dbo].[User2Role] AS [target] WITH (UPDLOCK)
    WHERE [target].[UserName] = [source].[UserName] AND [target].[SiteId] = [source].[SiteId]
        AND [target].[RoleId] = [source].[RoleId]);

DECLARE @roles bigint = ROWCOUNT_BIG();

UPDATE [target]
SET [GroupRequest] = [source].[GroupRequest], [SharedContent] = [source].[SharedContent]
FROM [dbo].[UserMailOptions] AS [target]
INNER JOIN [#UserMap] AS [owner] ON [owner].[TargetName] = [target].[UserName] AND [owner].[Protected] = 0
INNER JOIN [#MailOptions] AS [source] ON [source].[UserName] = [owner].[SourceName]
WHERE [target].[GroupRequest] <> [source].[GroupRequest] OR [target].[SharedContent] <> [source].[SharedContent];

DECLARE @mailUpdated bigint = ROWCOUNT_BIG();

INSERT INTO [dbo].[UserMailOptions] ([UserName], [GroupRequest], [SharedContent])
SELECT [owner].[TargetName], [source].[GroupRequest], [source].[SharedContent]
FROM [#MailOptions] AS [source]
INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName] AND [owner].[Protected] = 0
WHERE NOT EXISTS (
    SELECT 1 FROM [dbo].[UserMailOptions] AS [target] WITH (UPDLOCK) WHERE [target].[UserName] = [owner].[TargetName]);

DECLARE @mailInserted bigint = ROWCOUNT_BIG();

IF EXISTS (
    SELECT 1 FROM [#Folders]
    GROUP BY [UserName], [IsDefault], CASE WHEN [IsDefault] = 1 THEN N'' ELSE [Name] END
    HAVING COUNT_BIG(*) > 1
)
OR EXISTS (
    SELECT 1 FROM [#Folders] AS [source]
    INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName]
    INNER JOIN [dbo].[FavoritesFolder] AS [target] WITH (UPDLOCK) ON [target].[UserName] = [owner].[TargetName]
        AND [target].[IsDefault] = [source].[IsDefault]
        AND ([source].[IsDefault] = 1 OR [target].[Name] = [source].[Name])
    GROUP BY [source].[SourceId] HAVING COUNT_BIG(*) > 1
)
    THROW 51106, 'A favorites folder has an ambiguous owner/default or owner/name key.', 1;

-- Find existing logical folders before changing any identity values.
SELECT [source].[SourceId], [target].[Id] AS [TargetId]
INTO [#ExistingFolders]
FROM [#Folders] AS [source]
INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName]
INNER JOIN [dbo].[FavoritesFolder] AS [target] WITH (UPDLOCK) ON [target].[UserName] = [owner].[TargetName]
    AND [target].[IsDefault] = [source].[IsDefault]
    AND ([source].[IsDefault] = 1 OR [target].[Name] = [source].[Name]);

-- Only seeded default folders can move. They have no media references and retain their owner and display fields.
SELECT [target].[Id], [target].[UserName], [target].[Name], [target].[CreatedDate], [match].[SourceId]
INTO [#SeedFoldersToMove]
FROM [dbo].[FavoritesFolder] AS [target] WITH (UPDLOCK)
LEFT JOIN [#ExistingFolders] AS [match] ON [match].[TargetId] = [target].[Id]
WHERE [target].[IsDefault] = 1
    AND [target].[UserName] COLLATE Latin1_General_100_CI_AS IN (N'administrator', N'formeruser')
    AND ([match].[SourceId] <> [target].[Id]
        OR ([match].[SourceId] IS NULL AND EXISTS (
            SELECT 1 FROM [#Folders] AS [source] WHERE [source].[SourceId] = [target].[Id])));

IF EXISTS (
    SELECT 1 FROM [#ExistingFolders] AS [match]
    WHERE [match].[SourceId] <> [match].[TargetId]
        AND NOT EXISTS (SELECT 1 FROM [#SeedFoldersToMove] AS [seed] WHERE [seed].[Id] = [match].[TargetId])
)
OR EXISTS (
    SELECT 1 FROM [#Folders] AS [source]
    INNER JOIN [dbo].[FavoritesFolder] AS [target] WITH (UPDLOCK) ON [target].[Id] = [source].[SourceId]
    WHERE NOT EXISTS (
        SELECT 1 FROM [#ExistingFolders] AS [match]
        WHERE [match].[SourceId] = [source].[SourceId] AND [match].[TargetId] = [target].[Id])
      AND NOT EXISTS (SELECT 1 FROM [#SeedFoldersToMove] AS [seed] WHERE [seed].[Id] = [target].[Id])
)
    THROW 51107, 'A non-seed favorites folder conflicts with a source FolderId.', 1;

DELETE [target]
FROM [dbo].[FavoritesFolder] AS [target]
INNER JOIN [#SeedFoldersToMove] AS [seed] ON [seed].[Id] = [target].[Id];

DECLARE @folders bigint = 0;
IF EXISTS (
    SELECT 1 FROM [#Folders] AS [source]
    WHERE NOT EXISTS (SELECT 1 FROM [dbo].[FavoritesFolder] AS [target] WHERE [target].[Id] = [source].[SourceId])
)
BEGIN
    SET IDENTITY_INSERT [dbo].[FavoritesFolder] ON;
    BEGIN TRY
        INSERT INTO [dbo].[FavoritesFolder] ([Id], [UserName], [Name], [CreatedDate], [IsDefault])
        SELECT [source].[SourceId], [owner].[TargetName], COALESCE([seed].[Name], [source].[Name]),
               COALESCE([seed].[CreatedDate], [source].[CreatedDate]), [source].[IsDefault]
        FROM [#Folders] AS [source]
        INNER JOIN [#UserMap] AS [owner] ON [owner].[SourceName] = [source].[UserName]
        LEFT JOIN [#SeedFoldersToMove] AS [seed] ON [seed].[SourceId] = [source].[SourceId]
        WHERE NOT EXISTS (SELECT 1 FROM [dbo].[FavoritesFolder] AS [target] WHERE [target].[Id] = [source].[SourceId]);
        SET @folders = ROWCOUNT_BIG();
    END TRY
    BEGIN CATCH
        SET IDENTITY_INSERT [dbo].[FavoritesFolder] OFF;
        THROW;
    END CATCH;
    SET IDENTITY_INSERT [dbo].[FavoritesFolder] OFF;
END;

-- A target-only seed folder whose old ID was needed by the source receives an ID above the inserted range.
INSERT INTO [dbo].[FavoritesFolder] ([UserName], [Name], [CreatedDate], [IsDefault])
SELECT [UserName], [Name], [CreatedDate], CAST(1 AS bit)
FROM [#SeedFoldersToMove]
WHERE [SourceId] IS NULL;

-- A pre-existing target-only domain would broaden the source allowlist.
IF EXISTS (
    SELECT 1 FROM [dbo].[WhitelistDomains] AS [target]
    WHERE NOT EXISTS (SELECT 1 FROM [#Domains] AS [source] WHERE LOWER([source].[Domain]) = LOWER([target].[Domain]))
)
    THROW 51108, 'The target whitelist contains a domain absent from the source. Resolve it before applying.', 1;

IF EXISTS (SELECT 1 FROM [#Domains] GROUP BY LOWER([Domain]) HAVING COUNT_BIG(*) > 1)
OR EXISTS (SELECT 1 FROM [dbo].[WhitelistDomains] GROUP BY LOWER([Domain]) HAVING COUNT_BIG(*) > 1)
    THROW 51109, 'A whitelist domain is duplicated in the source or target.', 1;

UPDATE [target]
SET [CreatedBy] = [author].[TargetName], [CreatedOn] = [source].[CreatedOn]
FROM [dbo].[WhitelistDomains] AS [target]
INNER JOIN [#Domains] AS [source] ON LOWER([target].[Domain]) = LOWER([source].[Domain])
LEFT JOIN [#UserMap] AS [author] ON [author].[SourceName] = [source].[CreatedBy]
WHERE EXISTS (SELECT [author].[TargetName], [source].[CreatedOn] EXCEPT SELECT [target].[CreatedBy], [target].[CreatedOn]);

INSERT INTO [dbo].[WhitelistDomains] ([Domain], [CreatedBy], [CreatedOn])
SELECT [source].[Domain], [author].[TargetName], [source].[CreatedOn]
FROM [#Domains] AS [source]
LEFT JOIN [#UserMap] AS [author] ON [author].[SourceName] = [source].[CreatedBy]
WHERE NOT EXISTS (
    SELECT 1 FROM [dbo].[WhitelistDomains] AS [target] WITH (UPDLOCK)
    WHERE LOWER([target].[Domain]) = LOWER([source].[Domain]));

SELECT @users AS [Users], @roles AS [Roles], @mailInserted + @mailUpdated AS [MailOptions],
       @folders AS [Folders], ROWCOUNT_BIG() AS [Domains];
