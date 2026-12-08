# RMP Migrator

A standalone .NET tool that migrates one RMP customer and its associated RMS content between Azure Managed Application environments. Follow the [migration runbook](MIGRATION_RUNBOOK.md) for target preparation, storage copy, validation, cutover, and rollback.

## Build and run

Build with `dotnet build -c Release` using the .NET 10 SDK. To publish a self-contained Windows x64 executable, run:

```powershell
dotnet publish -c Release -r win-x64 --self-contained true -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true
```

The package includes a blank `migration.json`. Place the completed configuration next to the executable. Enter the customer IDs and the RMP Global, Broadcast, and RMS SQL connection strings for both environments. The migrator resolves the RMP Tenant database from RMP Global. Keep the filled configuration local.

Verify the target seed jobs and confirm that sign-in, video processing, and playback work in the target before importing. Seed the portal applications and register the necessary RMS and Broadcast accounts. Run **1. Preview and validate migration (plan)** before the migration steps.

| Step | Operation |
| --- | --- |
| 1 | Validate the database connections and display customer-scoped counts, account counts, and AES-128 settings. |
| 2 | Migrate RMS assets, streaming locators, tracks, and live event definitions. |
| 3 | Migrate portal configuration, roles, languages, site mappings, and metadata definitions. |
| 4 | Migrate users, access, favorite folders, and allowlisted domains. |
| 5 | Migrate RMP structure, media, metadata, relationships, aliases, and portal data in order. |
| 6 | Migrate Broadcast data, followed by RMP live-channel participants and playlist links. |

The plan checks AES-128 compatibility across corresponding applications and checks the target RMS content key policy when encryption is enabled. It can be rerun independently. The menu records completed operations in `migration-journal.json` and resumes a partially completed group from its first unfinished operation. Changing `migration.json` starts a new journal. The journal tracks progress only.

## RMS migration

- **Account scope.** The RMS step operates on the selected account. If several source RMS accounts are linked, set `source.rmsAccountId` to the GUID of the account marked as default in RMP. Assets, locators, and tracks are scoped to the selected RMS account and its assets.
- **Identity and storage.** Asset, locator, and track GUIDs and their relationships are preserved. Asset container names are preserved, while `Properties_StorageAccountName` is set to the target account's primary storage. SQL Server generates `IntId` and `RowVersion`. Locators referencing a missing policy are skipped and counted separately for the source and target. Plan the Azure Storage blob copy, filters, and encryption settings separately.
- **Live events.** Stop the selected account's events and wait for outstanding operations. The migrator preserves event GUIDs, names, settings, and publishing keys. It rebuilds ingest and preview URLs for the target and creates events in the stopped state. Live outputs and operation history stay in the source. Archived VOD follows the asset migration.
- **Live ingest settings.** Use `target.rmsLive` for OME, SRT, and legacy RTSP Push settings. Ingest uses the target RMS `live.ingest.host` or the configured `ingestHost` fallback. Legacy preview uses the target default streaming endpoint. Direct SRT reserves a target port. See the runbook for the settings and their sources.
- **Transactions and retries.** Target changes commit together. Identical rows are counted as already present. GUID or unique-name conflicts roll back the transaction, including direct SRT port reservations. Use the maintenance window for the final run. Source reads use `SERIALIZABLE` and can block concurrent changes.

On an idle local SQL Server, a test migration of 50,000 assets, 99,999 locators, and 149,998 tracks took 8.0 seconds. A repeat run took 8.2 seconds without duplicates. Rehearse with representative Azure SQL capacity and data volumes to estimate the maintenance window.

## RMP migration

### Portal configuration

The migrator matches seeded applications by type and uses the title when a type repeats. It updates the six portal settings tables, merges attachment settings by customer, kind, and live flag, and matches languages by code and roles by case-sensitive name. It updates existing sites, maps supported Tenant settings, and merges metadata fields, templates, predefined values, and template links. Target connections, domains, AES-128 settings, and `ApplicationConfigurationSetting` are prepared separately.

The Tenant transaction commits before the Global transaction. If the Global commit fails, rerun step 3 to finish. Duplicate migration keys stop the operation. Unmatched target records are retained.

### Users and access

Run after portal configuration while the target Tenant is free of media and `FavoritesMedia`. New users retain their profile, status, identity type, and password hashes. Site, language, and role references are mapped. The target creates one-time activation and reset tokens. Seeded `administrator` and `formeruser` records retain their target credentials and access.

Favorite folder IDs are preserved. A conflicting seeded default folder can be reassigned within the transaction. A conflict with an ordinary target folder stops the run. `FavoritesMedia` is handled after media and uses the preserved IDs. Target allowlist entries outside the source list stop the migration for review. The user step commits as one Tenant transaction.

### Content and metadata

- **Structure.** Groups, categories, folders, memberships, user links, and pending invitations are copied together. IDs are preserved and site references are mapped. Copying invitation records does not send new invitations.
- **VOD media.** `MediaItem`, `MediaItemOptions`, and `Site2MediaItem` commit together. The migrator preserves media IDs, publication state, aliases, and stored playback URLs. It verifies RMS locator GUIDs that belong to the selected source RMS account. Broadcast-linked media is deferred.
- **Media details and relationships.** Later transactions copy captions, attachments, audio tracks, metadata values, group and category links, favorites, tags, playlists, permissions, featured videos, originals, quality records, external references, related media, statistics, reactions, history, comments, reports, and meeting minutes. A link between two media items requires both items in the VOD migration scope. Copy the corresponding files separately.
- **Legacy aliases.** When customer IDs differ, `dbo.MediaAlias` receives mappings from old public IDs to the target IDs. After commit, invalidate the target Redis key `<instance>:MediaAliases_<targetCustomerId>` and test an old link.
- **Portal data.** The last transaction synchronizes follows, seeded and additional carousels, search fields, and predefined search values. It maps encoded references to target sites, groups, categories, tags, and playlists. Target-only search fields and their values are retained.

Equivalent rows are skipped on retry. Conflicting rows or unexpected target access relationships stop the applicable transaction. Media jobs, Watch Folder jobs, API keys, Secure Embed tables, email layouts and templates, and live media, attachments, and metadata are outside the SQL migration scope.

## Broadcast migration

Stop live sources before migrating. The migrator matches multiple Broadcast accounts by name within the selected customer. Each AMS or RMS V2 source must resolve to a stopped event of the expected type in the linked target RMS account. If a target event has a different name, set the top-level `broadcastRmsLiveEvents` map from the source `ls.LiveSource` ID to that event name. Mux sources require a token configured on the corresponding target Broadcast account.

The Broadcast transaction copies sources, channels, templates, streams, simulcast targets, and their link tables. It preserves SQL IDs and maps customer, site, account, and event references. Deleted sources and channels are omitted. Optional defaults pointing to deleted sources are cleared. Completed historical streams referencing a deleted source are skipped and counted. An unfinished stream with the same reference blocks the operation.

The final Tenant transaction copies `LiveChannelParticipant` and `LiveChannelPlaylists` after checking that the channels and their referenced users, groups, and playlists exist. Target-only or conflicting links are reported. Use the runbook to rebuild indexes, copy channel artwork, configure auto-start for upcoming streams, and validate playback and simulcast before cutover.
