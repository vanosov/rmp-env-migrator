# RMP, RMS, and Broadcast Migration Runbook

## 1. Verify that the target environment is operational

1. Confirm that the target RMP, RMS, and Broadcast services are deployed and running and that their standard seed jobs succeeded. Open the target Admin and Video portals at their current URLs and verify that you can sign in to the Admin portal.
2. Verify that the target RMP uses the target RMS API, primary storage, and Event Grid. If needed, upload a test video and verify processing and playback. Start the migration with a clean, seeded target and a Tenant DB with no media. Use a separate copy of the environment for the test upload or restore the target to its seeded state afterward.
3. Verify that the required applications, sites, and roles exist in the target. The service users `administrator` and `formeruser` must exist in the target if they exist in the source. Verify that the target customer is registered in Broadcast. If the customer uses live streaming, prepare the account registrations in section 3.
4. Record the current domain routing, schedule the maintenance window, and assign owners for SQL, Storage, and cutover. Create backups or restore points for the four target databases in their seeded state. Verify that they can be used for recovery.

## 2. Retrieve the SQL connection strings and OME passphrase

1. In the **Azure portal**, go to **Key Vault → Objects → Secrets** for each environment. Open the current version of each secret and select **Show Secret Value**. Copy the values directly into the local `migration.json`. [Retrieve a secret in the Azure portal](https://learn.microsoft.com/en-us/azure/key-vault/secrets/quick-create-portal#retrieve-a-secret-from-key-vault)
   If **Show Secret Value** is unavailable in a managed resource group, follow [How to get Key Vault secrets using Azure CLI](https://ravnur.atlassian.net/wiki/spaces/RMP/pages/3602219009/How+to+get+key+vault+secrets+using+AZ+CLI). This applies to the source and target SQL connection strings and to the target OME and RTSP Push passphrases. Copy the retrieved values directly into your local `migration.json`.
2. Verify the SQL server and database name in each connection string. If the secret names differ, check the configuration for that deployment.

| Field in `source` and `target` | Database | Typical secret name |
| --- | --- | --- |
| `globalConnectionString` | RMP Global | `sql-db-global-connection-string` or `sql-db-global-admin-connection-string` |
| `broadcastConnectionString` | Broadcast DB | `sql-db-broadcast-connection-string` or `sql-db-broadcast-admin-connection-string` |
| `rmsConnectionString` | RMS DB | `rms-rms-db-connection-string` for the standard `rms` namespace |

The migrator resolves the Tenant DB through `dbo.DBConnection` in the Global DB for the selected customer. Verify that all of the customer's applications point to the intended Tenant DB. The machine running the migrator needs network access to all four databases in each environment. The source needs SQL read access. The target needs read and write permissions for the migration, including `IDENTITY_INSERT` on tables that retain source IDs.

3. In the **target RMS Key Vault**, find `rms-<namespace>-ome-proxy-passphrase`, for example `rms-rms-ome-proxy-passphrase`. Set `target.rmsLive.omePassphrase` to this value when migrating Universal V2 or legacy SRT through OME. The passphrase is used for **incoming SRT streams from the encoder** and must match the value used by the target OME proxy.
4. Keep the populated `migration.json` on a workstation with restricted access. Use field or secret names in Confluence, tickets, chat, and reports. Store connection strings, passwords, and SAS tokens through the approved secrets management process.

## 3. Prepare the AMS accounts and configure the migrator

### If the customer uses live streaming

1. In the source **RMP Tenant DB**, check `dbo.AmsAccount`. Record `MediaServiceName`, `ResourceGroupName`, and `SubscriptionId` for each account, and check its site assignments in `dbo.Site2AmsAccount`.
2. In the source **Broadcast DB**, check `ls.AmsAccount` for `source.customerId`. Match `ls.LiveSource.AmsAccountId` for non-deleted sources to `ls.AmsAccount.Id`. Record which sources use each account and their providers (AMS, RMS V2, or Mux). A Generic source may have a null `AmsAccountId`.
3. Create a corresponding registration in the target **RMP Tenant DB** and **Broadcast DB** for each required source registration. Follow the standard registration procedure for the target deployment. For RMS, verify the target account name, resource group, subscription, and site assignments. For Mux, prepare a target account with access to the corresponding Mux resource. Use the endpoints, storage, and credentials configured for the target. SQL account IDs can differ between environments.
4. Verify the source-to-target account mappings for both databases. Step 6 matches multiple Broadcast accounts by name within the selected customer. For each account with AMS or RMS V2 sources, migrate its stopped live events to the linked target RMS account before running step 6. For Mux sources, configure the token on the corresponding target Broadcast account.

### Configure and start the migrator

1. Extract the Windows x64 package. Place `RmpMigrator.exe` and `migration.json` in the same folder. Keep your configuration and journal in that folder when updating the executable.
2. Set `source.customerId` and `target.customerId` using the records in `dbo.Customer` in the respective Global databases. The IDs can differ. If a database contains multiple customers, verify the name and Tenant DB mapping for the customer whose content you are migrating. Enter the three SQL connection strings for each environment.

```json
{
  "source": {
    "customerId": 11,
    "globalConnectionString": "<source RMP Global>",
    "broadcastConnectionString": "<source Broadcast>",
    "rmsConnectionString": "<source RMS>"
  },
  "target": {
    "customerId": 22,
    "globalConnectionString": "<target RMP Global>",
    "broadcastConnectionString": "<target Broadcast>",
    "rmsConnectionString": "<target RMS>",
    "rmsLive": {
      "omePassphrase": "<target OME passphrase>"
    }
  }
}
```

Replace the example IDs and placeholders with the actual values. Add these fields as needed:

| Field | When to set it |
| --- | --- |
| `source.rmsAccountId`, `target.rmsAccountId` | If the migrator finds multiple linked RMS accounts, set `source.rmsAccountId` to the GUID of the account marked as default in RMP. Get the GUID from `dbo.Account.MediaServiceId` in the source RMS database. If needed, set `target.rmsAccountId` to the GUID of the selected target account. |
| `target.rmsLive.ingestHost` | When the target RMS DB has no `live.ingest.host` setting. Enter the full hostname of the target ingest endpoint without a protocol. |
| `target.rmsLive.directSrtHost`, `target.rmsLive.directSrtPorts` | For legacy direct SRT. Use the hostname and port count from the target deployment. |
| `target.rmsLive.rtspSignId`, `target.rmsLive.rtspSignApp`, `target.rmsLive.rtspSignPassphrase` | For legacy RTSP Push, use the target RMS Web API configuration. `rtspSignId` maps to `RtspPublishSignOptions:Id` and `rtspSignApp` maps to `RtspPublishSignOptions:AppName` in `appsettings.json` or the deployment settings. Get `rtspSignPassphrase` from the `rms-<namespace>-nimble-rtsp-publish-passphrase` secret in the target environment's Azure Key Vault, where `<namespace>` is the target RMS Kubernetes namespace. These settings are unavailable in SQL databases. For RTSP Pull, verify that the target can reach the source RTSP endpoint. |
| `broadcastRmsLiveEvents` | When the target RMS live event already exists under a different name. The key is the SQL ID from the source `ls.LiveSource` and the value is the target RMS event name. Example `"broadcastRmsLiveEvents": { "123": "live_example" }`. |

Omit any conditional fields you do not use. Double-click `RmpMigrator.exe`. It reads the configuration automatically and reports missing or invalid required fields.

## 4. Run the plan and resolve discrepancies

1. Select **1. Preview and validate migration (plan)**. Verify the customer IDs, SQL connectivity, and counts for users, media, RMS assets, and non-deleted Broadcast live sources and channels. After seeding, the target should have its service users, an empty media catalog, and no Broadcast live sources or channels.
2. Check **RMP Tenant AMS accounts** and **Broadcast AMS accounts**. The plan reports an error if the target has fewer accounts in either database. Compare the counts with the account mappings prepared in section 3.
3. Check **AES-128 encryption** in both environments. For applications that use AES-128, the target settings must match and the required Content Key Policy must exist. Also check any other streaming and content key policies referenced by locators needed for playback. The RMP configuration transfer preserves the target connection settings, domains, and AES-128 settings.
4. For Broadcast, check the live event name for each AMS or RMS V2 source against the event migrated in option 2 or provisioned separately in the target. The target event must be stopped and match the provider type. Mux needs a target account with access to the corresponding Mux resource. Menu option 6 checks for RMS live events under the required names.
5. If the plan fails, correct the prerequisites and rerun **1**. Record the counts and any agreed exceptions for comparison after migration.

## 5. Run the SQL migration

During the maintenance window, stop content changes in the source, stop the live events, and wait for in-flight operations to finish. Keep both environments accessible to the migrator and for verification. For a large migration, measure the duration and SQL locking in a rehearsal with a representative data set.

Run one menu option at a time. Continue after the step reports `Completed` and you have verified its results.

| Menu option | Verify after completion |
| --- | --- |
| **2. Migrate RMS assets and live events** | Check the asset, locator, track, and live event definition counts. Verify the target primary storage. Resource GUIDs and container names are preserved, and target live events are stopped. The report lists separate counts for locators skipped because a policy is missing in the source or target. Their assets and tracks still migrate. If a skipped locator is needed for playback, prepare the policy, rerun the RMS transfer using the agreed procedure, and verify playback before cutover. |
| **3. Migrate RMP portal configuration** | Verify applications, sites, languages, roles, and metadata fields and templates. Confirm that sites remain linked to the target RMS. |
| **4. Migrate RMP users** | Verify added users, role assignments, favorites folders, and allowlisted domains. The number of added users differs from the total because the seed process already created the service accounts. |
| **5. Migrate content & metadata** | Runs the structure, VOD media, details, relationships and aliases, then follows, carousels, and advanced search. Check `MediaItem`, `MediaItemOptions`, and site publishing assignments. `Broadcast-linked media deferred` counts items outside the scope of this transfer. `RMS playback URLs checked` reports the SQL locator check. Verify playback separately. |
| **6. Migrate Broadcast data** | Transfers Broadcast data first, then channel participants and VOD playlist links in the Tenant DB. The transfer skips deleted sources and channels. A channel whose default source was deleted migrates with that reference cleared. The report counts finished streams skipped because their source was deleted. Check channel and source counts and participant access. |

The SQL transfer excludes RMP media linked through `LiveStreamId` or `LiveChannelId`, live attachments and metadata, RMS live outputs and prior run state, jobs, API keys, Secure Embed, and email templates. Published VOD records are included in option 5.

### If a step stops

- Find the last `Running` line and the `Step failed` message. Resolve the issue and select the same menu option again. Options 5 and 6 resume at the first incomplete substep.
- `migration-journal.json` records completed substeps next to the executable. Changing the contents of `migration.json` starts a fresh journal. Previously migrated data remains in the databases.
- Before rerunning a completed step, check the state of the target. Steps have different prerequisites, including a clean Tenant DB before the users and structure passes. Archiving the journal makes the menu options available again. For a full rerun, prepare a freshly seeded target or restore a verified baseline backup.

## 6. Copy the Azure Storage files

1. Inventory only the containers and prefixes for the customer being migrated. For RMS, use `Properties_StorageAccountName` and `Properties_Container` in `dbo.Assets` for the selected account. Source assets can use multiple storage accounts. The target SQL rows refer to the target RMS primary storage under the original container names. Verify that each required container is already there or will be copied there.
2. For RMP, identify the files referenced by the migrated records, including original uploads, captions, attachments, thumbnails, and images. For Broadcast, check the splash, logo, and banner images for channels and events. Identify paths from the deployment configuration and the files themselves. In shared RMP containers, copy only the customer's required files and verify the destination prefix, especially if `customerId` changed.
3. Use AzCopy for individual RMS containers. This example uses a Microsoft Entra identity that can access both storage accounts in the same tenant. Substitute the correct storage URLs and use the same container name in both URLs.

```powershell
azcopy login
azcopy copy 'https://<source-storage>.blob.core.windows.net/<container>' 'https://<target-primary-storage>.blob.core.windows.net/<container>' --recursive=true --overwrite=false
```

`--overwrite=false` leaves existing destination files as they are. If the source changed after an initial copy, review the skipped files and copy the agreed final delta in the same maintenance window while source writes are stopped. [Copy between Azure Storage accounts](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-copy) · [Compare and copy newer files](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-synchronize)
4. Record the Job ID for each transfer and verify that it finished without errors. Compare paths and file sizes, and check that the expected manifests and segments exist in the target. If both environments share the same blobs, verify the actual path and access from the target RMS.

## 7. Verify the target before cutover

1. Rebuild the target customer's RMP and Broadcast search indexes using the standard procedure for that deployment. Wait for a successful rebuild, then check search, media lists, channels, and streams at the target URLs.
2. If you migrated `MediaAlias`, clear `<instance>:MediaAliases_<targetCustomerId>` in the target Redis after the SQL commit. Open a sample of old links through the target portals. When `CustomerId` differs, the migrator maps old public media IDs to their new values.
3. Verify user, VOD, asset, locator, and channel counts, accounting for seed records and agreed skips. Check sign-in for a regular user and an administrator, access to restricted content, favorites, carousels, and search.
4. Open a sample of migrated VOD and verify startup, seeking, captions, audio tracks, attachments, downloads, and legacy embed URLs where used. For AES-128, load a protected video from the target portal and verify that the target player can obtain the key.
5. Verify live sources, channels, templates, participant access, and linked playlists in the target. Run a short ingest and playback test for the protocols in use. Reconfigure auto-start for scheduled streams in the target environment.
6. Approve the cutover after the SQL checks, storage copy, and target verification scenarios have passed.

## 8. Switch domains and prepare for rollback

1. Record the current DNS records or routing rules, the target endpoints, who will perform the cutover, and who decides whether to roll back. Verify that the target domains and TLS are ready.
2. Switch traffic through the routing mechanism used by the deployment, such as Azure Front Door, a gateway, or DNS. Verify the public portal addresses, RMS playback, and required live ingest endpoints. Repeat the short checks from section 7 through the live domains.
3. If a critical scenario fails, stop writes to the target, restore the previous routes, and verify that the source works. If new records or files already exist in the target, record them and agree on how to reconcile them before resuming normal source writes.
4. Keep the source environment, backups, and reports until the agreed rollback window closes. Resume normal operations in the target after confirming the cutover succeeded.

## Appendix. Common failures

| Symptom | Action |
| --- | --- |
| `migration.json was not found` or missing fields | Check the folder containing the executable you launched and both configuration sections. Close and restart the migrator after fixing the file. |
| `Fill in target.rmsLive.omePassphrase` | Retrieve the value from the target RMS Key Vault as described in section 2. |
| `Target ... is missing ... AMS account(s)` | Verify the selected Tenant DB and Broadcast customer, and confirm that accounts for the required providers were prepared. |
| `Broadcast live sources reference more than one source account` | Check `AmsAccountId` on the selected customer's non-deleted sources. Agree on the mapping with the migration team before retrying. |
| `Target RMS is missing ... required stopped live event(s)` | Verify the target event name, type, state, and account. If the event name changed, set `broadcastRmsLiveEvents`. |
| `Streaming locators skipped ... policy is missing` | Compare the skipped locators with the links that need to work. Provision the required policies and rerun the RMS transfer before cutover. |
| `RMS transfer could not insert Assets: a target row already uses a unique key` | Check for duplicate GUIDs, names, and storage account and container pairs. If two assets share a container, check both assets and their locators before deciding how to fix the conflict. |

### Reset a local test target

Close the migrator. To return to the seeded state, restore the baseline backup of all four target databases or recreate them and rerun the standard seed. Back up the current state before resetting. Verify connectivity, service users, the empty media catalog, and the RMS and Broadcast mappings. If `target.rmsAccountId` is set, verify it against the new GUID after reseeding. Archive `migration-journal.json` so the next run starts with an empty journal.

For SQL transfer details and the table list, see the [migrator README](README.md).
