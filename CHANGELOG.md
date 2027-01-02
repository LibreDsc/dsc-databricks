# Version changelog

## Release v0.10.1 (2027-01-02)

### Bug Fixes

- `NotificationDestination` waits after a create or a rename until the destination can be found by its `display_name`. The listing of the API can lag behind for a moment, and a `get` or `test` that followed immediately reported the destination as missing, while a second `set` could create a duplicate.


## Release v0.10.0 (2027-01-01)

### Notable Changes

- On macOS and Linux, `dsc-databricks` can be installed with Homebrew: `brew install LibreDsc/dsc/dsc-databricks`. The formula also installs the resource manifests, and every release updates it.
- The reference documentation links to the official DSC command line reference instead of showing `dsc` commands in code blocks.
- The documentation site is built with Zensical instead of Material for MkDocs, with a new look, resources grouped by area in the navigation, and the operations of each resource at the top of its page.
- The home page of the documentation site is redesigned, with an animation of settings that drift in and settle into their declared state.
- The documentation now highlights drift and desired state, groups resources in tinted cards, and offers copyable examples and color-coded operation badges.
- The documentation uses a database with a checkmark as its logo and browser tab icon.
- A new how-to guide shows how to install `dsc-databricks` in GitHub Actions and Azure DevOps pipelines.
- Six diagrams explain manifest discovery, repeated sets, secret dependencies, what-if results, managed storage and `_exist`.

### Bug Fixes

- The resources work again with DSC 3.2, 3.3 and the first 3.4 previews. The manifests of v0.9.0 had an `author` field that engines before 3.4.0-preview.5 reject, so those engines listed no Databricks resources.
- The home page of the documentation site now lists every resource. Twelve resources added in recent releases were missing from the grid.


## Release v0.9.0 (2027-01-01)

### Notable Changes

- New resource `LibreDsc.Databricks/InstancePool` manages instance pools. Identify a pool by `instance_pool_id` or `instance_pool_name`. An update changes the name, `min_idle_instances`, `max_capacity`, `idle_instance_autotermination_minutes`, and `custom_tags`; the node type, cloud attributes, and preloaded Spark versions are fixed at creation.
- New resource `LibreDsc.Databricks/GlobalInitScript` manages global init scripts. Identify a script by `script_id` or `name`; `script` holds the Base64-encoded content. `enabled` is always sent, so leaving it out disables the script. `export` returns metadata without the script body.
- New resource `LibreDsc.Databricks/AccountServicePrincipal` manages account-level service principals through the account SCIM API, the account twin of `ServicePrincipal`. It uses the account client (`DATABRICKS_ACCOUNT_HOST`, with the account ID from `DATABRICKS_ACCOUNT_ID` or the profile).
- New resource `LibreDsc.Databricks/GitCredential` manages Git credentials for the calling identity, or for a service principal when `principal_id` is set. Identify a credential by `credential_id` or by `git_provider` plus an optional `name`. `personal_access_token` is write-only and its native `test` leaves it out of the comparison.
- New resource `LibreDsc.Databricks/WorkspaceBinding` binds one workspace to one Unity Catalog securable (`catalog`, `external_location`, `storage_credential`, or `credential`) as `BINDING_TYPE_READ_WRITE` or `BINDING_TYPE_READ_ONLY`. `export` covers catalogs, external locations, and credentials.
- New resource `LibreDsc.Databricks/NotificationDestination` manages notification destinations of type email, Slack, Microsoft Teams, PagerDuty, and generic webhook. Secrets are write-only: `get` reports only whether each one is set, and the native `test` cannot detect a changed secret.
- New resource `LibreDsc.Databricks/IpAccessList` manages workspace IP access lists. Identify a list by `list_id` or `label`. Its native `test` compares `ip_addresses` as a set. A list has no effect until the `enableIpAccessLists` workspace configuration is turned on.
- New resource `LibreDsc.Databricks/Permission` manages one principal's direct permission on any workspace object through the generic permissions API, identified by `object_type` and `object_id`. `set` leaves other principals' permissions alone and inherited permissions are never reported. `export` lists the entries of the object passed as `object_type` and `object_id` in the export input, and nothing without them.
- Every resource now predicts a delete natively. `dsc resource delete --what-if` and `dsc config set -w` with `_exist: false` report what would be removed, and `dsc resource list` shows the `deleteWhatIf` capability.
- Secret properties accept `secureString` parameters and `secret()` values directly, and the engine redacts them in results: `Secret.string_value` and `bytes_value`, `GitCredential.personal_access_token`, the Azure service principal `client_secret` of `StorageCredential` and `ServiceCredential`, and the secret fields of `NotificationDestination`.
- Exported instances are named after their identifying properties instead of `<Type>-<index>`, and `dsc resource export --input` filters the result (DSC 3.3 or later; case-insensitive, `*` wildcards). `Permission`, `GitCredential`, and `WorkspaceAssignment` apply the filter themselves.
- Failures of the Databricks API have their own exit codes (10-16), for example 10 for missing or rejected credentials and 11 for permission denied. See the exit codes reference.
- The version each resource reports now follows the release version instead of staying at `0.1.0`, so `requireVersion` can select a release.
- The engine passes instances over stdin instead of the command line. This keeps secrets out of the process list and removes the size limit that made large inputs, such as a Base64 init script, fail on Windows. Regenerate manifests with `dsc-databricks manifest`.
- `build.ps1 -ManifestList` writes one `dsc-databricks.dsc.manifests.json` instead of one manifest file per resource.

### Bug Fixes

- `get` no longer reports an instance as missing when the lookup itself failed. Missing credentials, a permission error, throttling, or a server error is now an error; before, it returned `_exist: false` with exit code 0, which also made a delete report success without deleting.
- `test` on an instance declared with `_exist: false` now reports the desired state correctly for the resources with a native test: in the desired state when the instance is absent, and not when it exists.
- Resources with a native `test` now return their own list of differing properties. Before, the engine recomputed the list, which could contradict `inDesiredState`.
- An instance with a `metadata` block in a configuration document is no longer reported as permanently out of the desired state.
- A value the service returns that the schema did not list (a new entitlement, connection type, or permission level) no longer fails `get` and `export`: enumerations in the schemas are now open.
- Deleting a `ClusterPolicy` by an unknown `policy_id` now succeeds, like every other delete of an absent instance.
- Deleting a `SqlWarehousePermission` no longer rewrites the permission list when the principal holds no direct permission.

### Dependency Updates

- Requires `dsc-go-rdk` v0.3.0.
- Added the modular SDK modules `instancepools` v0.16.0, `globalinitscripts` v0.13.0, `gitcredentials` v0.13.0, `notificationdestinations` v0.14.0, and `uc/workspacebindings` v0.13.0.
- Bumped the shared modular SDK modules: `core` v0.5.0 to v0.7.0, `auth` v0.6.0 to v0.8.0, and `options` v0.7.0 to v0.9.0.


## Release v0.8.0 (2026-12-20)

### Notable Changes

- New resource `LibreDsc.Databricks/AccountGroup` manages account-level groups through the account SCIM API: `display_name`, `external_id`, `members`, and `roles`. Unity Catalog grants and workspace assignment need account-level groups, which the workspace-scoped `LibreDsc.Databricks/Group` cannot create. Its native `test` compares `members` and `roles` on their `value` alone, in any order.
- New resource `LibreDsc.Databricks/AccountSetting` manages account-level settings through the Settings v2 API (`/api/2.1/accounts/{account_id}/settings/{name}`), the account twin of `WorkspaceSetting`. Supported `setting_name` values: `disable_legacy_features`, `enforce_ai_gateway_v3_only`, `llm_proxy_partner_powered`, `llm_proxy_partner_powered_enforce`, `port_fwd_serverless_enabled`, and `restrict_workspace_admins`. It uses the account client (`DATABRICKS_ACCOUNT_HOST`, with the account ID from `DATABRICKS_ACCOUNT_ID` or the profile).
- New resource `LibreDsc.Databricks/WorkspaceAssignment`, an account-level resource that assigns an account user, group, or service principal to a workspace with the `USER` or `ADMIN` permission level. The principal is identified by `principal_id`, `user_name`, `group_name`, or `service_principal_name` (application ID). `test` compares `permissions` as a set, and `export` lists the assignments of the workspace passed as `workspace_id` in the export input. The resource sets the permission level only, not entitlements. `set` waits up to 30 seconds for a named principal to show up in the account, so a document that creates a group and assigns it in the next resource works on its first run.
- New resource `LibreDsc.Databricks/ClusterPolicyPermission` manages one principal's permission on one cluster policy. Identify the policy by `policy_id` or `policy_name` and the principal by `user_name`, `group_name`, or `service_principal_name`; `permission_level` is `CAN_USE`, the only level a cluster policy supports. `set` leaves the permissions of other principals alone, and inherited permissions (such as those of workspace admins) are never reported or exported.
- **A whole document can be previewed before anything exists.** `SqlWarehousePermission`, `ClusterPolicyPermission`, and `WorkspaceAssignment` predict their result in a what-if run when the warehouse, policy, or principal they name is not there yet, with the server-assigned ID left empty. A configuration that creates an object and grants access to it no longer fails on `dsc config set --what-if`. `set` itself still fails when the object does not exist.
- `LibreDsc.Databricks/WorkspaceSetting` exports its settings in alphabetical order instead of a random one.

### Bug Fixes

- `LibreDsc.Databricks/SqlWarehousePermission`: `set` for a warehouse name that does not exist reported `SQL warehouse not found by name=...: %!w(<nil>)`. A missing warehouse and a failed lookup are now two separate messages.
- `WorkspaceConf`, `WorkspaceSetting`, and `AccountSetting`: `set` could report the previous value as its after-state, with an empty or wrong `changedProperties`, because Databricks can answer a read with the old value for a while after a write. `set` now reads back until the value it wrote is visible, for up to 15 seconds. `WorkspaceConf` reports the value that was written when the read still lags after that, which it does for up to a minute.
- The secrets tutorial declared its parameter as `securestring` and passed it to the resource as is. The engine wants `secureString`, unwrapped with `.secureString` in the expression.

## Release v0.7.0 (2026-12-17)

### Notable Changes

- The release workflow now automatically submits an updated winget manifest (`LibreDsc.DscDatabricks`) to microsoft/winget-pkgs when a stable release tag is published.
- **Migrated to the modular Databricks SDK for Go.** All resources now use the per-API modules under `github.com/databricks/sdk-go`, the successor to `databricks-sdk-go`. Authentication still resolves from the same environment variables and `.databrickscfg` profiles. Behavior changes:
    - `LibreDsc.Databricks/WorkspaceSetting` reads and writes through the Settings v2 API (`/api/2.1/settings/{name}`). `get` now reports the effective value the workspace enforces, and the `etag` property is deprecated (always empty) because the new API has no etags. The new `repo_allowlist_permission` setting controls which Git folder operations the workspace Git URL allowlist restricts (`ALL_REPOS`, `ALLOWLISTED_COMMIT_PUSH`, or `ALLOWLISTED_CLONE_COMMIT_PUSH`).
    - `LibreDsc.Databricks/ServiceCredential`: `purpose` is deprecated and ignored — the Credentials API no longer accepts or returns it.
    - `LibreDsc.Databricks/Secret`: `bytes_value` is validated as base64 client-side (invalid input is an input error instead of an API error).
    - `LibreDsc.Databricks/Cluster`: `num_workers` is no longer reported for autoscaling clusters; the SDK models the size as either a fixed count or an autoscale range.
    - `LibreDsc.Databricks/WorkspaceConf` calls `/api/2.0/workspace-conf` directly because the modular SDK has no module for it yet. API errors from that endpoint now record the HTTP method and path of the failed request, and an HTML page returned in place of JSON (for example a proxy login page) is reported as such.
- `LibreDsc.Databricks/Connection` accepts six more `connection_type` values: `AWS_SECRETS_MANAGER`, `AZURE_KEY_VAULT`, `DBT_PLATFORM`, `GOOGLE_ADS`, `NETSUITE`, and `TIKTOK_ADS`.

### Dependency Updates

- Replaced `github.com/databricks/databricks-sdk-go` v0.165.0 with the modular SDK modules `github.com/databricks/sdk-go/*`: `core` v0.5.0, `auth` v0.6.0, `options` v0.7.0, `accessmanagement` v0.14.0, `clusterpolicies` v0.16.0, `clusters` v0.15.0, `repos` v0.12.0, `scim` v0.11.0, `secrets` v0.12.0, `settings` v0.12.0, `warehouses` v0.17.0, `workspacefiles` v0.10.0, `uc/catalogs` v0.12.0, `uc/connections` v0.15.0, `uc/credentials` v0.13.0, `uc/externallocations` v0.11.0, `uc/grants` v0.11.0, `uc/schemas` v0.12.0, and `uc/volumes` v0.12.0. The old `databricks-sdk-go` remains an indirect dependency of the `auth` module.

## Release v0.6.0 (2026-08-01)

### Notable Changes

- The release workflow now automatically submits an updated winget manifest (`LibreDsc.DscDatabricks`) to microsoft/winget-pkgs when a stable release tag is published.

## Release v0.5.0 (2026-07-29)

### Notable Changes

- **Seven new Unity Catalog resources.** The module now manages the full UC object hierarchy and its storage plumbing:
    - `LibreDsc.Databricks/Schema` and `LibreDsc.Databricks/Volume` — schemas and (managed or external) volumes under a catalog. Create-only fields (`storage_root`, `volume_type`, `storage_location`) are documented in the schema and left untouched on update.
    - `LibreDsc.Databricks/StorageCredential` and `LibreDsc.Databricks/ServiceCredential` — Azure credential blocks (`azure_managed_identity` backed by an access connector, or `azure_service_principal`; `client_secret` is write-only). Both ship a custom `test` that ignores server-computed nested fields, so configurations converge cleanly.
    - `LibreDsc.Databricks/ExternalLocation` — storage URLs bound to a storage credential; `read_only` and `fallback` are always enforced (explicitly sent even when `false`).
    - `LibreDsc.Databricks/Connection` — Lakehouse Federation connections. Updates resend the full `options` map; secret option values come back redacted and report as drift when specified.
    - `LibreDsc.Databricks/Grant` — declarative per-principal privileges on any securable (`securable_type` + `full_name` + `principal` → `privileges`). Set converges the principal's direct privilege set via the permissions delta API, `test` compares privileges order-insensitively, delete revokes everything, and export enumerates grants on metastore-level securables (catalogs, external locations, credentials, connections).
    - Owner and isolation/predictive-optimization settings that the create APIs don't accept are applied by a chained post-create update, so a single `dsc config set` converges them.

### Bug Fixes

- **Repo lookup and export work on newer workspace generations.** Some workspace shards report Git folders with a directory object type instead of `REPO` in the workspace `get-status`/`list` APIs, which made Repo `get` treat existing repos as missing (breaking branch-only `set` runs with `missing required field(s): url, provider`) and export return nothing.

### Dependency Updates

- Bumped `github.com/databricks/databricks-sdk-go` from v0.163.0 to v0.165.0.

## Release v0.4.0 (2026-07-29)

### Notable Changes

- **Preview changes before applying them.** Every resource now supports what-if: add `-w` to `dsc config set` and the result shows exactly what would be created or updated — including the predicted `afterState` and `changedProperties` — without touching your workspace. The prediction is computed natively by each resource (no API calls that modify anything), so it is more accurate than the DSC engine's synthetic fallback and does not leak `_metadata` into `changedProperties`. `dsc resource list` shows the new `setWhatIf` capability on all 15 resources. What-if is advertised via a `whatIfArg` on the `set` method (requires DSC v3.2 or later), replacing the deprecated dedicated `whatIf` operation.
- **Log messages can now be translated.** Diagnostic output (shown with `DSC_TRACE_LEVEL=info` or higher) goes through a localization layer. Set `DSC_DATABRICKS_LANG` (or rely on `LC_ALL`/`LANG`) to pick a language; English ships today and new languages only need a translation table, no code changes.
- **Deleting something that is already gone now succeeds.** Previously User, AccountUser, Group, ServicePrincipal, ClusterPolicy, Cluster, and SqlWarehouse returned a not-found error, which could fail a configuration run that was already in the desired state.
- **Richer schemas.** Read-only fields you get back from the API (cluster `state`/`state_message`, SQL warehouse `state`/`num_clusters`, workspace setting `etag`, repo `id`/`head_commit_id`, catalog `storage_location`/`catalog_type`/`metastore_id`) are now documented as optional properties in `dsc resource schema` output, and enum values are listed for `SecretAcl.permission`, `SqlWarehousePermission.permission_level`, `Catalog.isolation_mode`, and `Catalog.enable_predictive_optimization` — so editors with schema completion can offer the valid values.
- **Heads-up if you script against set/test output:** `changedProperties` and `differingProperties` no longer include underscore-prefixed properties such as `_exist` (custom tests still report `_exist` when the instance is missing). Update any automation that looked for `_exist` in those arrays.
- **Manifest layout changed for discovery.** The build now produces one `libredsc.databricks.<name>.dsc.resource.json` file per resource instead of the single aggregate `LibreDsc.Databricks.dsc.manifests.json`. Point `DSC_RESOURCE_PATH` at the output directory as before; if you copied or parsed the old aggregate file, switch to the per-resource files.
- **Under the hood:** all resources were rebuilt on the released [dsc-go-rdk](https://github.com/LibreDsc/dsc-go-rdk) v0.1.0 library, replacing the in-house framework and Cobra CLI. Day-to-day usage (`get`/`set`/`test`/`delete`/`export`/`schema`/`manifest`) is unchanged.
- **For contributors:** authoring guidance now lives in `CLAUDE.md` (the `.github/instructions` file points there). Test coverage grew with Go unit tests (validation, request builders, SCIM conversions, what-if projections, localization, manifest/schema parity) and Pester `WhatIf` contexts in every suite via the new `Invoke-DscWhatIf` helper; SqlWarehousePermission is covered inline in the SqlWarehouse suite.
- **For contributors: Unity Catalog test environment.** Groundwork for the upcoming Unity Catalog object resources: `tools/Initialize-DatabricksTests.ps1` gains `Test-UnityCatalogAvailable` (metastore-attachment detection; UC suites skip on workspaces that are not UC-enabled), `New-UnityCatalogTestEnvironment` / `Remove-UnityCatalogTestEnvironment` (tear up / tear down a dedicated catalog + schema fixture through the Unity Catalog REST API, with force-delete cascade on teardown), a `New-TestSchemaName` generator, and an `Invoke-DatabricksApi` REST helper. Set `DATABRICKS_CATALOG_STORAGE_LOCATION` when the metastore has no default managed storage; a per-catalog subdirectory is used so storage locations never overlap.
- **For contributors: serverless SQL warehouse fixture.** The SqlWarehouse E2E suite now provisions a serverless PRO warehouse — it starts in seconds and consumes no Azure VM quota. The previous classic warehouse launches on a different VM family than the cluster suite's node type and could spend the entire 20-minute wait in `Clusters are failing to launch` when that family had no capacity or quota in the region.
- **Cluster supports next-generation compute.** New optional properties `kind` (enum `CLASSIC_PREVIEW`), `is_single_node` (only valid with `kind = CLASSIC_PREVIEW`), and `azure_availability` (enum `SPOT_AZURE`, `ON_DEMAND_AZURE`, `SPOT_WITH_FALLBACK_AZURE`).

### Bug Fixes

- **WorkspaceSetting `get` no longer fails on never-written settings.** On a fresh workspace, settings that have never been written (e.g. `default_namespace`) return 404 from the settings API, which Get treated as a fatal error (exit code 2). Get now reports such a setting at its server-side default — `_exist: true` with an explicit empty `value` and no `etag` — and Set tolerates the missing etag on its pre-read so the first write goes through (updates already send `allow_missing`). As part of this, `value` is now always present in Get output (empty string when unset) instead of being omitted.
- **Group `display_name` is no longer schema-required.** The handler always accepted either `id` or `display_name` to identify a group, but the schema marked `display_name` required, so the DSC engine rejected id-only input (e.g. `dsc resource get` by `id`) with a `Schema: "display_name" is a required property` error before the handler ran. `display_name` is now optional (still always emitted in output and still required when creating a group).
- **Repo lookup by path works again.** The Repos list API now serves canonical `/Workspace/Repos/...` paths, so the SDK's `GetByPath` (a client-side exact-string match over the full repo list) no longer found repos requested by their legacy `/Repos/...` path. Get treated existing repos as missing, which made branch-only `set` runs fail with `missing required field(s): url, provider` and export report paths that didn't match the requested form. Repo Get now resolves the path server-side (workspace `get-status`, which accepts both forms) and fetches the repo by id; Get and Export echo the caller's/tree-walk path form so no spurious `path` diffs appear.
- **Repo export no longer uses the deprecated `Repos.ListAll`.** As of databricks-sdk-go v0.163.0 that method is deprecated because it omits Git-CLI-enabled repos. Export now walks the Workspace API tree, collecting every `REPO` object and enriching it with Git metadata via the Repos API; subtrees the caller cannot list are skipped rather than failing the export.

### Dependency Updates

- Bumped `github.com/databricks/databricks-sdk-go` from v0.118.0 to v0.163.0.
- Bumped `github.com/LibreDsc/dsc-go-rdk` to v0.2.0, which advertises native what-if through a `whatIfArg` on `set` instead of the deprecated dedicated `whatIf` manifest method (see [PowerShell/DSC#1361](https://github.com/PowerShell/DSC/issues/1361); requires DSC v3.2+). Resource handlers are unchanged — only manifest generation and the `dsc resource list` capability name (`whatIf` → `setWhatIf`) differ.
- Added `github.com/LibreDsc/dsc-go-rdk` v0.1.0 and promoted `golang.org/x/text` to a direct dependency; removed `spf13/cobra` and `spf13/pflag`. Go toolchain bumped to 1.26.
- E2E test suites migrated to Pester v6 (`Invoke-Pester` now uses `New-PesterConfiguration` with an explicit `tests/` path; CI installs Pester 6.0.1).

## Release v0.3.0 (2026-04-04)

### Notable Changes

- Added structured JSON logging framework for resource operations, providing trace, debug, info, and error output to stderr following the DSC v3 logging protocol.
- Added `SqlWarehousePermission` resource for managing permissions on SQL warehouses. Supports granting permissions to users, groups, and service principals with lookup by warehouse ID or name.

### Bug Fixes

- Wrapped SCIM-based test operation assertions in `Group.Tests.ps1` and `ServicePrincipal.Tests.ps1` with `Set-ItResult -Inconclusive` to handle inconsistent boolean values returned by the SCIM API.

## Release v0.2.0 (2026-03-28)

### Bug Fixes

- Switched release tagging to use a Personal Access Token to ensure downstream release workflows trigger correctly.

## Release v0.1.0 (2026-03-28)

### Notable Changes

- Added `User` resource for managing workspace users with entitlements and roles.
- Added `AccountUser` resource for managing account-level users.
- Added `Group` resource with support for member and role assignments.
- Added `ServicePrincipal` resource for managing service principals and their entitlements.
- Added `SecretScope` resource for creating and managing secret scopes.
- Added `Secret` resource for storing and updating secrets within scopes.
- Added `SecretAcl` resource for controlling secret scope access permissions.
- Added `Cluster` resource with support for autoscaling, Spark configuration, and custom tags.
- Added `ClusterPolicy` resource for defining and enforcing cluster creation policies.
- Added `SqlWarehouse` resource with Photon support and auto-stop configuration.
- Added `Catalog` resource for managing Unity Catalog catalogs.
- Added `Repo` resource for managing Git folders in the workspace.
- Added `WorkspaceConf` resource for managing workspace configuration keys.
- Added `WorkspaceSetting` resource for managing workspace-level settings.
- Implemented `get`, `set`, `test`, `delete`, and `export` operations across all resources.
- Full support for Databricks unified authentication via environment variables.
- DSC v3 manifest with schema definitions for all 14 resource types.

### Dependency Updates

- Databricks SDK for Go v0.118.0.
