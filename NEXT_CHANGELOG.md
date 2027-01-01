# NEXT CHANGELOG

## Release v0.9.0

### Notable Changes

- New resource `LibreDsc.Databricks/InstancePool` manages instance pools.
  Identify a pool by `instance_pool_id` or `instance_pool_name`. An update
  changes the name, `min_idle_instances`, `max_capacity`,
  `idle_instance_autotermination_minutes`, and `custom_tags`; the node type,
  cloud attributes, and preloaded Spark versions are fixed at creation.
- New resource `LibreDsc.Databricks/GlobalInitScript` manages global init
  scripts. Identify a script by `script_id` or `name`; `script` holds the
  Base64-encoded content. `enabled` is always sent, so leaving it out
  disables the script. `export` returns metadata without the script body.
- New resource `LibreDsc.Databricks/AccountServicePrincipal` manages
  account-level service principals through the account SCIM API, the
  account twin of `ServicePrincipal`. It uses the account client
  (`DATABRICKS_ACCOUNT_HOST`, with the account ID from
  `DATABRICKS_ACCOUNT_ID` or the profile).
- New resource `LibreDsc.Databricks/GitCredential` manages Git credentials
  for the calling identity, or for a service principal when `principal_id`
  is set. Identify a credential by `credential_id` or by `git_provider`
  plus an optional `name`. `personal_access_token` is write-only and its
  native `test` leaves it out of the comparison.
- New resource `LibreDsc.Databricks/WorkspaceBinding` binds one workspace
  to one Unity Catalog securable (`catalog`, `external_location`,
  `storage_credential`, or `credential`) as `BINDING_TYPE_READ_WRITE` or
  `BINDING_TYPE_READ_ONLY`. `export` covers catalogs, external locations,
  and credentials.
- New resource `LibreDsc.Databricks/NotificationDestination` manages
  notification destinations of type email, Slack, Microsoft Teams,
  PagerDuty, and generic webhook. Secrets are write-only: `get` reports
  only whether each one is set, and the native `test` cannot detect a
  changed secret.
- New resource `LibreDsc.Databricks/IpAccessList` manages workspace IP
  access lists. Identify a list by `list_id` or `label`. Its native `test`
  compares `ip_addresses` as a set. A list has no effect until the
  `enableIpAccessLists` workspace configuration is turned on.
- New resource `LibreDsc.Databricks/Permission` manages one principal's
  direct permission on any workspace object through the generic
  permissions API, identified by `object_type` and `object_id`. `set`
  leaves other principals' permissions alone and inherited permissions are
  never reported. `export` lists the entries of the object passed as
  `object_type` and `object_id` in the export input, and nothing without
  them.

- Every resource now predicts a delete natively. `dsc resource delete
  --what-if` and `dsc config set -w` with `_exist: false` report what would
  be removed, and `dsc resource list` shows the `deleteWhatIf` capability.
- Secret properties accept `secureString` parameters and `secret()` values
  directly, and the engine redacts them in results: `Secret.string_value`
  and `bytes_value`, `GitCredential.personal_access_token`, the Azure
  service principal `client_secret` of `StorageCredential` and
  `ServiceCredential`, and the secret fields of `NotificationDestination`.
- Exported instances are named after their identifying properties instead
  of `<Type>-<index>`, and `dsc resource export --input` filters the result
  (DSC 3.3 or later; case-insensitive, `*` wildcards). `Permission`,
  `GitCredential`, and `WorkspaceAssignment` apply the filter themselves.
- Failures of the Databricks API have their own exit codes (10-16), for
  example 10 for missing or rejected credentials and 11 for permission
  denied. See the exit codes reference.
- The version each resource reports now follows the release version instead
  of staying at `0.1.0`, so `requireVersion` can select a release.
- The engine passes instances over stdin instead of the command line. This
  keeps secrets out of the process list and removes the size limit that made
  large inputs, such as a Base64 init script, fail on Windows. Regenerate
  manifests with `dsc-databricks manifest`.
- `build.ps1 -ManifestList` writes one `dsc-databricks.dsc.manifests.json`
  instead of one manifest file per resource.

### Bug Fixes

- `get` no longer reports an instance as missing when the lookup itself
  failed. Missing credentials, a permission error, throttling, or a server
  error is now an error; before, it returned `_exist: false` with exit
  code 0, which also made a delete report success without deleting.
- `test` on an instance declared with `_exist: false` now reports the
  desired state correctly for the resources with a native test: in the
  desired state when the instance is absent, and not when it exists.
- Resources with a native `test` now return their own list of differing
  properties. Before, the engine recomputed the list, which could
  contradict `inDesiredState`.
- An instance with a `metadata` block in a configuration document is no
  longer reported as permanently out of the desired state.
- A value the service returns that the schema did not list (a new
  entitlement, connection type, or permission level) no longer fails `get`
  and `export`: enumerations in the schemas are now open.
- Deleting a `ClusterPolicy` by an unknown `policy_id` now succeeds, like
  every other delete of an absent instance.
- Deleting a `SqlWarehousePermission` no longer rewrites the permission list
  when the principal holds no direct permission.

### Dependency Updates

- Requires `dsc-go-rdk` v0.3.0.

- Added the modular SDK modules `instancepools` v0.16.0,
  `globalinitscripts` v0.13.0, `gitcredentials` v0.13.0,
  `notificationdestinations` v0.14.0, and `uc/workspacebindings` v0.13.0.
- Bumped the shared modular SDK modules: `core` v0.5.0 to v0.7.0, `auth`
  v0.6.0 to v0.8.0, and `options` v0.7.0 to v0.9.0.
