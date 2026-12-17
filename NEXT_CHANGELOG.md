# NEXT CHANGELOG

## Release v0.7.0

### Notable Changes

- The release workflow now automatically submits an updated winget manifest
  (`LibreDsc.DscDatabricks`) to microsoft/winget-pkgs when a stable release
  tag is published.
- **Migrated to the modular Databricks SDK for Go.** All resources now use
  the per-API modules under `github.com/databricks/sdk-go`, the successor
  to `databricks-sdk-go`. Authentication still resolves from the same
  environment variables and `.databrickscfg` profiles. Behavior changes:
  - `LibreDsc.Databricks/WorkspaceSetting` reads and writes through the
    Settings v2 API (`/api/2.1/settings/{name}`). `get` now reports the
    effective value the workspace enforces, and the `etag` property is
    deprecated (always empty) because the new API has no etags. The new
    `repo_allowlist_permission` setting controls which Git folder
    operations the workspace Git URL allowlist restricts (`ALL_REPOS`,
    `ALLOWLISTED_COMMIT_PUSH`, or `ALLOWLISTED_CLONE_COMMIT_PUSH`).
  - `LibreDsc.Databricks/ServiceCredential`: `purpose` is deprecated and
    ignored — the Credentials API no longer accepts or returns it.
  - `LibreDsc.Databricks/Secret`: `bytes_value` is validated as base64
    client-side (invalid input is an input error instead of an API error).
  - `LibreDsc.Databricks/Cluster`: `num_workers` is no longer reported for
    autoscaling clusters; the SDK models the size as either a fixed count
    or an autoscale range.
  - `LibreDsc.Databricks/WorkspaceConf` calls `/api/2.0/workspace-conf`
    directly because the modular SDK has no module for it yet. API errors
    from that endpoint now record the HTTP method and path of the failed
    request, and an HTML page returned in place of JSON (for example a
    proxy login page) is reported as such.
- `LibreDsc.Databricks/Connection` accepts six more `connection_type`
  values: `AWS_SECRETS_MANAGER`, `AZURE_KEY_VAULT`, `DBT_PLATFORM`,
  `GOOGLE_ADS`, `NETSUITE`, and `TIKTOK_ADS`.

### Bug Fixes

### Dependency Updates

- Replaced `github.com/databricks/databricks-sdk-go` v0.165.0 with the
  modular SDK modules `github.com/databricks/sdk-go/*`: `core` v0.5.0,
  `auth` v0.6.0, `options` v0.7.0, `accessmanagement` v0.14.0,
  `clusterpolicies` v0.16.0, `clusters` v0.15.0, `repos` v0.12.0, `scim`
  v0.11.0, `secrets` v0.12.0, `settings` v0.12.0, `warehouses` v0.17.0,
  `workspacefiles` v0.10.0, `uc/catalogs` v0.12.0, `uc/connections`
  v0.15.0, `uc/credentials` v0.13.0, `uc/externallocations` v0.11.0,
  `uc/grants` v0.11.0, `uc/schemas` v0.12.0, and `uc/volumes` v0.12.0. The
  old `databricks-sdk-go` remains an indirect dependency of the `auth`
  module.
