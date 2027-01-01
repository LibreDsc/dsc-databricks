# WorkspaceSetting

Manages Databricks workspace-level settings through the Settings v2 API.
An instance is one named setting and its value.

For the older untyped configuration keys, use [WorkspaceConf][01] instead.

Type: `LibreDsc.Databricks/WorkspaceSetting`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "setting_name": "default_namespace",
  "value": "engineering",
  "_exist": true
}
```

## Properties

| Name           | Type    | Required | Description                                                             |
|----------------|---------|----------|-------------------------------------------------------------------------|
| `setting_name` | string  | Yes      | Name of the workspace setting.                                          |
| `value`        | string  | No       | The value, always as a string. Required for `set`.                      |
| `etag`         | string  | No       | Deprecated. The Settings v2 API has no etags; always empty. Read-only.  |
| `_exist`       | boolean | No       | Whether the instance should exist. Default: `true`.                     |

Valid `setting_name` values: `aibi_dashboard_embedding_access_policy`,
`automatic_cluster_update`, `compliance_security_profile`,
`dashboard_email_subscriptions`, `default_namespace`,
`default_warehouse_id`, `disable_legacy_access`, `disable_legacy_dbfs`,
`enable_export_notebook`, `enable_notebook_table_clipboard`,
`enable_results_downloading`, `enhanced_security_monitoring`,
`llm_proxy_partner_powered`, `repo_allowlist_permission`,
`restrict_workspace_admins`, `sql_results_download`.

Values are always strings. Booleans use `"true"` or `"false"`, and enum
settings use the enum constant, for example `ALLOW_ALL`,
`RESTRICT_TOKENS_AND_JOB_RUN_AS`, or `ALLOW_APPROVED_DOMAINS`.
`repo_allowlist_permission` takes `ALL_REPOS`, `ALLOWLISTED_COMMIT_PUSH`,
or `ALLOWLISTED_CLONE_COMMIT_PUSH`.

`get` reports the effective value, which is what the workspace enforces
after defaults and account-level overrides, and falls back to the stored
value when the API returns no effective value.

`value` is always serialized, so a setting that has never been written reads
back as an explicit empty string rather than being absent.

`etag` is marked `readOnly` in the resource schema.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

A setting always exists on a workspace, so there is nothing to remove: `delete`
is a no-op that succeeds without changing anything, and
[dsc resource delete][25] with `--what-if` accordingly predicts no change. To
undo a change, `set` the setting back to the value you want rather than
declaring `_exist: false`.

`export` reads every supported setting and names each instance after its
`setting_name`. A setting that cannot be read, for example one the caller
has no permission for, is left out with a warning; when no setting can be
read at all, the export fails with the first error. With DSC 3.3 or later,
input given to `export` filters the result, and `*` works as a wildcard:
`--input '{"setting_name":"disable_legacy_*"}'`.

Updates are not guarded by optimistic concurrency: the Settings v2 API has
no etags, so the last write wins.

## Example

Restrict what workspace admins may do:

```json
{
  "setting_name": "restrict_workspace_admins",
  "value": "RESTRICT_TOKENS_AND_JOB_RUN_AS"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [WorkspaceConf][01]
- [AccountSetting][04]
- [Command line][02]
- [Exit codes][03]

<!-- Link references -->
[01]: workspace-conf.md
[02]: ../cli.md
[03]: ../exit-codes.md
[04]: account-setting.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
