# AccountSetting

Manages Databricks account-level settings through the Settings v2 API.
An instance is one named setting and its value. An account setting applies
across the whole Databricks account, or sets the default that its
workspaces start from.

This resource uses the account client, so `DATABRICKS_ACCOUNT_HOST` must be
set in addition to the usual credentials, and the account ID must be
available from `DATABRICKS_ACCOUNT_ID` or the `account_id` of the
`.databrickscfg` profile. Reading and updating account settings takes an
account admin. To manage the settings of a single workspace, use
[WorkspaceSetting][01].

Type: `LibreDsc.Databricks/AccountSetting`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "setting_name": "llm_proxy_partner_powered",
  "value": "true",
  "_exist": true
}
```

## Properties

| Name           | Type    | Required | Description                                         |
|----------------|---------|----------|-----------------------------------------------------|
| `setting_name` | string  | Yes      | Name of the account setting.                        |
| `value`        | string  | No       | The value, always as a string. Required for `set`.  |
| `_exist`       | boolean | No       | Whether the instance should exist. Default: `true`. |

There is no `etag` property. The Settings v2 API has no etags.

## Supported settings

The `setting_name` is the key of the setting in the Settings v2 API, as
listed under *Account settings* in the [Settings API keys reference][10].

| `setting_name`                      | Value                                           | What it controls                                                                                                                          |
|-------------------------------------|-------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `disable_legacy_features`           | `true` or `false`                               | Whether new workspaces are created without DBFS root and mounts, the Hive metastore, no-isolation clusters, and runtimes before 13.3 LTS. |
| `enforce_ai_gateway_v3_only`        | `true` or `false`                               | Whether all foundation model access must go through Unity Gateway.                                                                        |
| `llm_proxy_partner_powered`         | `true` or `false`                               | Whether partner-powered AI features are enabled.                                                                                          |
| `llm_proxy_partner_powered_enforce` | `true` or `false`                               | Whether the account value of `llm_proxy_partner_powered` overrides the value a workspace sets.                                            |
| `port_fwd_serverless_enabled`       | `true` or `false`                               | Whether port forwarding to serverless compute, which the SSH tunnel uses, is allowed. When `false` it is off in every workspace.          |
| `restrict_workspace_admins`         | `ALLOW_ALL` or `RESTRICT_TOKENS_AND_JOB_RUN_AS` | What workspace admins may do with service principal tokens, job owners, and the run-as identity of a job.                                 |

Values are always strings. Booleans use `"true"` or `"false"`, and
`restrict_workspace_admins` takes the enum constant.

!!! warning "Restrict workspace admins may be refused at account level"

    `restrict_workspace_admins` is in the account list of the Settings API
    keys reference, and reading it works. Writing it was refused for an
    account admin of an Azure Databricks account with `Setting
    restrict_workspace_admins cannot be modified by you`. Set it per
    workspace with [WorkspaceSetting][01] instead, as an account admin who
    is a member of that workspace.

!!! warning "Disable legacy features is locked on Azure"

    On Azure Databricks the *Disable legacy features* account setting is
    deprecated. Since October 8, 2026 every new workspace is created
    without access to legacy features, and the setting is enabled and
    locked. Reading `disable_legacy_features` still works. A `set` may be
    rejected by the API, in which case the resource reports the error. See
    [Disable access to legacy features][11].

The Settings v2 API is dynamic: the settings an account exposes can differ
per cloud and change over time. The account's own list, with the value type
of every setting, comes from
`GET /api/2.1/accounts/<account-id>/settings-metadata`. A supported
`setting_name` that the account does not expose is answered with a
not-found error, which this resource cannot tell apart from a setting that
was never written. It then reads back with an empty `value`, and a `set`
fails with the error of the API.

`get` reports the effective value, which is what the account enforces after
defaults are applied, and falls back to the stored value when the API
returns no effective value.

`value` is always serialized, so a setting that has never been written reads
back as an explicit empty string rather than being absent.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

A setting always exists on an account, so there is nothing to remove: `delete`
is a no-op that succeeds without changing anything, and
[dsc resource delete][25] with `--what-if` accordingly predicts no change. To
undo a change, `set` the setting back to the value you want rather than
declaring `_exist: false`.

`export` returns every supported setting the caller is allowed to read and
names each instance after its `setting_name`. A setting that cannot be read
is left out with a warning; when no setting can be read at all, for example
because the account credentials are missing, the export fails with the
first error. With DSC 3.3 or later, input given to `export` filters the
result, and `*` works as a wildcard:
`--input '{"setting_name":"llm_proxy_*"}'`.

Updates are not guarded by optimistic concurrency: the Settings v2 API has no
etags, so the last write wins. A `set` changes the setting for the whole
account, so preview it first with [dsc config set][31] and `--what-if`.

## Example

Make the account decide about partner-powered AI features, so that a
workspace cannot set its own value:

```json
{
  "setting_name": "llm_proxy_partner_powered_enforce",
  "value": "true"
}
```

```powershell
$env:DATABRICKS_ACCOUNT_HOST = 'https://accounts.azuredatabricks.net'
$env:DATABRICKS_ACCOUNT_ID = '<account-id>'
```

Pass the instance as `--input` to [dsc resource set][23].

To list the current value of every supported account setting, run
[dsc resource export][26] without input.

## See also

- [WorkspaceSetting][01]
- [Environment variables][02]
- [How to authenticate to Databricks][03]
- [Command line][04]
- [Exit codes][05]

<!-- Link references -->
[01]: workspace-setting.md
[02]: ../environment-variables.md
[03]: ../../how-to/authenticate.md
[04]: ../cli.md
[05]: ../exit-codes.md
[10]: https://learn.microsoft.com/azure/databricks/admin/workspace-settings/settings-api
[11]: https://learn.microsoft.com/azure/databricks/admin/account-settings/legacy-features
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
