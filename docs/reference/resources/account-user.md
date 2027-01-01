# AccountUser

Manages Databricks account-level users through the account SCIM API. An
account user exists across the whole Databricks account rather than in one
workspace.

This resource uses the account client, so `DATABRICKS_ACCOUNT_HOST` must be
set in addition to the usual credentials. To manage users inside a single
workspace, use [User][01].

Type: `LibreDsc.Databricks/AccountUser`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "user_name": "string",
  "display_name": "string",
  "active": true,
  "emails": [{ "value": "string", "type": "string", "primary": true }],
  "roles": [{ "value": "string" }],
  "_exist": true
}
```

## Properties

| Name           | Type             | Required | Description                                                                       |
|----------------|------------------|----------|-----------------------------------------------------------------------------------|
| `user_name`    | string           | Yes      | Email address of the account user. The primary identifier.                        |
| `display_name` | string           | No       | Concatenation of the given and family names.                                      |
| `active`       | boolean          | No       | Whether the user is active. Always sent, so `false` deactivates without deleting. |
| `emails`       | array of complex | No       | Email addresses associated with the account user.                                 |
| `roles`        | array of complex | No       | AWS instance profile ARN roles.                                                   |
| `id`           | string           | No       | Databricks account user ID. Read-only.                                            |
| `_exist`       | boolean          | No       | Whether the instance should exist. Default: `true`.                               |

Complex values are objects with `value` (required), and optional `display`,
`type`, and `primary`. Unlike [User][01], this resource has no
`entitlements` property; entitlements are assigned per workspace.

## Capabilities

The resource implements a native `test`, for the same reason as [User][01]:
SCIM complex values carry server-populated fields that literal comparison
would report as drift. An account user declared with `_exist: false` is in
the desired state when it does not exist.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the account user that would be deleted and change nothing.

`export` names each exported instance after its `user_name`. To export a
subset, pass the properties to match as input. The DSC engine filters the
result: it compares strings case-insensitively, and `*` matches any run of
characters. Filtering needs DSC 3.3 or later.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "user_name": "*@example.com"
}
```

## Example

Create an account user:

```json
{
  "user_name": "dana@example.com",
  "display_name": "Dana Lee",
  "active": true
}
```

```powershell
$env:DATABRICKS_ACCOUNT_HOST = 'https://accounts.azuredatabricks.net'
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [User][01]
- [Environment variables][02]
- [How to authenticate to Databricks][03]

<!-- Link references -->
[01]: user.md
[02]: ../environment-variables.md
[03]: ../../how-to/authenticate.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
