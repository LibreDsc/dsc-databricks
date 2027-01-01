# AccountServicePrincipal

Manages Databricks account-level service principals through the account
SCIM API. An account service principal exists across the whole Databricks
account rather than in one workspace.

This resource uses the account client, so `DATABRICKS_ACCOUNT_HOST` must be
set in addition to the usual credentials. To manage service principals
inside a single workspace, use [ServicePrincipal][01].

Type: `LibreDsc.Databricks/AccountServicePrincipal`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "display_name": "string",
  "application_id": "string",
  "external_id": "string",
  "active": true,
  "roles": [{ "value": "account_admin" }],
  "_exist": true
}
```

## Properties

| Name             | Type             | Required | Description                                                                                    |
|------------------|------------------|----------|------------------------------------------------------------------------------------------------|
| `display_name`   | string           | Yes      | Display name of the account service principal. Used for lookup when `id` is not given.         |
| `application_id` | string           | No       | Application ID the service principal authenticates with. See the note below.                   |
| `external_id`    | string           | No       | ID of the service principal in an external identity provider.                                  |
| `active`         | boolean          | No       | Whether the service principal is active. Always sent on update, so `false` deactivates it.     |
| `roles`          | array of complex | No       | Account roles assigned to the service principal. The only supported value is `account_admin`.  |
| `id`             | string           | No       | Databricks account service principal ID. Computed on create.                                   |
| `_exist`         | boolean          | No       | Whether the instance should exist. Default: `true`.                                            |

Complex values are objects with `value` (required), and optional `display`,
`type`, and `primary`. Unlike [ServicePrincipal][01], this resource has no
`entitlements` property; entitlements are assigned per workspace.

Databricks generates the `application_id` when you leave it out. On Azure
you can set it to the application ID of a Microsoft Entra ID service
principal instead.

The resource looks an instance up by `id` when it is given, and by
`display_name` otherwise. Display names are not unique in an account: when
several service principals share one, the first match is used. To rename a
service principal, pass its `id` together with the new `display_name`.

## Capabilities

The resource implements a native `test`, for the same reason as
[AccountUser][02]: SCIM complex values carry server-populated fields that
literal comparison would report as drift. An account service principal
declared with `_exist: false` is in the desired state when it does not
exist.

On update, properties you leave out keep their current value, except
`active`, which is always sent. `setWhatIf` predicts a would-create with an
empty `id`.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the account service principal that would be deleted and change nothing.

`export` names each exported instance after its `display_name`. Display
names are not unique: the second service principal with the same name is
exported as `<display_name> (2)`, and so on. To export a subset, pass the
properties to match as input. The DSC engine filters the result: it compares
strings case-insensitively, and `*` matches any run of characters. Filtering
needs DSC 3.3 or later.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "display_name": "ci-*"
}
```

## Example

Create an account service principal:

```json
{
  "display_name": "ci-deployer",
  "active": true
}
```

```powershell
$env:DATABRICKS_ACCOUNT_HOST = 'https://accounts.azuredatabricks.net'
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [ServicePrincipal][01]
- [AccountUser][02]
- [AccountGroup][03]
- [WorkspaceAssignment][04]
- [Environment variables][05]
- [How to authenticate to Databricks][06]

<!-- Link references -->
[01]: service-principal.md
[02]: account-user.md
[03]: account-group.md
[04]: workspace-assignment.md
[05]: ../environment-variables.md
[06]: ../../how-to/authenticate.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
