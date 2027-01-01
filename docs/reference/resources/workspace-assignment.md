# WorkspaceAssignment

Manages the assignment of one account-level principal to one Databricks
workspace, with the workspace permission level it gets there. An instance is
identified by the workspace plus exactly one principal.

An account group, user, or service principal only reaches a workspace after
it is assigned to it. This resource is the step between "the group exists in
the account" and "its members can open the workspace".

This resource uses the account client and the account-level workspace
assignment API, so `DATABRICKS_ACCOUNT_HOST` must be set in addition to the
usual credentials, and the account ID must be available through
`DATABRICKS_ACCOUNT_ID` or the profile. The workspace must have identity
federation enabled.

Type: `LibreDsc.Databricks/WorkspaceAssignment`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "workspace_id": 1234567890123456,
  "group_name": "string",
  "permissions": ["USER"],
  "_exist": true
}
```

## Properties

| Name                     | Type            | Required | Description                                                                                  |
|--------------------------|-----------------|----------|----------------------------------------------------------------------------------------------|
| `workspace_id`           | integer         | Yes      | Numeric ID of the workspace the principal is assigned to.                                    |
| `principal_id`           | integer         | No       | Account-level numeric ID of the user, group, or service principal. Usable instead of a name. |
| `user_name`              | string          | No       | User name (email) of the account user to assign.                                             |
| `group_name`             | string          | No       | Display name of the account group to assign.                                                 |
| `service_principal_name` | string          | No       | Application ID of the account service principal to assign.                                   |
| `permissions`            | array of string | No       | Workspace permission levels: `USER` or `ADMIN`. Order-insensitive. Required for `set`.       |
| `_exist`                 | boolean         | No       | Whether the instance should exist. Default: `true`.                                          |

Identify the principal with `principal_id`, or with exactly one of
`user_name`, `group_name`, or `service_principal_name`. Use the application
ID for a service principal, not its display name. A name is resolved to the
account-level ID through the account SCIM API, and the output always carries
the resolved `principal_id` next to the name you supplied.

`principal_id` may be combined with one name, which is the form `export`
returns. Both must then identify the same principal. When they do not, the
operation fails with an invalid input error instead of picking one of the
two.

`workspace_id` and `principal_id` are JSON numbers, not strings.

`set` replaces the principal's permission list on the workspace with exactly
the listed values, and leaves the assignments of other principals alone.
Only `USER` and `ADMIN` are accepted, and the values are case-sensitive. The
API treats any other value like an empty list, which removes the assignment,
so `set` rejects unknown values before it calls the API. When both `USER` and
`ADMIN` are listed, the API documents that `ADMIN` takes precedence. List one
value to keep `test` free of drift.

`delete` removes the principal's assignment from the workspace as a whole.
The principal itself stays in the account.

A name that does not resolve to an account principal is "not found" for
`get`, `test`, and `delete`: `get` returns `_exist: false` and `delete`
succeeds. For `set` it is an invalid input error that names the missing
principal, because an assignment cannot be created for a principal the
account does not have.

## Permission level and entitlements

This resource assigns the workspace permission level, `USER` or `ADMIN`. It
does not set entitlements such as Workspace access, Databricks SQL access, or
Consumer access. The assignment API it calls has no entitlement field.

That matters since Azure Databricks enforced workspace entitlement control
for all workspaces on September 14, 2026. The `users` system group no longer
carries entitlements, so a principal does not inherit them by being added to
the workspace. For backward compatibility, a principal that is added through
an API without any entitlements specified is granted the entitlements the
workspace `users` group had before the change. By default those are
Workspace access and Databricks SQL access.

In practice:

- A principal assigned with `USER` through this resource gets the
  entitlements the `users` group of that workspace previously had, not an
  empty set and not a set you chose.
- A principal assigned with `ADMIN` is a workspace admin. The `admins`
  system group has all workspace entitlements.
- You cannot add a consumer-only principal with this resource. Grant only
  Consumer access in the workspace settings, or use the workspace assignment
  API that takes entitlements as part of the assignment, which Databricks
  recommends for new automation.

The change does not apply to Azure Government workspaces. See
[Migrate workspace entitlement control][05] for the details.

## Capabilities

The native `test` compares the permission list as a set: the same
permissions in a different order, or listed twice, are in the desired state.
An assignment declared with `_exist: false` is in the desired state when the
principal holds no permission on the workspace.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the assignment that would be removed and change nothing.

`setWhatIf` predicts the assignment for a name that is not in the account
yet, with an empty `principal_id`, so a configuration document that creates
a group and assigns it can be previewed as a whole. `set` itself fails when
the name does not resolve.

The account does not list a principal the moment it is created. `set`
therefore keeps looking a name up for up to 30 seconds before it fails, so a
document that creates a group and assigns it in the next resource works on
its first run. The price is that a name with a typing mistake takes those 30
seconds to be reported.

Export is bounded to one workspace. Pass `workspace_id` as the export input
and it returns every assignment of that workspace, each with `principal_id`
and the matching `user_name`, `group_name`, or `service_principal_name`.
Without `workspace_id` it returns nothing, and says so at the `INFO` trace
level, because listing every workspace of the account is a different API
with its own permissions.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "workspace_id": 1234567890123456
}
```

Each exported instance is named `<workspace_id>/<principal>`, with the
principal's name when it has one and its `principal_id` otherwise.

Any other property in the export input narrows the result. The resource filters
the assignments itself, the way the DSC engine filters an export: every
property has to match, strings compare case-insensitively, `*` matches any run
of characters, and an assignment matches `permissions` when it holds every
listed level. This input returns the groups whose name starts with `data-` and
that are workspace admins:

```json
{
  "workspace_id": 1234567890123456,
  "group_name": "data-*",
  "permissions": ["ADMIN"]
}
```

## Example

Give an account group access to a workspace:

```json
{
  "workspace_id": 1234567890123456,
  "group_name": "data-engineers",
  "permissions": ["USER"]
}
```

```powershell
$env:DATABRICKS_ACCOUNT_HOST = 'https://accounts.azuredatabricks.net'
```

Pass the instance as `--input` to [dsc resource set][23].

Make a service principal a workspace admin, identified by its application
ID:

```json
{
  "workspace_id": 1234567890123456,
  "service_principal_name": "00000000-0000-0000-0000-000000000000",
  "permissions": ["ADMIN"]
}
```

## See also

- [AccountUser][01]
- [Group][02]
- [Environment variables][03]
- [How to export existing resources][04]
- [Migrate workspace entitlement control][05]

<!-- Link references -->
[01]: account-user.md
[02]: group.md
[03]: ../environment-variables.md
[04]: ../../how-to/export-resources.md
[05]: https://learn.microsoft.com/azure/databricks/security/auth/system-group-entitlements-migration
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
