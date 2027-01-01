# AccountGroup

Manages Databricks account-level groups through the account SCIM API. An
account group exists across the whole Databricks account rather than in one
workspace. It is the kind of group that Unity Catalog [Grant][03] assignments
and workspace assignment expect.

This resource uses the account client, so `DATABRICKS_ACCOUNT_HOST` must be
set in addition to the usual credentials. To manage groups through the SCIM
API of a single workspace, use [Group][01].

Type: `LibreDsc.Databricks/AccountGroup`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "display_name": "string",
  "external_id": "string",
  "members": [{ "value": "string" }],
  "roles": [{ "value": "string" }],
  "_exist": true
}
```

## Properties

| Name           | Type             | Required | Description                                                                                                    |
|----------------|------------------|----------|----------------------------------------------------------------------------------------------------------------|
| `display_name` | string           | No       | Human-readable group name. Required when creating; either `display_name` or `id` identifies an existing group. |
| `id`           | string           | No       | Databricks account group ID. Read-only on create, usable for lookup.                                           |
| `external_id`  | string           | No       | Identifier for the group in an external identity provider.                                                     |
| `members`      | array of complex | No       | Members of the group. `value` is the account-level ID of a user, service principal, or group.                  |
| `roles`        | array of complex | No       | Account roles assigned to the group.                                                                           |
| `_exist`       | boolean          | No       | Whether the instance should exist. Default: `true`.                                                            |

Complex values are objects with `value` (required), and optional `display`,
`type`, and `primary`. Members are referenced by ID, not by name, so read
the ID of a user from [AccountUser][02] first.

Unlike [Group][01], this resource has no `entitlements` property. An
entitlement such as `allow-cluster-create` belongs to one workspace, so it
is assigned there and not on the account.

A lookup by `display_name` matches the name exactly, including case. To
rename a group, pass its `id` together with the new `display_name`.

`set` replaces a list as a whole. The `members` you pass become the members
of the group, so list every member that should stay. A `set` that leaves
`members` or `roles` out, or passes them empty, keeps what the group has,
which also means this resource cannot remove the last member or role.

`export` returns what the list operation of the account SCIM API returns
for each group. When that leaves the members out, read one group with `get`
to see them. Each exported instance is named after its `display_name`.

To export a subset, pass the properties to match as input. The DSC engine
filters the result: it compares strings case-insensitively, and `*` matches
any run of characters. Filtering needs DSC 3.3 or later.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "display_name": "data-*"
}
```

## Capabilities

The resource implements a native `test`, because SCIM returns members and
roles with server-populated `display` and `$ref` fields, and in no fixed
order. The test compares `members` and `roles` on their `value` alone, as
sets: the group is in the desired state when it has exactly the listed
members, whatever their order. A property that the desired state leaves out
is not compared. A group declared with `_exist: false` is in the desired
state when it does not exist.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the account group that would be deleted and change nothing.

## Example

Create an account group with two members:

```json
{
  "display_name": "data-engineers",
  "members": [{ "value": "1234567890123456" }, { "value": "6543210987654321" }]
}
```

```powershell
$env:DATABRICKS_ACCOUNT_HOST = 'https://accounts.azuredatabricks.net'
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [Group][01]
- [AccountUser][02]
- [Grant][03]
- [Environment variables][04]
- [How to authenticate to Databricks][05]

<!-- Link references -->
[01]: group.md
[02]: account-user.md
[03]: grant.md
[04]: ../environment-variables.md
[05]: ../../how-to/authenticate.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
