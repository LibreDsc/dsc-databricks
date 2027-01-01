# User

Manages Databricks workspace users through the SCIM API. A user is
identified by `user_name`, which is the account's email address.

To manage users at the account level rather than in a single workspace, use
[AccountUser][01].

Type: `LibreDsc.Databricks/User`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "user_name": "string",
  "display_name": "string",
  "active": true,
  "emails": [{ "value": "string", "type": "string", "primary": true }],
  "entitlements": [{ "value": "string" }],
  "roles": [{ "value": "string" }],
  "_exist": true
}
```

## Properties

| Name           | Type             | Required | Description                                                                       |
|----------------|------------------|----------|-----------------------------------------------------------------------------------|
| `user_name`    | string           | Yes      | Email address of the user. The primary identifier.                                |
| `display_name` | string           | No       | Concatenation of the given and family names.                                      |
| `active`       | boolean          | No       | Whether the user is active. Always sent, so `false` deactivates without deleting. |
| `emails`       | array of complex | No       | Email addresses associated with the user.                                         |
| `entitlements` | array of complex | No       | Entitlements assigned to the user, for example `allow-cluster-create`.            |
| `roles`        | array of complex | No       | AWS instance profile ARN roles.                                                   |
| `id`           | string           | No       | Databricks user ID. Read-only.                                                    |
| `_exist`       | boolean          | No       | Whether the instance should exist. Default: `true`.                               |

Complex values are objects with `value` (required), and optional `display`,
`type`, and `primary`.

## Capabilities

The resource implements a native `test`, because the SCIM API returns
complex values with server-populated fields that a literal comparison would
report as drift. A user declared with `_exist: false` is in the desired
state when it does not exist.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the user that would be deleted and change nothing.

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

The entitlement values the schema lists are the ones known when this
version was released. Any other string validates too, so an entitlement
Databricks adds later can be set and read without a new release.

## Example

Create an active user with cluster-creation rights:

```json
{
  "user_name": "dana@example.com",
  "display_name": "Dana Lee",
  "active": true,
  "entitlements": [{ "value": "allow-cluster-create" }]
}
```

Pass the instance as `--input` to [dsc resource set][23].

Deactivate the user without removing it:

```json
{
  "user_name": "dana@example.com",
  "active": false
}
```

## See also

- [AccountUser][01]
- [Group][02]
- [ServicePrincipal][03]

<!-- Link references -->
[01]: account-user.md
[02]: group.md
[03]: service-principal.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
