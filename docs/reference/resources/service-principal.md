# ServicePrincipal

Manages Databricks service principals through the SCIM API. A service
principal is a non-human identity used by automation, and is identified by
its `display_name`.

Type: `LibreDsc.Databricks/ServicePrincipal`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "display_name": "string",
  "application_id": "string",
  "active": true,
  "entitlements": [{ "value": "string" }],
  "roles": [{ "value": "string" }],
  "_exist": true
}
```

## Properties

| Name             | Type             | Required | Description                                                                                    |
|------------------|------------------|----------|------------------------------------------------------------------------------------------------|
| `display_name`   | string           | Yes      | Display name of the service principal. The primary identifier.                                 |
| `application_id` | string           | No       | UUID of the Microsoft Entra app registration or identity behind the service principal.         |
| `external_id`    | string           | No       | Reserved for future use.                                                                       |
| `id`             | string           | No       | Databricks service principal ID. Read-only.                                                    |
| `active`         | boolean          | No       | Whether the service principal is active. Always sent, so `false` deactivates without deleting. |
| `entitlements`   | array of complex | No       | Entitlements assigned to the service principal.                                                |
| `roles`          | array of complex | No       | AWS instance profile ARN roles.                                                                |
| `_exist`         | boolean          | No       | Whether the instance should exist. Default: `true`.                                            |

Complex values are objects with `value` (required), and optional `display`,
`type`, and `primary`.

Note that `application_id` is the identifier used elsewhere: [Grant][02] and
[SqlWarehousePermission][03] both take the application ID as the principal,
not the display name.

## Capabilities

The resource implements a native `test`, because SCIM complex values carry
server-populated fields that literal comparison would report as drift. A
service principal declared with `_exist: false` is in the desired state when
it does not exist.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the service principal that would be deleted and change nothing.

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

Create a service principal for a deployment pipeline:

```json
{
  "display_name": "ci-deployer",
  "application_id": "11111111-2222-3333-4444-555555555555",
  "active": true,
  "entitlements": [{ "value": "allow-cluster-create" }]
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [Group][01]
- [Grant][02]
- [SqlWarehousePermission][03]

<!-- Link references -->
[01]: group.md
[02]: grant.md
[03]: sql-warehouse-permission.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
