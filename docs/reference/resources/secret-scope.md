# SecretScope

Manages Databricks secret scopes. A secret scope is a named container for
secrets, stored in the Databricks-backed secret store.

Type: `LibreDsc.Databricks/SecretScope`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "scope": "string",
  "_exist": true
}
```

## Properties

| Name           | Type    | Required | Description                                             |
|----------------|---------|----------|---------------------------------------------------------|
| `scope`        | string  | Yes      | A unique name to identify the scope.                    |
| `backend_type` | string  | No       | The backend type the scope was created with. Read-only. |
| `_exist`       | boolean | No       | Whether the instance should exist. Default: `true`.     |

`backend_type` is marked `readOnly` in the resource schema.

## Capabilities

The resource implements a native `test`. It also settles `_exist: false`: a
scope that is declared absent and does not exist is in the desired state,
and one that still exists reports `_exist` as the differing property.

Deleting a scope removes the secrets and ACLs stored within it.
[dsc resource delete][25] with `--what-if` reports the scope that would be
removed without removing it.

`export` names each instance after its scope. With DSC 3.3 or later, input
given to `export` filters the result, and `*` works as a wildcard:
`--input '{"scope":"deployment-*"}'`.

## Example

Create a secret scope:

```json
{
  "scope": "deployment-credentials"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [Secret][04]
- [SecretAcl][05]
- [Basic usage of dsc-databricks][01]
- [Manage secrets with a DSC configuration document][02]
- [Exit codes][03]

<!-- Link references -->
[01]: ../../tutorials/basic-usage-dsc-databricks.md
[02]: ../../tutorials/manage-secrets-with-a-configuration.md
[03]: ../exit-codes.md
[04]: secret.md
[05]: secret-acl.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
