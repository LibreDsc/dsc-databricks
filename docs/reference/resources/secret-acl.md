# SecretAcl

Manages access control entries on a [SecretScope][01]. An instance is one
principal's permission on one scope, identified by `scope` and `principal`.

Type: `LibreDsc.Databricks/SecretAcl`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "scope": "string",
  "principal": "string",
  "permission": "READ",
  "_exist": true
}
```

## Properties

| Name         | Type    | Required | Description                                         |
|--------------|---------|----------|-----------------------------------------------------|
| `scope`      | string  | Yes      | Name of the scope the entry applies to.             |
| `principal`  | string  | Yes      | User email or group name the entry applies to.      |
| `permission` | string  | No       | `READ`, `WRITE`, or `MANAGE`. Required for `set`.   |
| `_exist`     | boolean | No       | Whether the instance should exist. Default: `true`. |

Permissions are cumulative in the usual order: `MANAGE` implies `WRITE`,
which implies `READ`. A principal holds one entry per scope, so applying a
new `permission` replaces the previous one rather than adding to it.

## Capabilities

The resource implements a native `test`. It also settles `_exist: false`: an
entry that is declared absent and does not exist is in the desired state,
and one that still exists reports `_exist` as the differing property. An
entry on a scope that does not exist reads as absent.

Deleting the parent scope removes its ACLs, so a scope deletion also removes
every entry on it. [dsc resource delete][25] with `--what-if` reports the entry
that would be removed without removing it.

`export` names each instance `<scope>/<principal>`. With DSC 3.3 or later,
input given to `export` filters the result, and `*` works as a wildcard:
`--input '{"principal":"data-*"}'`. A scope whose entries cannot be listed
is skipped with a warning.

## Example

Grant a group read access to a scope:

```json
{
  "scope": "deployment-credentials",
  "principal": "data-engineers",
  "permission": "READ"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [SecretScope][01]
- [Secret][02]
- [Manage secrets with a DSC configuration document][03]

<!-- Link references -->
[01]: secret-scope.md
[02]: secret.md
[03]: ../../tutorials/manage-secrets-with-a-configuration.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
