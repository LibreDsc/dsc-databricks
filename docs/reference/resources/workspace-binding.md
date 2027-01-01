# WorkspaceBinding

Manages one workspace's binding to one Unity Catalog securable. An instance
is identified by the securable plus the workspace.

A securable whose isolation mode is `ISOLATED` can be reached from its bound
workspaces only. Bindings on a securable that is `OPEN` are stored but have
no effect until the isolation mode changes.

Type: `LibreDsc.Databricks/WorkspaceBinding`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "securable_type": "catalog",
  "securable_name": "string",
  "workspace_id": 0,
  "binding_type": "BINDING_TYPE_READ_WRITE",
  "_exist": true
}
```

## Properties

| Name             | Type    | Required | Description                                                                                   |
|------------------|---------|----------|-----------------------------------------------------------------------------------------------|
| `securable_type` | string  | Yes      | `catalog`, `external_location`, `storage_credential`, or `credential`.                        |
| `securable_name` | string  | Yes      | Name of the securable.                                                                        |
| `workspace_id`   | integer | Yes      | ID of the workspace bound to the securable.                                                   |
| `binding_type`   | string  | No       | `BINDING_TYPE_READ_WRITE` or `BINDING_TYPE_READ_ONLY`. Default on create: read-write.          |
| `_exist`         | boolean | No       | Whether the instance should exist. Default: `true`.                                           |

Use `credential` for a service credential and `storage_credential` for a
storage credential.

When `binding_type` is left out, `set` creates a read-write binding and
leaves the type of an existing binding as it is.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. `set` adds or
updates the binding of the named workspace only and leaves the other
bindings of the securable alone; `delete` removes that workspace's binding.

`get` reports `_exist: false` both for a workspace that is not bound and for
a securable that does not exist. `setWhatIf` therefore predicts a binding on
a securable that a configuration document has yet to create; `set` itself
fails when the securable does not exist. A securable whose bindings the
caller may not read is an error.

`delete` supports what-if natively: [dsc resource delete][25] with `--what-if`,
or a configuration run with `--what-if` that declares the binding with
`_exist: false`, reports the binding it would remove and removes nothing.

`export` covers the catalogs, external locations, storage credentials, and
service credentials of the metastore, and names each instance by securable
type, securable name, and workspace, for example
`catalog finance workspace 1234567890123456`. A kind of securable that cannot
be listed, or a securable whose bindings the caller may not read, is left out
with a warning; the export fails only when no kind can be listed. To narrow
the result, pass a filter as input, for example
`--input '{"securable_type": "catalog"}'`: DSC 3.3 and later apply it to the
exported instances, matching strings case-insensitively with `*` as a
wildcard.

!!! warning

    Removing the last binding of an `ISOLATED` securable, or making the
    binding of the workspace you manage it from read-only, can lock that
    workspace out of the securable.

## Example

Restrict a catalog to one workspace with read-only access:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: finance catalog
    type: LibreDsc.Databricks/Catalog
    properties:
      name: finance
      isolation_mode: ISOLATED
  - name: reporting workspace reads finance
    type: LibreDsc.Databricks/WorkspaceBinding
    dependsOn:
      - "[resourceId('LibreDsc.Databricks/Catalog', 'finance catalog')]"
    properties:
      securable_type: catalog
      securable_name: finance
      workspace_id: 1234567890123456
      binding_type: BINDING_TYPE_READ_ONLY
```

Apply the document with [dsc config set][31].

## See also

- [Catalog][01]
- [ExternalLocation][02]
- [StorageCredential][03]
- [ServiceCredential][04]

<!-- Link references -->
[01]: catalog.md
[02]: external-location.md
[03]: storage-credential.md
[04]: service-credential.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
