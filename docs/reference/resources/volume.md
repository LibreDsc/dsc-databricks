# Volume

Manages Unity Catalog volumes. A volume is a storage container for
non-tabular data inside a [Schema][02], and is identified by the
combination of `catalog_name`, `schema_name`, and `name`.

Type: `LibreDsc.Databricks/Volume`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "name": "string",
  "catalog_name": "string",
  "schema_name": "string",
  "volume_type": "MANAGED",
  "storage_location": "string",
  "comment": "string",
  "owner": "string",
  "_exist": true
}
```

## Properties

| Name               | Type    | Required | Description                                                                                                       |
|--------------------|---------|----------|-------------------------------------------------------------------------------------------------------------------|
| `name`             | string  | Yes      | Name of the volume, relative to its parent schema.                                                                |
| `catalog_name`     | string  | Yes      | Name of the parent catalog.                                                                                       |
| `schema_name`      | string  | Yes      | Name of the parent schema.                                                                                        |
| `volume_type`      | string  | No       | `MANAGED` or `EXTERNAL`. Required when creating. Create-only.                                                     |
| `storage_location` | string  | No       | Storage location. Required when creating an `EXTERNAL` volume; computed by the server for `MANAGED`. Create-only. |
| `comment`          | string  | No       | Free-form description.                                                                                            |
| `owner`            | string  | No       | Username of the current owner.                                                                                    |
| `full_name`        | string  | No       | `catalog_name.schema_name.name`. Read-only.                                                                       |
| `volume_id`        | string  | No       | Unique identifier of the volume. Read-only.                                                                       |
| `metastore_id`     | string  | No       | Unique identifier of the parent metastore. Read-only.                                                             |
| `_exist`           | boolean | No       | Whether the instance should exist. Default: `true`.                                                               |

Read-only properties carry the `readOnly` keyword in the resource schema.
The resource returns them; leave them out of the desired state.

`volume_type` and `storage_location` are create-only: the API rejects
changes to them, so `set` leaves them untouched on an existing volume.
Changing either means deleting and recreating the volume, which for a
`MANAGED` volume destroys its data.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

`delete` supports what-if natively: [dsc resource delete][25] with `--what-if`,
or a configuration run with `--what-if` that declares the volume with
`_exist: false`, reports the volume it would remove and removes nothing.

`export` names each instance `catalog_name.schema_name.name`. It walks the
catalog hierarchy with one list call per schema; a catalog or schema that
cannot be listed is left out with a warning. To narrow the result, pass a
filter as input, for example `--input '{"catalog_name": "engineering"}'`: DSC
3.3 and later apply it to the exported instances, matching strings
case-insensitively with `*` as a wildcard.

## Example

Create a managed volume:

```json
{
  "name": "raw-drops",
  "catalog_name": "engineering",
  "schema_name": "landing",
  "volume_type": "MANAGED",
  "comment": "Inbound files awaiting ingestion"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [Catalog][01]
- [Schema][02]
- [About Unity Catalog dependencies][03]

<!-- Link references -->
[01]: catalog.md
[02]: schema.md
[03]: ../../explanation/about-unity-catalog-dependencies.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
