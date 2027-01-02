# SqlWarehousePermission

!!! warning "Deprecated"

    Use [Permission][05] instead, with `object_type: warehouses`. This
    resource keeps working, but DSC prints a warning each time you use it. See
    [Migrate to Permission][06].

Manages one principal's permission on one Databricks SQL warehouse. An
instance is identified by the warehouse plus exactly one principal.

Type: `LibreDsc.Databricks/SqlWarehousePermission`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "warehouse_name": "string",
  "group_name": "string",
  "permission_level": "CAN_USE",
  "_exist": true
}
```

## Properties

| Name                     | Type    | Required | Description                                                                            |
|--------------------------|---------|----------|----------------------------------------------------------------------------------------|
| `warehouse_id`           | string  | No       | Unique identifier of the SQL warehouse.                                                |
| `warehouse_name`         | string  | No       | Logical name of the warehouse. Usable instead of `warehouse_id` for lookup.            |
| `user_name`              | string  | No       | User the permission applies to.                                                        |
| `group_name`             | string  | No       | Group the permission applies to.                                                       |
| `service_principal_name` | string  | No       | Application ID of the service principal the permission applies to.                     |
| `permission_level`       | string  | No       | `CAN_MANAGE`, `CAN_MONITOR`, `CAN_USE`, `CAN_VIEW`, or `IS_OWNER`. Required for `set`. |
| `_exist`                 | boolean | No       | Whether the instance should exist. Default: `true`.                                    |

Identify the warehouse with either `warehouse_id` or `warehouse_name`, and
the principal with exactly one of `user_name`, `group_name`, or
`service_principal_name`. Use the application ID for a service principal,
not its display name.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. `set` applies
the permission for the named principal only and leaves other principals'
permissions on the warehouse alone; `delete` removes that principal's entry.

`get` reports `_exist: false` for a warehouse that does not exist. When the
permissions of an existing warehouse cannot be read, for example because
you may not manage the warehouse, `get` fails instead.

`export` covers every warehouse in the workspace. It skips a warehouse whose
permissions cannot be read and writes a warning. Each exported instance is
named after the warehouse and the principal, as in
`analytics data-analysts`. Input for `export` filters the result on DSC 3.3
or later: DSC compares it with each entry, ignoring case and with `*` as a
wildcard.

`setWhatIf` predicts the permission for a `warehouse_name` that does not
exist yet, with an empty `warehouse_id`, so a configuration document that
creates the warehouse and grants the permission can be previewed as a whole.
`set` itself fails when the warehouse does not exist.

`deleteWhatIf` predicts a delete without performing it: run
[dsc resource delete][25] with `--what-if`, or [dsc config set][31] with
`--what-if` and `_exist: false`. It reports that the principal's entry would be
removed, and nothing when the principal holds no direct permission on the
warehouse.

## Example

Give a group query access to a warehouse:

```json
{
  "warehouse_name": "analytics",
  "group_name": "data-analysts",
  "permission_level": "CAN_USE"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## Migrate to Permission

Set `object_type` to `warehouses` and rename two properties. Everything else
stays the same:

| This resource    | Permission    |
|------------------|---------------|
| `warehouse_id`   | `object_id`   |
| `warehouse_name` | `object_name` |

The permission in Databricks does not change, so there is nothing to delete
first. For example:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: analytics warehouse
    type: LibreDsc.Databricks/SqlWarehouse
    properties:
      name: analytics
      cluster_size: 2X-Small
      auto_stop_mins: 10
  - name: data analysts may use analytics
    type: LibreDsc.Databricks/Permission
    dependsOn:
      - "[resourceId('LibreDsc.Databricks/SqlWarehouse', 'analytics warehouse')]"
    properties:
      object_type: warehouses
      object_name: analytics
      group_name: data-analysts
      permission_level: CAN_USE
```

One thing works differently: `export` returns the permissions of the one object
you name by its identifier, not those of every warehouse in the workspace.

## See also

- [Permission][05]
- [SqlWarehouse][01]
- [Group][02]
- [ServicePrincipal][03]

<!-- Link references -->
[01]: sql-warehouse.md
[02]: group.md
[03]: service-principal.md
[05]: permission.md
[06]: #migrate-to-permission
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
