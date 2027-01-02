# Permission

Manages one principal's permission on one Databricks workspace object, for
any object type the permissions API accepts: jobs, pipelines, clusters,
instance pools, serving endpoints, notebooks, and more. An instance is
identified by the object plus exactly one principal.

Use this resource for cluster policies and SQL warehouses too. It replaces
[ClusterPolicyPermission][01] and [SqlWarehousePermission][02], which are
deprecated. Like those two, it finds a policy or a warehouse by name. Every
other object type needs its identifier.

Type: `LibreDsc.Databricks/Permission`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "object_type": "string",
  "object_id": "string",
  "group_name": "string",
  "permission_level": "string",
  "_exist": true
}
```

## Properties

| Name                     | Type    | Required | Description                                                                        |
|--------------------------|---------|----------|------------------------------------------------------------------------------------|
| `object_type`            | string  | Yes      | Type of the object in the permissions API. See the list below.                     |
| `object_id`              | string  | No       | Identifier of the object, such as a job ID or a cluster ID.                        |
| `object_name`            | string  | No       | Name of a cluster policy or SQL warehouse. Usable instead of `object_id`.          |
| `user_name`              | string  | No       | User the permission applies to.                                                    |
| `group_name`             | string  | No       | Group the permission applies to.                                                   |
| `service_principal_name` | string  | No       | Application ID of the service principal the permission applies to.                 |
| `permission_level`       | string  | No       | Level to grant, such as `CAN_VIEW` or `CAN_MANAGE`. Required for `set`.            |
| `_exist`                 | boolean | No       | Whether the instance should exist. Default: `true`.                                |

Identify the object with either `object_id` or `object_name`. The name works
for the object types `cluster-policies` and `warehouses` only and has to be
unique; any other type with an `object_name` is rejected. When both are set,
`object_id` decides which object it is. `get` returns both after a lookup by
name.

Name the principal with exactly one of `user_name`, `group_name`, or
`service_principal_name`. Use the application ID for a service principal,
not its display name.

`object_type` is the plural name the permissions API uses in its path. Known
values: `alerts`, `alertsv2`, `apps`, `authorization`, `clusters`,
`cluster-policies`, `dashboards`, `database-projects`, `dbsql-dashboards`,
`directories`, `experiments`, `files`, `genie`, `instance-pools`, `jobs`,
`knowledge-assistants`, `notebooks`, `pipelines`, `queries`,
`registered-models`, `repos`, `serving-endpoints`, `supervisor-agents`,
`vector-search-endpoints`, and `warehouses`. The schema does not restrict
the value, so an object type Databricks adds later works without an update.
For token permissions, use `authorization` with the `object_id` `tokens`.

The levels an object accepts depend on its type: a job takes `CAN_VIEW`,
`CAN_MANAGE_RUN`, `IS_OWNER`, and `CAN_MANAGE`, a cluster policy takes
`CAN_USE` only. Databricks rejects a level the object type does not support.

Only a permission granted directly on the object is an instance. Workspace
admins inherit their permission on most objects: `get` reports such a
principal with `_exist: false`, and `export` leaves it out.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. `set` applies
the permission for the named principal only and leaves other principals'
permissions on the object alone; `delete` removes that principal's entry.

`get` reports `_exist: false` for an object that does not exist. When the
permissions of an existing object cannot be read, for example because you
may not manage the object, `get` fails instead.

`export` needs to know the object: pass `object_type` and `object_id` as
input and it returns every direct permission on that object. Add a principal
or a `permission_level` to the input to keep only the entries that match.
`export` does not look up an `object_name`.
Without input it returns nothing, because the permissions API cannot list
every object of every type. Each exported instance is named after the object
and the principal, as in `jobs 1234 analysts`.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "object_type": "jobs",
  "object_id": "1234"
}
```

`setWhatIf` predicts the permission for an `object_name` that does not exist
yet, with an empty `object_id`, so a configuration document that creates a
policy or a warehouse and grants the permission can be previewed as a whole.
It fails for an `object_id` that does not exist. `set` fails in both cases.

`deleteWhatIf` predicts a delete without performing it: run
[dsc resource delete][25] with `--what-if`, or [dsc config set][31] with
`--what-if` and `_exist: false`. It reports that the principal's entry would be
removed, and nothing when the principal holds no direct permission on the
object.

## Example

Let a group view a job and trigger its runs:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: analysts may run the nightly job
    type: LibreDsc.Databricks/Permission
    properties:
      object_type: jobs
      object_id: "1234"
      group_name: analysts
      permission_level: CAN_MANAGE_RUN
```

Create a cluster policy and let a group use it, by the name of the policy:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: pinned runtime
    type: LibreDsc.Databricks/ClusterPolicy
    properties:
      name: pinned-runtime
      definition: |
        {
          "spark_version": { "type": "fixed", "value": "15.4.x-scala2.12" }
        }
  - name: data engineers may use pinned runtime
    type: LibreDsc.Databricks/Permission
    dependsOn:
      - "[resourceId('LibreDsc.Databricks/ClusterPolicy', 'pinned runtime')]"
    properties:
      object_type: cluster-policies
      object_name: pinned-runtime
      group_name: data-engineers
      permission_level: CAN_USE
```

Apply a document with [dsc config set][31].

## See also

- [ClusterPolicyPermission][01] (deprecated)
- [SqlWarehousePermission][02] (deprecated)
- [Group][03]
- [ServicePrincipal][04]

<!-- Link references -->
[01]: cluster-policy-permission.md
[02]: sql-warehouse-permission.md
[03]: group.md
[04]: service-principal.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
