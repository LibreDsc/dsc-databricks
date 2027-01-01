# InstancePool

Manages a Databricks instance pool: a set of ready-to-use cloud instances
that clusters attach to, which shortens cluster start and autoscaling times.

Type: `LibreDsc.Databricks/InstancePool`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "instance_pool_name": "string",
  "node_type_id": "string",
  "min_idle_instances": 0,
  "max_capacity": 10,
  "idle_instance_autotermination_minutes": 15,
  "custom_tags": { "key": "value" },
  "_exist": true
}
```

## Properties

| Name                                    | Type     | Required | Description                                                                                         |
|-----------------------------------------|----------|----------|-----------------------------------------------------------------------------------------------------|
| `instance_pool_name`                    | string   | No       | Pool name. Must be unique. Usable instead of `instance_pool_id` for lookup. Required on create.     |
| `instance_pool_id`                      | string   | No       | Canonical unique identifier of the pool. Computed on create.                                        |
| `node_type_id`                          | string   | No       | Node type of the pool's instances. Required on create; cannot be changed afterwards.                |
| `min_idle_instances`                    | integer  | No       | Minimum number of idle instances kept in the pool. Always applied; omitting it sets it to `0`.      |
| `max_capacity`                          | integer  | No       | Maximum number of instances in the pool, used and idle together. Uncapped when omitted on create.   |
| `idle_instance_autotermination_minutes` | integer  | No       | Minutes an excess idle instance stays in the pool. `0` terminates excess idle instances at once.    |
| `custom_tags`                           | object   | No       | Additional tags for the pool's cloud resources.                                                     |
| `enable_elastic_disk`                   | boolean  | No       | Autoscaling local storage. Create only.                                                             |
| `preloaded_spark_versions`              | string[] | No       | Spark image versions preloaded on the pool's instances. Create only.                                |
| `azure_attributes`                      | object   | No       | `availability` (`ON_DEMAND_AZURE`, `SPOT_AZURE`) and `spot_bid_max_price`. Create only.             |
| `aws_attributes`                        | object   | No       | `availability`, `zone_id`, `spot_bid_price_percent`, `instance_profile_arn`. Create only.           |
| `gcp_attributes`                        | object   | No       | `gcp_availability`, `zone_id`, `local_ssd_count`. Create only.                                      |
| `state`                                 | string   | No       | Current state of the pool, for example `ACTIVE`. Read-only.                                         |
| `default_tags`                          | object   | No       | Tags Databricks adds to every pool resource. Read-only.                                             |
| `_exist`                                | boolean  | No       | Whether the instance should exist. Default: `true`.                                                 |

Identify the pool with either `instance_pool_id` or `instance_pool_name`.
Give both to rename a pool: the id selects it and the name is applied.

The Databricks API only edits the name, `min_idle_instances`,
`max_capacity`, `idle_instance_autotermination_minutes` and `custom_tags` of
an existing pool. The properties marked *create only* are applied when the
pool is created and ignored on later `set` calls; to change them, delete the
pool and create it again.

On an update, `max_capacity`, `idle_instance_autotermination_minutes` and
`custom_tags` keep their current value when you leave them out. A pool's
capacity cap therefore cannot be removed through this resource once it is
set.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

A pool is reported as absent only when Databricks says it does not exist.
Any other failure to read it, such as missing permission, is an error.

`deleteWhatIf` predicts a delete without performing it: run
[dsc resource delete][25] with `--what-if`, or [dsc config set][31] with
`--what-if` and `_exist: false`. It reports that the pool would be removed, and
nothing when the pool does not exist.

`export` returns every pool. Each exported instance is named after its
`instance_pool_name`. Input for `export` filters the result on DSC 3.3 or
later: DSC compares it with each pool, ignoring case and with `*` as a
wildcard.

A pool with `min_idle_instances` set to `0` holds no instances while no
cluster uses it, so it costs nothing.

## Example

Create a spot-instance pool that keeps no idle instances:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: shared pool
    type: LibreDsc.Databricks/InstancePool
    properties:
      instance_pool_name: shared-pool
      node_type_id: Standard_D4ds_v5
      min_idle_instances: 0
      max_capacity: 10
      idle_instance_autotermination_minutes: 15
      azure_attributes:
        availability: SPOT_AZURE
        spot_bid_max_price: -1
      custom_tags:
        team: data-engineering
```

Apply the document with [dsc config set][31].

## See also

- [Cluster][01]
- [ClusterPolicy][02]

<!-- Link references -->
[01]: cluster.md
[02]: cluster-policy.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
