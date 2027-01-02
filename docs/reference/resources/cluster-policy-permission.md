# ClusterPolicyPermission

!!! warning "Deprecated"

    Use [Permission][05] instead, with `object_type: cluster-policies`. This
    resource keeps working, but DSC prints a warning each time you use it. See
    [Migrate to Permission][06].

Manages one principal's permission on one Databricks cluster policy. An
instance is identified by the policy plus exactly one principal.

A cluster policy that no user or group may use does not appear in anybody's
compute policy list. Declare the permission next to the
[ClusterPolicy][01] it belongs to.

Type: `LibreDsc.Databricks/ClusterPolicyPermission`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "policy_name": "string",
  "group_name": "string",
  "permission_level": "CAN_USE",
  "_exist": true
}
```

## Properties

| Name                     | Type    | Required | Description                                                                  |
|--------------------------|---------|----------|------------------------------------------------------------------------------|
| `policy_id`              | string  | No       | Canonical unique identifier of the cluster policy.                           |
| `policy_name`            | string  | No       | Name of the cluster policy. Usable instead of `policy_id` for lookup.        |
| `user_name`              | string  | No       | User the permission applies to.                                              |
| `group_name`             | string  | No       | Group the permission applies to.                                             |
| `service_principal_name` | string  | No       | Application ID of the service principal the permission applies to.           |
| `permission_level`       | string  | No       | `CAN_USE`, the only level a cluster policy supports. Required for `set`.     |
| `_exist`                 | boolean | No       | Whether the instance should exist. Default: `true`.                          |

Identify the policy with either `policy_id` or `policy_name`, and the
principal with exactly one of `user_name`, `group_name`, or
`service_principal_name`. Use the application ID for a service principal,
not its display name.

Only a permission granted directly on the policy is an instance. Workspace
admins inherit their permission on every policy: `get` reports such a
principal with `_exist: false`, and `export` leaves it out.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. `set` applies
the permission for the named principal only and leaves other principals'
permissions on the policy alone; `delete` removes that principal's entry.

`get` reports `_exist: false` for a policy that does not exist. When the
permissions of an existing policy cannot be read, for example because you
may not manage the policy, `get` fails instead.

`export` covers every policy in the workspace, the built-in ones included.
It skips a policy whose permissions cannot be read and writes a warning.
Each exported instance is named after the policy and the principal, as in
`pinned-runtime data-engineers`. Input for `export` filters the result on
DSC 3.3 or later: DSC compares it with each entry, ignoring case and with
`*` as a wildcard.

`setWhatIf` predicts the permission for a `policy_name` that does not exist
yet, with an empty `policy_id`, so a configuration document that creates the
policy and grants the permission can be previewed as a whole. `set` itself
fails when the policy does not exist.

`deleteWhatIf` predicts a delete without performing it: run
[dsc resource delete][25] with `--what-if`, or [dsc config set][31] with
`--what-if` and `_exist: false`. It reports that the principal's entry would be
removed, and nothing when the principal holds no direct permission on the
policy.

## Example

Create a policy and let a group use it:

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
    type: LibreDsc.Databricks/ClusterPolicyPermission
    dependsOn:
      - "[resourceId('LibreDsc.Databricks/ClusterPolicy', 'pinned runtime')]"
    properties:
      policy_name: pinned-runtime
      group_name: data-engineers
      permission_level: CAN_USE
```

Apply the document with [dsc config set][31].

## Migrate to Permission

Set `object_type` to `cluster-policies` and rename two properties. Everything else
stays the same:

| This resource    | Permission    |
|------------------|---------------|
| `policy_id`      | `object_id`   |
| `policy_name`    | `object_name` |

The permission in Databricks does not change, so there is nothing to delete
first. For example:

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

One thing works differently: `export` returns the permissions of the one object
you name by its identifier, not those of every policy in the workspace.

## See also

- [Permission][05]
- [ClusterPolicy][01]
- [Group][02]
- [ServicePrincipal][03]

<!-- Link references -->
[01]: cluster-policy.md
[02]: group.md
[03]: service-principal.md
[05]: permission.md
[06]: #migrate-to-permission
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
