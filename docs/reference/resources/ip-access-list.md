# IpAccessList

Manages one workspace IP access list: a labeled set of IP addresses and CIDR
ranges that Databricks either admits (`ALLOW`) or excludes (`BLOCK`) when
users reach the workspace. An instance is identified by its `list_id` or its
`label`.

A wrong list can lock every user out of the workspace. Preview a change with
[what-if][01] before you apply it, and create a new list with
`enabled: false` until you have checked its addresses.

Type: `LibreDsc.Databricks/IpAccessList`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "label": "string",
  "list_type": "ALLOW | BLOCK",
  "ip_addresses": ["string"],
  "enabled": true,
  "_exist": true
}
```

## Properties

| Name            | Type            | Required | Description                                                                                           |
|-----------------|-----------------|----------|-------------------------------------------------------------------------------------------------------|
| `label`         | string          | No       | Label of the list. Used for lookup when `list_id` is absent. Required on create.                      |
| `list_id`       | string          | No       | Unique identifier of the list. Computed on create.                                                    |
| `list_type`     | string          | No       | `ALLOW` or `BLOCK`. A block list wins over an allow list. Required on create.                         |
| `ip_addresses`  | array of string | No       | IP addresses and CIDR ranges. Order is not significant. Required on create.                           |
| `enabled`       | boolean         | No       | Whether the list is enforced. A new list is enabled unless this is `false`.                           |
| `address_count` | integer         | No       | Number of addresses and ranges in the list (read-only).                                               |
| `created_by`    | integer         | No       | ID of the user who created the list (read-only).                                                      |
| `updated_by`    | integer         | No       | ID of the user who last updated the list (read-only).                                                 |
| `_exist`        | boolean         | No       | Whether the instance should exist. Default: `true`.                                                   |

Identify the list with either `list_id` or `label`. Labels are not unique in
Databricks: when several lists share the label, `get` and `set` fail and you
have to use `list_id`.

When `enabled` is omitted, `set` leaves an existing list as it is. An
explicit `true` or `false` is always applied.

The lists only take effect once the IP access list feature is turned on for
the workspace, through the `enableIpAccessLists` key of
[WorkspaceConf][02]. Databricks rejects a change that would block the
address the request comes from while the feature is on.

`address_count`, `created_by`, and `updated_by` are marked `readOnly` in the
resource schema.

## Capabilities

`test` is native: `ip_addresses` is compared as a set, so the order of the
addresses does not count as drift. It also settles `_exist: false`: a list
that is declared absent and does not exist is in the desired state, and one
that still exists reports `_exist` as the differing property.

[dsc resource delete][25] with `--what-if` reports the list that would be
removed without removing it.

`export` names each instance after its `label`, or its `list_id` when it has
none. With DSC 3.3 or later, input given to `export` filters the result, and
`*` works as a wildcard: `--input '{"list_type":"BLOCK"}'` or
`--input '{"label":"office-*"}'`.

`set` creates the list, or updates the label, type, addresses, and
`enabled` of an existing one. The Databricks API always enables a new list,
so a create with `enabled: false` is a create followed by an update.

This resource manages workspace lists. The account console has its own IP
access lists, which this resource does not manage.

## Example

Block a range, but keep the list off until it is reviewed:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: blocked ranges
    type: LibreDsc.Databricks/IpAccessList
    properties:
      label: blocked-ranges
      list_type: BLOCK
      ip_addresses:
        - 192.0.2.0/24
        - 198.51.100.17
      enabled: false
```

Preview the document with [dsc config set][31] and `--what-if`, then run the
command again without that option to apply it.

## See also

- [Preview changes with what-if][01]
- [WorkspaceConf][02]

<!-- Link references -->
[01]: ../../how-to/preview-changes-with-what-if.md
[02]: workspace-conf.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
