# GlobalInitScript

Manages a Databricks global init script: a shell script that runs on every
cluster of the workspace when the cluster starts.

Type: `LibreDsc.Databricks/GlobalInitScript`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "name": "string",
  "script": "string (Base64)",
  "enabled": true,
  "position": 0,
  "_exist": true
}
```

## Properties

| Name         | Type    | Required | Description                                                                                           |
|--------------|---------|----------|-------------------------------------------------------------------------------------------------------|
| `name`       | string  | No       | Name of the script. Usable instead of `script_id` for lookup. Required on create.                     |
| `script_id`  | string  | No       | Canonical unique identifier of the script. Computed on create.                                        |
| `script`     | string  | No       | Base64-encoded content of the script. Required on create.                                             |
| `enabled`    | boolean | No       | Whether the script runs on the workspace's clusters. Always applied; omitting it disables the script. |
| `position`   | integer | No       | Position in the run order, starting at `0`. Added last when omitted on create.                        |
| `created_by` | string  | No       | User who created the script. Read-only.                                                               |
| `updated_by` | string  | No       | User who last updated the script. Read-only.                                                          |
| `_exist`     | boolean | No       | Whether the instance should exist. Default: `true`.                                                   |

Identify the script with either `script_id` or `name`. Give both to rename a
script: the id selects it and the name is applied. Databricks does not
enforce unique script names; a lookup by a name that several scripts share
fails, so address those scripts by `script_id`.

Encode `script` with standard Base64, with padding and without line breaks.
That is the form the API returns, and the content is compared literally.

```powershell
[Convert]::ToBase64String([IO.File]::ReadAllBytes('.\init.sh'))
```

On an update, `name`, `script` and `position` keep their current value when
you leave them out. `enabled` is always applied, so state it in every
document that manages the script.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

A script is reported as absent only when Databricks says it does not exist.
Any other failure to read it, such as missing permission, is an error.

`deleteWhatIf` predicts a delete without performing it: run
[dsc resource delete][25] with `--what-if`, or [dsc config set][31] with
`--what-if` and `_exist: false`. It reports that the script would be removed,
and nothing when the script does not exist.

`export` lists the metadata of every script without the `script` content,
because the list API does not return it. Use `get` for the content of one
script. Each exported instance is named after the script `name`; a repeated
name gets a number, as in `install-jq (2)`. Input for `export` filters the
result on DSC 3.3 or later: DSC compares it with each script, ignoring case
and with `*` as a wildcard.

A change to a global init script reaches a cluster the next time that
cluster starts.

## Example

Install a package on every cluster:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: install jq
    type: LibreDsc.Databricks/GlobalInitScript
    properties:
      name: install-jq
      # #!/bin/bash
      # apt-get install -y jq
      script: IyEvYmluL2Jhc2gKYXB0LWdldCBpbnN0YWxsIC15IGpxCg==
      enabled: true
      position: 0
```

Apply the document with [dsc config set][31].

## See also

- [Cluster][01]
- [WorkspaceConf][02]

<!-- Link references -->
[01]: cluster.md
[02]: workspace-conf.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
