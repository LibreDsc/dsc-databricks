# WorkspaceConf

Manages individual keys in the Databricks workspace configuration, the
advanced settings exposed through the workspace conf API. An instance is one
key and its value.

For the newer typed settings API, use [WorkspaceSetting][01] instead.

Type: `LibreDsc.Databricks/WorkspaceConf`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "key": "enableTokensConfig",
  "value": "true",
  "_exist": true
}
```

## Properties

| Name     | Type    | Required | Description                                         |
|----------|---------|----------|-----------------------------------------------------|
| `key`    | string  | Yes      | Configuration key name.                             |
| `value`  | string  | No       | The value, always as a string. Required for `set`.  |
| `_exist` | boolean | No       | Whether the instance should exist. Default: `true`. |

Values are always strings, including booleans and integers: use `"true"`
rather than `true`, and `"90"` rather than `90`.

Common keys:

| Key                                       | Description                                     |
|-------------------------------------------|-------------------------------------------------|
| `enableTokensConfig`                      | Enable or disable personal access tokens.       |
| `maxTokenLifetimeDays`                    | Maximum personal access token lifetime in days. |
| `enableIpAccessLists`                     | Enable IP access lists.                         |
| `enableDbfsFileBrowser`                   | Show the DBFS file browser in the UI.           |
| `enableWebTerminal`                       | Enable the web terminal on clusters.            |
| `enableWorkspaceFilesystem`               | Enable the workspace filesystem.                |
| `enableDeprecatedGlobalInitScripts`       | Enable deprecated global init scripts.          |
| `enableDeprecatedClusterNamedInitScripts` | Enable deprecated cluster-named init scripts.   |

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`.

A configuration key always exists on a workspace, so there is nothing to
remove: `delete` is a no-op that succeeds without changing anything, and
[dsc resource delete][25] with `--what-if` accordingly predicts no change. To
undo a change, `set` the key back to the value you want rather than declaring
`_exist: false`.

`export` reads the common keys listed above and names each instance after
its key. With DSC 3.3 or later, input given to `export` filters the result,
and `*` works as a wildcard: `--input '{"key":"enable*"}'`.

## Example

Cap the lifetime of personal access tokens:

```json
{
  "key": "maxTokenLifetimeDays",
  "value": "90"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [WorkspaceSetting][01]
- [Command line][02]
- [Exit codes][03]

<!-- Link references -->
[01]: workspace-setting.md
[02]: ../cli.md
[03]: ../exit-codes.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
