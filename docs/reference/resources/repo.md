# Repo

Manages Databricks Git folders, historically called repos. A Git folder
links a workspace path to a remote Git repository and checks out one
branch.

Type: `LibreDsc.Databricks/Repo`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "path": "/Repos/data-platform/pipelines",
  "url": "https://github.com/example/pipelines",
  "provider": "gitHub",
  "branch": "main",
  "_exist": true
}
```

## Properties

| Name             | Type    | Required | Description                                                                                  |
|------------------|---------|----------|----------------------------------------------------------------------------------------------|
| `path`           | string  | Yes      | Workspace path of the Git folder. Under `/Repos`, the form is `/Repos/{folder}/{repo-name}`. |
| `url`            | string  | No       | URL of the remote repository. Required when creating.                                        |
| `provider`       | string  | No       | Git provider, case-insensitive. Required when creating.                                      |
| `branch`         | string  | No       | Branch to check out. Defaults to the repository's default branch on create.                  |
| `head_commit_id` | string  | No       | SHA-1 of the current HEAD commit. Read-only.                                                 |
| `id`             | integer | No       | Numeric ID of the workspace object. Read-only.                                               |
| `_exist`         | boolean | No       | Whether the instance should exist. Default: `true`.                                          |

Valid `provider` values: `gitHub`, `bitbucketCloud`, `gitLab`,
`azureDevOpsServices`, `gitHubEnterprise`, `bitbucketServer`,
`gitLabEnterpriseEdition`, `awsCodeCommit`.

Once the folder exists, only `branch` is updated. Changing `url` or
`provider` requires deleting and recreating the folder.

Credentials for the remote repository are Git credentials configured
separately in the workspace. This resource does not manage them.

`head_commit_id` and `id` are marked `readOnly` in the resource schema.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. Lookup and
export tolerate workspace shards that report Git folders as directory
objects rather than repo objects.

`get` reports `_exist: false` only when Databricks answers that nothing
exists at the path, or that the object there is not a Git folder. Any other
failure, such as missing credentials or a path the caller may not read, is
an error.

[dsc resource delete][25] with `--what-if` reports the Git folder that would be
removed without removing it.

`export` walks the workspace tree and names each instance after its path.
With DSC 3.3 or later, input given to `export` filters the result, and `*`
works as a wildcard: `--input '{"path":"/Repos/data-platform/*"}'`. A folder
the caller cannot list is skipped with a warning, so the export can be
incomplete for a caller who is not a workspace admin.

## Example

Link a repository and track its `main` branch:

```json
{
  "path": "/Repos/data-platform/pipelines",
  "url": "https://github.com/example/pipelines",
  "provider": "gitHub",
  "branch": "main"
}
```

Pass the instance as `--input` to [dsc resource set][23].

Switch the checked-out branch, supplying only the identifying path:

```json
{
  "path": "/Repos/data-platform/pipelines",
  "branch": "release"
}
```

## See also

- [Command line][01]
- [How to export existing resources][02]
- [Exit codes][03]

<!-- Link references -->
[01]: ../cli.md
[02]: ../../how-to/export-resources.md
[03]: ../exit-codes.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
