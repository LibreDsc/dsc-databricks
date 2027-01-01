# GitCredential

Manages a Databricks Git credential: the token Databricks uses to reach a
Git provider on behalf of the calling identity, or of a service principal.
Git folders ([Repo][01]) on a private repository need one.

Type: `LibreDsc.Databricks/GitCredential`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "git_provider": "string",
  "name": "string",
  "git_username": "string",
  "git_email": "string",
  "personal_access_token": "string",
  "is_default_for_provider": true,
  "principal_id": 0,
  "_exist": true
}
```

## Properties

| Name                      | Type    | Required | Description                                                                                         |
|---------------------------|---------|----------|-----------------------------------------------------------------------------------------------------|
| `credential_id`           | integer | No       | ID of the Git credential. Computed on create.                                                       |
| `git_provider`            | string  | No       | Git provider, case-insensitive. Required to create. Cannot be changed on an existing credential.    |
| `name`                    | string  | No       | Name of the credential, at most 100 characters. Tells credentials for the same provider apart.      |
| `git_username`            | string  | No       | Username of the Git provider account. Required for AWS CodeCommit.                                  |
| `git_email`               | string  | No       | Email address of the Git provider account. Sets the author and committer identity for commits.      |
| `personal_access_token`   | string  | No       | Token used to authenticate to the Git provider. Write-only; accepts a secure string.                |
| `is_default_for_provider` | boolean | No       | Whether the credential is the default for its provider.                                             |
| `principal_id`            | integer | No       | ID of the service principal that owns the credential. Omit for the calling identity.                |
| `_exist`                  | boolean | No       | Whether the instance should exist. Default: `true`.                                                 |

The providers are `gitHub`, `bitbucketCloud`, `gitLab`,
`azureDevOpsServices`, `gitHubEnterprise`, `bitbucketServer`,
`gitLabEnterpriseEdition`, and `awsCodeCommit`.

Identify the credential with either `credential_id` or `git_provider`. With
`git_provider`, the resource picks:

- the credential with the given `name`, when `name` is set;
- otherwise the provider's only credential;
- otherwise, when the provider has several, its default one.

`personal_access_token` is never returned by `get` or `export`. It takes a
plain string or a secure value, so a `secureString` parameter or the result
of the `secret()` function can be passed to it directly, as in the example
below. DSC then shows `<secureValue>` in place of the token in its output
and trace messages.

The first credential created for a provider is its default whatever
`is_default_for_provider` says. Setting the property to `true` on another
credential moves the default to it. Databricks rejects setting it back to
`false`, so the resource only sends the property when it is `true`.

Without `principal_id` the resource manages the credentials of the identity
it authenticates as. Managing a service principal's credential requires the
service principal manager role on it.

## Capabilities

The resource implements a native `test` because `personal_access_token` is
write-only and `git_provider` is case-insensitive; literal comparison would
report both as permanent drift. As a consequence `test` cannot detect a rotated
token. [dsc resource set][23] sends the token every time it is present in the
desired state. [dsc config set][31] tests an instance first and skips one that
is in the desired state, so it applies a new token only together with another
change. A credential declared with `_exist: false` is in the desired state when
it does not exist.

On update, properties you leave out keep their current value.

`delete` supports what-if natively. [dsc resource delete][25] with `--what-if`,
and [dsc config set][31] with `--what-if` for an instance with `_exist: false`,
report the credential that would be deleted and change nothing.

`export` lists the credentials of the calling identity. The API cannot list
credentials across principals; pass `principal_id` as the export input to
list the credentials of one service principal instead. Each exported
instance is named `<git_provider>/<name>`, or after the provider alone when
the credential has no name.

Any other property in the export input narrows the result. The resource
filters the credentials itself, the way the DSC engine filters an export:
every property has to match, strings compare case-insensitively, and `*`
matches any run of characters. `personal_access_token` is never compared,
and `is_default_for_provider` only filters when it is `true`.

For example, pass this as `--input` to [dsc resource export][26]:

```json
{
  "git_provider": "gitHub*"
}
```

## Example

Store a GitHub token and clone a private repository with it:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
parameters:
  gitToken:
    type: secureString
resources:
  - name: github credential
    type: LibreDsc.Databricks/GitCredential
    properties:
      git_provider: gitHub
      git_username: dana-lee
      git_email: dana@example.com
      personal_access_token: "[parameters('gitToken')]"
  - name: platform repo
    type: LibreDsc.Databricks/Repo
    dependsOn:
      - "[resourceId('LibreDsc.Databricks/GitCredential', 'github credential')]"
    properties:
      path: /Repos/dana@example.com/platform
      url: https://github.com/example/platform.git
      provider: gitHub
```

Apply the document with [dsc config set][31]. Pass the token through the
`--parameters` option of [dsc config][30], which goes before the `set`
subcommand:

```json
{
  "parameters": {
    "gitToken": "<token>"
  }
}
```

## See also

- [Repo][01]
- [ServicePrincipal][02]

<!-- Link references -->
[01]: repo.md
[02]: service-principal.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[30]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/index.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
