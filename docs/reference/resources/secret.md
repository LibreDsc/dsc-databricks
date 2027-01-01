# Secret

Manages secrets inside a [SecretScope][01]. A secret is identified by the
combination of `scope` and `key`.

Secret values are write-only. The Databricks API never returns them, so
`get` and `export` report the key without the value, and drift on the value
itself cannot be detected.

Type: `LibreDsc.Databricks/Secret`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "scope": "string",
  "key": "string",
  "string_value": "string",
  "_exist": true
}
```

## Properties

| Name           | Type    | Required | Description                                                |
|----------------|---------|----------|------------------------------------------------------------|
| `scope`        | string  | Yes      | Name of the scope the secret belongs to.                   |
| `key`          | string  | Yes      | Unique name identifying the secret within the scope.       |
| `string_value` | string  | No       | Value stored in UTF-8 (MB4) form. Write-only, secure.      |
| `bytes_value`  | string  | No       | Value stored as bytes, base64-encoded. Write-only, secure. |
| `_exist`       | boolean | No       | Whether the instance should exist. Default: `true`.        |

`set` requires exactly one of `string_value` or `bytes_value`. Supplying
neither fails with exit code 4, as does a `bytes_value` that is not valid
base64.

`string_value` and `bytes_value` are secure properties. Besides a plain
string they accept the value of a `secureString` parameter or of the
`secret()` function directly, without `.secureString`, and DSC then masks
the value in its results and trace messages. The resource never writes the
value to its output.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`, which can only
tell whether the secret exists. Because the value is never returned, it
cannot be compared, so the resource tells DSC not to gate `set` on that test
(`implementsPretest`): a `set` writes the value on every run.

[dsc resource delete][25] with `--what-if` reports the secret that would be
removed without removing it.

`export` lists the keys of every scope the caller can read and names each
instance `<scope>/<key>`. With DSC 3.3 or later, input given to `export`
filters the result, and `*` works as a wildcard: `--input
'{"scope":"deployment-*"}'` returns the secrets of the matching scopes. An
exported secret has no value, so it cannot be applied as is: add
`string_value` or `bytes_value` first. A scope whose secrets cannot be
listed is skipped with a warning.

## Example

Store a secret in an existing scope. Never put a literal value in a
configuration document you commit; resolve it with the `secret()` function
or pass it in as a `secureString` parameter, as shown in
[Manage secrets with a DSC configuration document][02]:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: api token
    type: LibreDsc.Databricks/Secret
    properties:
      scope: deployment-credentials
      key: api-token
      string_value: "[secret('DatabricksApiToken')]"
```

Apply the document with [dsc config set][31].

The same with a `secureString` parameter, passed straight to the property:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
parameters:
  apiToken:
    type: secureString
resources:
  - name: api token
    type: LibreDsc.Databricks/Secret
    properties:
      scope: deployment-credentials
      key: api-token
      string_value: "[parameters('apiToken')]"
```

## See also

- [SecretScope][01]
- [SecretAcl][03]
- [Manage secrets with a DSC configuration document][02]

<!-- Link references -->
[01]: secret-scope.md
[02]: ../../tutorials/manage-secrets-with-a-configuration.md
[03]: secret-acl.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
