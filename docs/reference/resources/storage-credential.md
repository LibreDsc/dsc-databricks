# StorageCredential

Manages Unity Catalog storage credentials in a Databricks workspace. A
storage credential authenticates access to cloud storage and is referenced
by external locations. Exactly one credential block —
`azure_managed_identity` or `azure_service_principal` — is required when
creating.

Type: `LibreDsc.Databricks/StorageCredential`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "name": "string",
  "comment": "string",
  "owner": "string",
  "read_only": false,
  "skip_validation": false,
  "isolation_mode": "ISOLATION_MODE_ISOLATED | ISOLATION_MODE_OPEN",
  "azure_managed_identity": {
    "access_connector_id": "string",
    "managed_identity_id": "string"
  },
  "azure_service_principal": {
    "application_id": "string",
    "directory_id": "string",
    "client_secret": "string"
  },
  "_exist": true
}
```

## Properties

| Name                      | Type    | Required | Description                                                                                                |
|---------------------------|---------|----------|------------------------------------------------------------------------------------------------------------|
| `name`                    | string  | Yes      | Name of the storage credential. Unique among storage and service credentials within the metastore.         |
| `azure_managed_identity`  | object  | No       | Azure managed identity configuration. See the table below.                                                 |
| `azure_service_principal` | object  | No       | Azure service principal configuration. See the table below.                                                |
| `comment`                 | string  | No       | User-provided free-form text description.                                                                  |
| `owner`                   | string  | No       | Username of the current owner of the credential.                                                           |
| `read_only`               | boolean | No       | Whether the credential is usable only for read operations. Always enforced: `false` is applied explicitly. |
| `skip_validation`         | boolean | No       | Skip validation when creating or updating. Write-only behavior toggle.                                     |
| `isolation_mode`          | string  | No       | Valid values: `ISOLATION_MODE_ISOLATED`, `ISOLATION_MODE_OPEN`.                                            |
| `id`                      | string  | No       | Unique identifier of the credential. Read-only.                                                            |
| `metastore_id`            | string  | No       | Unique identifier of the parent metastore. Read-only.                                                      |
| `_exist`                  | boolean | No       | Whether the instance should exist. Default: `true`.                                                        |

### azure_managed_identity

| Name                  | Type   | Required | Description                                                                                                  |
|-----------------------|--------|----------|--------------------------------------------------------------------------------------------------------------|
| `access_connector_id` | string | Yes      | Azure resource ID of the Azure Databricks Access Connector.                                                  |
| `managed_identity_id` | string | No       | Azure resource ID of a user-assigned managed identity. Omit to use the connector's system-assigned identity. |
| `credential_id`       | string | No       | Databricks internal ID of the credential. Read-only.                                                         |

### azure_service_principal

| Name             | Type          | Required | Description                                                                                                                                                        |
|------------------|---------------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `application_id` | string        | Yes      | Application (client) ID of the Microsoft Entra application.                                                                                                        |
| `directory_id`   | string        | Yes      | Directory (tenant) ID of the Microsoft Entra application.                                                                                                          |
| `client_secret`  | secure string | No       | Client secret of the application. Takes a plain string or a `secureString` value. Write-only: the API never returns it, so drift on the secret cannot be detected. |

`client_secret` is a secure property: give it a `secureString` parameter or
the `secret()` function directly, and DSC shows `<secureValue>` in its place
in results and trace messages. A plain string is accepted as well.

Read-only properties carry the `readOnly` keyword in the resource schema.
The resource returns them; leave them out of the desired state.

## Capabilities

The native `test` normalizes server-computed nested fields (such as
`credential_id`) and write-only fields (`client_secret`,
`skip_validation`) before comparing, so a configuration that specifies them
still converges. A credential declared with `_exist: false` is in the
desired state when it does not exist. Delete removes the credential with
force semantics.

`delete` supports what-if natively: [dsc resource delete][25] with `--what-if`,
or a configuration run with `--what-if` that declares the credential with
`_exist: false`, reports the credential it would remove and removes nothing.

`export` names each instance after its credential and returns every storage
credential the caller can list, without secrets. To narrow the result, pass a
filter as input, for example `--input '{"name": "lake*"}'`: DSC 3.3 and later
apply it to the exported instances, matching strings case-insensitively with
`*` as a wildcard.

## Example

Create a credential backed by an access connector's system-assigned
identity:

```json
{
  "name": "lakehouse-storage",
  "comment": "Managed identity for the lakehouse storage account",
  "azure_managed_identity": {
    "access_connector_id": "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-data/providers/Microsoft.Databricks/accessConnectors/lakehouse"
  }
}
```

Pass the instance as `--input` to [dsc resource set][23].

Create a credential for a service principal, taking the client secret from a
secure parameter so that it never appears in the configuration document or
in DSC's output:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
parameters:
  clientSecret:
    type: secureString
resources:
  - name: partner storage credential
    type: LibreDsc.Databricks/StorageCredential
    properties:
      name: partner-storage
      azure_service_principal:
        application_id: 11111111-1111-1111-1111-111111111111
        directory_id: 22222222-2222-2222-2222-222222222222
        client_secret: "[parameters('clientSecret')]"
```

Apply the document with [dsc config set][31]. Pass the parameter file through
the `--parameters-file` option of [dsc config][30], which goes before the `set`
subcommand.

## See also

- [About Unity Catalog dependencies][01]
- [Catalog][02]
- [Exit codes][03]

<!-- Link references -->
[01]: ../../explanation/about-unity-catalog-dependencies.md
[02]: catalog.md
[03]: ../exit-codes.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[30]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/index.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
