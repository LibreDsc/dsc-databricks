# Connection

Manages Unity Catalog connections for Lakehouse Federation. A connection
describes how to reach an external data source, such as a PostgreSQL server
or a Snowflake account, so that its data can be queried through Unity
Catalog.

Type: `LibreDsc.Databricks/Connection`

`get`, `set`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "name": "string",
  "connection_type": "POSTGRESQL",
  "options": { "host": "string", "port": "string", "user": "string" },
  "properties": { "key": "value" },
  "comment": "string",
  "owner": "string",
  "read_only": false,
  "_exist": true
}
```

## Properties

| Name              | Type          | Required | Description                                                                                |
|-------------------|---------------|----------|--------------------------------------------------------------------------------------------|
| `name`            | string        | Yes      | Name of the connection.                                                                    |
| `connection_type` | string        | No       | Type of the remote source. Required when creating. Create-only.                            |
| `options`         | map of string | No       | Connection options such as `host`, `port`, `user`, `bearer_token`. Required when creating. |
| `properties`      | map of string | No       | Free-form key-value properties attached to the connection. Create-only.                    |
| `comment`         | string        | No       | Free-form description. Create-only.                                                        |
| `owner`           | string        | No       | Username of the current owner.                                                             |
| `read_only`       | boolean       | No       | Whether the connection is read-only. Create-only.                                          |
| `connection_id`   | string        | No       | Unique identifier of the connection. Read-only.                                            |
| `url`             | string        | No       | URL of the remote data source, derived from `options`. Read-only.                          |
| `metastore_id`    | string        | No       | Unique identifier of the parent metastore. Read-only.                                      |
| `_exist`          | boolean       | No       | Whether the instance should exist. Default: `true`.                                        |

Valid `connection_type` values: `AWS_SECRETS_MANAGER`, `AZURE_KEY_VAULT`,
`BIGQUERY`, `CONFLUENCE`, `DATABRICKS`, `DBT_PLATFORM`, `DYNAMICS365`,
`GA4_RAW_DATA`, `GITHUB`, `GLUE`, `GOOGLE_ADS`, `HIVE_METASTORE`, `HTTP`,
`HUBSPOT`, `JDBC`, `META_MARKETING`, `MYSQL`, `NETSUITE`, `ORACLE`,
`OUTLOOK`, `POSTGRESQL`, `POWER_BI`, `REDSHIFT`, `SALESFORCE`,
`SALESFORCE_DATA_CLOUD`, `SERVICENOW`, `SMARTSHEET`, `SNOWFLAKE`, `SQLDW`,
`SQLSERVER`, `TERADATA`, `TIKTOK_ADS`, `UNKNOWN_CONNECTION_TYPE`,
`WORKDAY_RAAS`, `ZENDESK`.

Updates resend the whole `options` map rather than merging into it, so an
option left out of the desired state is removed. Secret option values, such
as tokens and passwords, are returned redacted by the API, which means a
configuration that specifies them reports drift on every `test`.

The values in `options` are plain strings, and DSC does not redact them in
its output or trace messages. To keep a password or token out of a
configuration document, take it from a `secureString` parameter or the
`secret()` function and unwrap it with `.secureString`, for example
`"[parameters('password').secureString]"`.

Read-only properties carry the `readOnly` keyword in the resource schema.
The resource returns them; leave them out of the desired state.

## Capabilities

No native `test`. The DSC engine synthesizes it from `get`. Because secret
options come back redacted, expect persistent drift on connections whose
`options` include a credential.

`delete` supports what-if natively: [dsc resource delete][25] with `--what-if`,
or a configuration run with `--what-if` that declares the connection with
`_exist: false`, reports the connection it would remove and removes nothing.

`export` names each instance after its connection and returns every connection
the caller can list. To narrow the result, pass a filter as input, for example
`--input '{"connection_type": "POSTGRESQL"}'`: DSC 3.3 and later apply it to
the exported instances, matching strings case-insensitively with `*` as a
wildcard.

## Example

Create a connection to a PostgreSQL server:

```json
{
  "name": "orders-postgres",
  "connection_type": "POSTGRESQL",
  "options": {
    "host": "orders.example.com",
    "port": "5432",
    "user": "readonly"
  },
  "comment": "Read replica of the orders database"
}
```

Pass the instance as `--input` to [dsc resource set][23].

## See also

- [ServiceCredential][01]
- [Grant][02]
- [How to export existing resources][03]

<!-- Link references -->
[01]: service-credential.md
[02]: grant.md
[03]: ../../how-to/export-resources.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
