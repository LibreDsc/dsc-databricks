# NotificationDestination

Manages a Databricks notification destination: a place outside Databricks
that jobs, alerts, and other workspace features can send notifications to.

Type: `LibreDsc.Databricks/NotificationDestination`

`get`, `set`, `test`, `delete`, `export`, `setWhatIf`, `deleteWhatIf`.
{ .capabilities }

## Syntax

```json
{
  "display_name": "string",
  "config": {
    "email": {
      "addresses": ["string"]
    }
  },
  "_exist": true
}
```

## Properties

| Name               | Type    | Required | Description                                                                   |
|--------------------|---------|----------|-------------------------------------------------------------------------------|
| `id`               | string  | No       | UUID of the destination. Computed on create.                                  |
| `display_name`     | string  | No       | Display name. Used for lookup when `id` is not given. Required to create.     |
| `config`           | object  | No       | Configuration with exactly one block (see below). Required to create.         |
| `destination_type` | string  | No       | Type of the destination, set by the configuration block (read-only).          |
| `_exist`           | boolean | No       | Whether the instance should exist. Default: `true`.                           |

Identify the destination with either `id` or `display_name`. Display names
are not unique in Databricks; a lookup by a name that several destinations
share fails, so use the `id` for those.

### config

Set exactly one block. The block decides the destination type, and the type
cannot be changed afterwards: delete and recreate the destination instead.

| Block             | Property          | Type     | Description                                              |
|-------------------|-------------------|----------|----------------------------------------------------------|
| `email`           | `addresses`       | string[] | Email addresses to notify. At least one.                 |
| `slack`           | `url`             | string   | Slack incoming webhook URL. Write-only.                  |
| `microsoft_teams` | `url`             | string   | Microsoft Teams incoming webhook URL. Write-only.        |
| `pagerduty`       | `integration_key` | string   | Integration key of the PagerDuty service. Write-only.    |
| `generic_webhook` | `url`             | string   | HTTPS URL notifications are posted to. Write-only.       |
| `generic_webhook` | `username`        | string   | Username for HTTP Basic authentication. Write-only.      |
| `generic_webhook` | `password`        | string   | Password for HTTP Basic authentication. Write-only.      |

Databricks never returns a write-only value. In its place `get` and
`export` return a read-only flag named after the property: `url_set`,
`integration_key_set`, `username_set`, and `password_set`.

The write-only values are secure properties. Besides a plain string they
accept the value of a `secureString` parameter or of the `secret()`
function directly, without `.secureString`, and DSC then masks the value in
its results and trace messages. The `*_set` flags and `destination_type`
are marked `readOnly` in the resource schema.

Destinations of other types (for example Asana or ServiceNow) are reported
with their `destination_type` and no `config`; this resource cannot create
or reconfigure them.

## Capabilities

`test` is native because the secrets cannot be read back:

- `_exist: false` is settled first: a destination that is declared absent
  and does not exist is in the desired state, and one that still exists
  reports `_exist` as the differing property.
- `display_name` is compared when given.
- `email.addresses` is compared as a set: order and duplicates are ignored.
- For the other blocks, the destination must have the same type and every
  write-only value you supply must be reported as set. A changed secret is
  **not** detected.

`set` on an existing destination:

- sends the `config` whenever you supply one, because a secret cannot be
  compared with the stored one. Supplying the same email addresses again
  changes nothing.
- leaves the configuration alone when you supply none. A rename needs the
  `id`, since `display_name` alone identifies the destination to rename.
- fails when the `config` block is of another type than the destination.

Reading the configuration requires workspace admin permissions.

`get` reports `_exist: false` only when Databricks answers that the
destination does not exist. Any other failure of the lookup, including an
`id` that the API rejects as malformed, is an error.

[dsc resource delete][25] with `--what-if` reports the destination that would
be removed without removing it.

`export` names each instance after its `display_name`, or its `id` when it
has none. With DSC 3.3 or later, input given to `export` filters the result,
and `*` works as a wildcard: `--input '{"destination_type":"EMAIL"}'` or
`--input '{"display_name":"data-platform-*"}'`. A destination whose
configuration cannot be read is exported without `config`, with a warning.

## Example

Create an email destination:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
resources:
  - name: data platform on-call
    type: LibreDsc.Databricks/NotificationDestination
    properties:
      display_name: data-platform-on-call
      config:
        email:
          addresses:
            - data-platform@example.com
```

Create a generic webhook whose password comes from a parameter:

```yaml
$schema: https://aka.ms/dsc/schemas/v3/bundled/config/document.json
parameters:
  webhookPassword:
    type: secureString
resources:
  - name: incident webhook
    type: LibreDsc.Databricks/NotificationDestination
    properties:
      display_name: incident-webhook
      config:
        generic_webhook:
          url: https://incidents.example.com/hooks/databricks
          username: databricks
          password: "[parameters('webhookPassword')]"
```

Apply the document with [dsc config set][31].

## See also

- [SqlWarehouse][01]
- [WorkspaceSetting][02]

<!-- Link references -->
[01]: sql-warehouse.md
[02]: workspace-setting.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
