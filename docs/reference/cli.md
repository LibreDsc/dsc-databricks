# Command line

The resources are operated in two ways: through the Microsoft DSC engine
(`dsc`), which is the primary interface, or by invoking the
`dsc-databricks` binary directly.

## DSC engine commands

The DSC engine discovers the resources through `DSC_RESOURCE_PATH`. The
following commands operate on individual resource instances:

```text
dsc resource list [LibreDsc.Databricks/*]
dsc resource schema -r <type>
dsc resource get    -r <type> --input <json>
dsc resource set    -r <type> --input <json> [--what-if]
dsc resource test   -r <type> --input <json>
dsc resource delete -r <type> --input <json> [--what-if]
dsc resource export -r <type> [--input <json>]
```

Configuration documents apply multiple resource instances in one operation:

```text
dsc config set -f <file>
dsc config set -w -f <file>
dsc config export -f <file>
```

The `-w` (`--what-if`) flag performs a what-if prediction without changing
anything. It requires DSC v3.2 or later and is available on `dsc config set`,
`dsc resource set` and `dsc resource delete`. Every resource predicts both
its set and its delete natively.

`dsc resource export` accepts an instance as a filter. For most resources
the engine applies the filter to the exported instances (DSC v3.3 or later):
properties combine with AND, and strings compare case-insensitively with `*`
wildcards. The resource pages say where a resource filters itself instead.

## dsc-databricks commands

The binary exposes the same operations without the engine:

```text
dsc-databricks get|set|test|delete|export --resource <type> [--input <json>]
dsc-databricks set|delete --resource <type> --what-if [--input <json>]
dsc-databricks schema   --resource <type>
dsc-databricks manifest [--resource <type>] [--out-dir <dir>] [--list-name <name>]
```

`manifest` regenerates the manifest files the DSC engine uses for discovery:
one file per resource, or a single manifest list with `--list-name`.

## Input and output

The DSC engine passes the instance to the binary over stdin, so property
values, including secrets, never appear on the process command line and are
not limited by its length. When you call the binary yourself, input is
accepted through `--input` (or `-i`) as a JSON string, or piped through
stdin. Results are emitted as compact JSON lines on stdout. Diagnostics are
emitted as JSON lines on stderr; the level is controlled by the
`DSC_TRACE_LEVEL` environment variable.

## See also

- [Environment variables][01]
- [Exit codes][02]
- [Resources][03]

<!-- Link references -->
[01]: environment-variables.md
[02]: exit-codes.md
[03]: index.md
