---
icon: lucide/terminal
---

# Command line

The resources are operated in two ways: through the Microsoft DSC engine
(`dsc`), which is the primary interface, or by invoking the
`dsc-databricks` binary directly.

## DSC engine commands

The DSC engine discovers the resources through `DSC_RESOURCE_PATH`. Its
commands, with their syntax and options, are documented in the official
[DSC command line reference][10]. These commands operate on individual
resource instances:

- [dsc resource list][20]
- [dsc resource schema][21]
- [dsc resource get][22]
- [dsc resource set][23]
- [dsc resource test][24]
- [dsc resource delete][25]
- [dsc resource export][26]

Configuration documents apply multiple resource instances in one operation:

- [dsc config set][31]
- [dsc config export][32]

The `-w` (`--what-if`) flag performs a what-if prediction without changing
anything. It requires DSC v3.2 or later and is available on
[dsc config set][31], [dsc resource set][23] and [dsc resource delete][25].
Every resource predicts both its set and its delete natively.

[dsc resource export][26] accepts an instance as a filter. For most
resources the engine applies the filter to the exported instances (DSC v3.3
or later): properties combine with AND, and strings compare
case-insensitively with `*` wildcards. The resource pages say where a
resource filters itself instead.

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
[10]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/index.md
[20]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/list.md
[21]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/schema.md
[22]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/get.md
[23]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/set.md
[24]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/test.md
[25]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/delete.md
[26]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/resource/export.md
[31]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/set.md
[32]: https://github.com/PowerShell/DSC/blob/main/docs/reference/cli/config/export.md
