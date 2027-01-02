# dsc-databricks — AI Coding Agent Instructions

## Project Overview

This repository contains Microsoft DSC v3 resources for managing Databricks
workspace resources. The project builds a **single Go executable**
(`dsc-databricks`) that bundles all resources. The DSC protocol plumbing (CLI
dispatch, input parsing, output framing, schema generation, manifest
generation, exit codes, logging) is provided by the
[dsc-go-rdk](https://github.com/LibreDsc/dsc-go-rdk) library; this repo only
implements Databricks-specific resource handlers on top of the Databricks SDK
for Go.

**Module:** `github.com/LibreDsc/dsc-databricks`

**Key dependencies:**

- `github.com/LibreDsc/dsc-go-rdk` — the DSC resource development kit
  (package name `dsc`, imported as `dsc "github.com/LibreDsc/dsc-go-rdk"`)
- `github.com/databricks/sdk-go/<api>` — the modular Databricks SDK for Go
  (one Go module per API, e.g. `clusters/v2`, `scim/v1`, `uc/catalogs/v1`)
  plus the shared `core`, `auth`, and `options` modules for API errors,
  credentials, and client options. See "Modular SDK conventions" below.

**Layout:**

```text
cmd/
└── main.go                     # NewManager + RegisterAll + Main
internal/
├── build/                      # Version, stamped at release through -ldflags
└── resources/                  # All handlers (package resources)
    ├── doc.go                  # Package documentation
    ├── register.go             # RegisterAll(m) — the registration point
    ├── clients.go              # workspaceClient(ctx, api.NewClient) / accountClient / isNotFound
    ├── state_helpers.go        # existenceDiff / whatIfDelete / joinNonEmpty
    ├── exitcodes.go            # databricksExitCodes() — exit codes 10-16
    ├── version.go              # resourceVersion() — follows the release version
    ├── ptr.go, iter.go         # optional/deref pointer helpers, collectAll/firstOf iterator helpers
    ├── rawclient.go            # raw REST calls for endpoints without an SDK module (workspace-conf)
    ├── wait.go                 # pollUntil for waits the SDK has no generated waiter for
    ├── validate.go             # requireFields / requireAtLeastOne
    ├── messages.go             # Msg* log format constants (catalog keys)
    ├── i18n.go                 # localization printer + log wrappers
    ├── iam_helpers.go          # UserComplexValue, SCIM helpers
    └── <resource>.go           # One file per resource (secret.go holds 3)
tests/                          # Pester E2E suites (one per resource)
tools/Initialize-DatabricksTests.ps1
build.ps1                       # Build + manifest generation into output/
```

**Available resources** (all prefixed `LibreDsc.Databricks/`, PascalCase
after the slash): User, AccountUser, Group, AccountGroup, ServicePrincipal,
Catalog, Schema, Volume, StorageCredential, ServiceCredential,
ExternalLocation, Connection, Grant, Cluster, ClusterPolicy,
ClusterPolicyPermission, Repo, Secret, SecretScope, SecretAcl, SqlWarehouse,
SqlWarehousePermission, WorkspaceConf, WorkspaceSetting, AccountSetting,
WorkspaceAssignment, InstancePool, GlobalInitScript, AccountServicePrincipal,
GitCredential, WorkspaceBinding, NotificationDestination, IpAccessList,
Permission. ClusterPolicyPermission and SqlWarehousePermission are deprecated
in favor of Permission, which looks up `object_name` for the object types in
`permissionNameLookups` (`permission.go`).

## Architecture

### Hosting model

`cmd/main.go` creates a multi-resource host and delegates everything to the
rdk:

```go
func main() {
    newManager().Main()
}

func newManager() *dsc.Manager {
    m := dsc.NewManager("dsc-databricks",
        dsc.WithDescription("Microsoft DSC v3 resources for Databricks"))
    resources.RegisterAll(m)
    return m
}
```

Do not add `dsc.WithAuthor`: DSC engines before 3.4.0-preview.5 do not know
the `author` manifest field and skip every manifest that has it.
`cmd/main_test.go` guards the allowed manifest fields.

The rdk provides the full CLI surface:

```bash
dsc-databricks get|set|test|delete|export --resource <type> [--input <json>]
dsc-databricks set|delete --resource <type> --what-if [--input <json>]
dsc-databricks schema   --resource <type>
dsc-databricks manifest [--resource <type>] [--out-dir <dir>] [--list-name <name>]
```

The generated manifests declare `input: stdin`: the engine writes the
instance JSON to the command's stdin, never to its command line. Arguments
are visible in the process list, which would leak secrets, and Windows caps a
command line at about 32 KB, which a Base64 init script exceeds. `--input`/
`-i` remains for manual calls. Results are compact JSON lines on stdout;
diagnostics go to stderr. Every resource implements `WhatIfSettable` and
`WhatIfDeletable`, so `set --what-if` and `delete --what-if` return native
predictions (see the What-if section below).

### Capability model

The rdk detects capabilities by **interface assertion on the handler**,
generic over the resource's state struct `T`:

```go
type Gettable[T any] interface {
    Get(ctx context.Context, instance T) (T, error) // REQUIRED
}
type Settable[T any] interface {
    Set(ctx context.Context, desired T) (T, error)
}
type Testable[T any] interface {
    Test(ctx context.Context, desired T) (TestResult[T], error)
}
type Deletable[T any] interface {
    Delete(ctx context.Context, instance T) error
}
type Exportable[T any] interface {
    Export(ctx context.Context, filter T) ([]T, error)
}
type WhatIfSettable[T any] interface {
    Settable[T]
    SetWhatIf(ctx context.Context, desired T) (T, error)
}
type WhatIfDeletable[T any] interface {
    Deletable[T]
    DeleteWhatIf(ctx context.Context, instance T) ([]string, error)
}

// Optional, implemented on the state type (value receiver):
type ExportNamer interface {
    ExportName() string
}
```

Whatever a handler implements is what its manifest advertises — there is no
separate capability configuration. Every resource in this repo implements
Get, Set, SetWhatIf, Delete, DeleteWhatIf, and Export; only some implement
Test (see below).

**Method contracts:**

- **Get** — When the Databricks API says the instance does not exist, return
  the identifying input with `_exist: false` and a `nil` error via
  `dsc.NotFound(...)`. Decide that with `isNotFound(err)` and nothing else.
  Every other failure (no credentials, 401, 403, 429, 5xx, a network error)
  says nothing about whether the instance exists and MUST be returned as an
  error. Never report a failed lookup as not found: Delete, Test, and the
  engine all trust `_exist: false`.
- **Set** — Create or update toward the desired state, then **end with
  `return h.Get(ctx, desired)`** so the after-state is fresh from the API.
  The rdk captures the before-state itself (via Get) and computes
  `changedProperties` — do not compute diffs in Set. Do NOT check `_exist`
  in Set; the DSC engine routes `_exist: false` to Delete.
- **Test** — Only for resources that need custom comparison semantics (see
  below). Settle `_exist` with `existenceDiff` first, then return
  `dsc.TestResult[T]{ActualState, DifferingProperties}`; `inDesiredState` is
  derived by the rdk from an empty diff. A resource with a custom Test sets
  `TestReturn: dsc.TestReturnStateAndDiff`, because the engine recomputes the
  differing properties itself for a test that returns only the state.
- **Delete** — Deleting an instance that does not exist MUST return `nil`
  (log it, don't error). Validate identifying fields first. A lookup that
  fails is an error, not an absent instance.
- **DeleteWhatIf** — Validate like Delete, look the instance up, and return
  `whatIfDelete(current.ShouldExist(), "<Kind>", "<key>")`: one message when
  the delete would remove something, none when it would be a no-op. The
  messages are the only thing the engine reports for a native delete what-if
  (it does not compare states), so never return an empty result for an
  instance that exists. No mutating SDK call.
- **Export** — Enumerate all instances, calling `SetExist(true)` on each
  returned state. A failing top-level listing is an error. For a follow-up
  call that enriches one listed item, skip the item silently when
  `isNotFound` (it was deleted meanwhile) and otherwise
  `logWarnf(MsgExportSkipped, ...)` and continue. The config declares who
  applies an export filter (`ExportFilter`, see Resource Configuration), and
  the state type names exported instances through `ExportName()`.
- **SetWhatIf** — Return the exact state Set would produce WITHOUT calling
  any mutating SDK method. Validate like Set, Get the current state, then
  project (see the What-if section). Every resource in this repo implements
  it.

## State Structs

Each resource defines **one** state struct that serves as input, output, AND
schema source:

```go
type SecretScopeState struct {
    dsc.ExistProperty
    Scope       string `json:"scope" description:"A unique name to identify the scope."`
    BackendType string `json:"backend_type,omitempty" dsc:"readOnly" description:"The backend type the scope was created with (read-only)."`
}

// ExportName names an exported scope after the scope itself.
func (s SecretScopeState) ExportName() string { return s.Scope }
```

**Rules:**

- Embed `dsc.ExistProperty` (provides `Exist *bool` serialized as `_exist`,
  plus `ShouldExist()` and `SetExist(bool)`). The generated schema gets an
  `_exist` boolean with `default: true` automatically.
- JSON tags use snake_case matching the Databricks SDK field names.
- Property descriptions live in `description:"..."` struct tags (preferred)
  or `SchemaOptions.Descriptions` for cases a tag can't express.
- **Required-field rule:** a field is schema-required when it has a named
  json tag, is NOT `omitempty`, and is NOT a pointer. Keep identifying fields
  (e.g. `scope`, `user_name`) non-omitempty; everything else gets
  `,omitempty`.
- The `dsc:"..."` tag takes a comma-separated list of options: `required` /
  `optional` override the required-field rule; `readOnly`, `writeOnly`, and
  `openEnum` annotate the schema (`dsc:"optional,readOnly"`).
- Read-only/computed fields (e.g. cluster `state`, warehouse `num_clusters`,
  setting `etag`) stay in the struct with `,omitempty`, a description ending
  in `(read-only)`, and `dsc:"readOnly"`. A property that is also a lookup
  input (an ID you can get by) is not read-only.
- **Secrets are `dsc.SecureString`**, never `string`: tokens, passwords,
  client secrets, secret values, webhook URLs. The type accepts a plain
  string or the engine's `{"secureString": "..."}` wrapper (what a
  `secureString` parameter or `secret()` produces), marks the property
  `writeOnly` in the schema, and is redacted by the engine in results. Read
  it with `.Value()`, never log it, keep `,omitempty`, never populate it in
  Get, and keep it out of what-if projections.
- Do NOT put `dsc:"writeOnly"` on a write-only property that is not a secret
  (for example `skip_validation`). The engine treats write-only input as
  sensitive and then hides every message the resource writes for that call.
- **Enums are open.** `enum:"a,b,c"` always comes with `dsc:"openEnum"`, and
  nested enums (inside array items) use `SchemaOptions.Overrides` with the
  `setNestedEnum` helper, which emits the open form. The engine validates
  every get, set, test, and export OUTPUT against the schema, so a closed
  enum makes a whole export fail the day the service returns a new value.
  Keep the valid values in the description.
- Implement `ExportName() string` on the state type with a value receiver.
  It names the exported instance (the canonical `_name` property) instead of
  the engine's `<Type>-<index>`: a readable, stable name built from the
  identifying properties, names before opaque IDs (`joinNonEmpty` helps).
  The rdk makes repeated names unique.

### The `_exist` conventions (critical)

- **Every code path that returns a found instance calls
  `state.SetExist(true)` before returning** — Get, the tail Get inside Set,
  and each Export item. Because `Exist` is a pointer with `omitempty`,
  forgetting this silently drops `"_exist": true` from output, which breaks
  consumers and the Pester suites.
- Missing instances return
  `dsc.NotFound(instance, "<ResourceName>", "key=value")` — it sets
  `_exist: false` and returns `nil` error. Only for an instance the API says
  is missing (`isNotFound`); a failed lookup is an error.
- Use `state.ShouldExist()` (true when `_exist` is absent or true) to branch
  create-vs-update in Set.
- `dsc.CompareStates` / `dsc.CompareAllStates` **skip canonical
  (`_`-prefixed) properties** — `changedProperties` and rdk-computed diffs
  never contain `_exist`. A custom Test settles existence with
  `existenceDiff(desired.ShouldExist(), actual.ShouldExist())`, which
  handles all four combinations, including an instance declared
  `_exist: false` that is already absent (in the desired state).
- The rdk handles two more canonical properties by itself: it echoes an
  input `_metadata` back in get, test, and set output (the engine injects a
  configuration instance's `metadata:` block and reports drift when it does
  not come back), and it writes `_name` on export from `ExportName()`.

## Resource Configuration

Each resource file defines a config function and the handler:

```go
func secretScopeConfig() dsc.ResourceConfig {
    return dsc.ResourceConfig{
        Type:        "LibreDsc.Databricks/SecretScope",
        Version:     resourceVersion(),
        Description: "Manage Databricks secret scopes",
        Tags:        []string{"databricks", "secret", "scope", "workspace"},
        SetReturn:   dsc.SetReturnStateAndDiff,
        TestReturn:  dsc.TestReturnStateAndDiff, // only with a custom Test
        ExitCodes:   databricksExitCodes(),
        // Export lists every scope and ignores its filter argument, so the
        // engine filters the results.
        ExportFilter: dsc.ExportFilterEngine,
        SchemaOptions: dsc.SchemaOptions{
            SchemaDescription:         "Schema for managing Databricks secret scopes.",
            AllowAdditionalProperties: true,
        },
    }
}
```

**Repo conventions:**

- `Version: resourceVersion()` for every resource, extension, and action.
  It is the release version stamped into `internal/build.Version` through
  `-ldflags` (`0.0.0-dev` for an unstamped build). The engine selects
  resources by version (`requireVersion`, `--required-version`), so it
  follows the release instead of staying fixed.
- `SetReturn: dsc.SetReturnStateAndDiff` for every resource (manifest
  `set.return: "stateAndDiff"`).
- `TestReturn: dsc.TestReturnStateAndDiff` for every resource with a custom
  Test. With the default (`state`) the engine ignores the resource's
  differing list and recomputes it, which contradicts the resource's own
  `inDesiredState`.
- `ExitCodes: databricksExitCodes()` for every resource: codes 10-16 for
  Databricks API failures (see Validation and Errors).
- `ExportFilter` is always declared. `dsc.ExportFilterEngine` when Export
  ignores its filter argument (the usual case): the engine exports
  everything and applies the filter itself (AND across properties, strings
  case-insensitive with `*` wildcards). `dsc.ExportFilterNative` when Export
  really uses the filter (Permission, GitCredential); add `ExportSchema`
  only when that filter cannot satisfy the instance schema's required list.
- `DeprecationMessage` only on a resource that has a replacement. The engine
  (3.2 and later) prints it as a warning on every operation, so it names the
  replacement and how to fill it in. Pin it in `expectedDeprecations`
  (`register_test.go`) and add a *Deprecated* admonition and a migration
  section to the reference page. A deprecated resource stays registered.
- `SchemaOptions.AllowAdditionalProperties: true` for every resource — the
  rdk default emits `additionalProperties: false`, which we do not want.
- Never set `ResourceConfig.Schema` (the full-replacement escape hatch);
  always use the generated schema.
- Never set `SynthesizeTest` or `HandlesExist`. Never set
  `ImplementsPretest`, with one deliberate exception: **Secret**. Its value
  is write-only and the engine cannot compare a write-only value, so with
  the engine's pre-test an existing secret would never be written again.
  Declaring the pre-test as ours keeps "every set writes the secret".

### Registration

All resources register explicitly in `internal/resources/register.go` — no
`init()` magic:

```go
func RegisterAll(m *dsc.Manager) {
    dsc.MustRegister(m, dsc.MustResource[SecretScopeState](&SecretScopeHandler{}, secretScopeConfig()))
    // ... one line per resource ...
}
```

**Checklist for a new resource:** state struct (embed `ExistProperty`, tags,
`dsc.SecureString` for secrets, `ExportName()`) → handler struct with
capability methods (incl. `SetWhatIf` + projection helpers and
`DeleteWhatIf`) → `xConfig()` function (version, exit codes, export filter)
→ one `MustRegister` line in `register.go` → Pester suite in `tests/` (incl.
a WhatIf context) → unit tests for pure helpers and projections → reference
page in `docs/reference/resources/` (operations listed under `Type:` with
`{ .capabilities }`), listed under its group in the `mkdocs.yml` nav, the table
in `docs/reference/index.md`, and the same group on the home page
(`overrides/home.html`)
→ update `NEXT_CHANGELOG.md`.

## When to Implement `Testable`

**Default: do NOT implement Test.** With no `Testable` implementation the
manifest omits `test` and the DSC engine synthesizes it from Get. That is
what every resource not listed below relies on.

The engine's synthetic test already does more than a literal comparison:

- it only compares the properties present in the desired state;
- arrays match regardless of order (same length, each desired item found),
  and an object in an array matches when its desired properties match;
- nested objects are compared as subsets;
- properties the schema marks `writeOnly`, and secure values, are skipped;
- `_exist` defaults to `true` on both sides.

Strings are compared exactly and case-sensitively.

Implement `Testable` only when one of these applies:

- **Semantic equivalence** — property values need interpretation rather than
  literal comparison (e.g., `latest` → a resolved version, relative vs.
  absolute paths).
- **Threshold / range comparisons** — desired state expresses a
  minimum/maximum/range rather than an exact value.
- **Case-insensitive or culture-aware comparison** — the domain treats
  values as case-insensitive (DNS names, etc.).
- **Computed or derived properties** — actual state is normalized
  differently from the input representation.
- **Partial collection matching** — subset checking, wildcard matching, or
  ordering-matters semantics on arrays.
- **Performance** — Get is expensive and a dedicated test can determine
  compliance more cheaply.
- **Side-effect validation** — compliance depends on runtime checks beyond
  property comparison (health checks, expiry, etc.).

Resources with a custom Test: User, AccountUser, Group, AccountGroup
(members and roles compared as sets of their values), WorkspaceAssignment
(order-insensitive permission set), ServicePrincipal,
AccountServicePrincipal, Catalog, StorageCredential, ServiceCredential
(both: server-computed nested `credential_id` and the write-only
`client_secret`/`skip_validation` need normalization before comparison),
Grant (order-insensitive privilege set comparison), SecretScope, SecretAcl,
GitCredential (case-insensitive `git_provider`, write-only token),
NotificationDestination (write-only secrets), IpAccessList (`ip_addresses`
as a set).

A custom Test cannot detect a changed write-only secret, so those resources
do not send a secret again once the instance exists unless another property
differs. Secret is the exception (see Resource Configuration).

**Canonical Test pattern:**

```go
func (h *SecretScopeHandler) Test(ctx context.Context, desired SecretScopeState) (dsc.TestResult[SecretScopeState], error) {
    actual, err := h.Get(ctx, desired)
    if err != nil {
        return dsc.TestResult[SecretScopeState]{}, err
    }

    result := dsc.TestResult[SecretScopeState]{ActualState: actual}
    // CompareStates skips canonical properties; settle existence first.
    if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
        result.DifferingProperties = diff
        return result, nil
    }
    result.DifferingProperties = dsc.CompareStates(desired, actual)
    return result, nil
}
```

`existenceDiff` returns `decided == true` with the complete differing list
when existence alone settles the test: desired absent and actually absent is
in the desired state; a mismatch either way differs on `_exist`. Only when
the instance exists and should exist does the comparison continue.

`dsc.CompareStates(desired, actual)` compares only keys present in the
marshaled desired state (subset semantics — `,omitempty` fields the user
didn't set are excluded); `dsc.CompareAllStates` is the full symmetric diff.

## Handler Patterns

### Get

```go
func (h *SecretScopeHandler) Get(ctx context.Context, in SecretScopeState) (SecretScopeState, error) {
    if err := requireFields(field{"scope", in.Scope}); err != nil {
        return in, err
    }
    w, err := workspaceClient(ctx, secrets.NewClient)
    if err != nil {
        return in, err
    }
    logDebugf(MsgLookup, "SecretScope", "scope="+in.Scope)
    // The lookup lists every scope, so a failure here never means "this scope
    // does not exist": it is always an error.
    resp, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
    if err != nil {
        return in, fmt.Errorf("failed to list secret scopes: %w", err)
    }
    for i := range resp.Scopes {
        if deref(resp.Scopes[i].Name) == in.Scope {
            return secretScopeToState(&resp.Scopes[i]), nil // calls SetExist(true)
        }
    }
    logInfof(MsgNotFound, "SecretScope", "scope="+in.Scope)
    return dsc.NotFound(SecretScopeState{Scope: in.Scope}, "SecretScope", "scope="+in.Scope)
}
```

A lookup that gets one object directly classifies the error:

```go
c, err := w.GetCatalog(ctx, catalogs.GetCatalogRequest{NameArg: new(in.Name)})
if err != nil {
    if isNotFound(err) {
        logInfof(MsgNotFound, "Catalog", "name="+in.Name)
        return dsc.NotFound(CatalogState{Name: in.Name}, "Catalog", "name="+in.Name)
    }
    return in, err
}
```

`isNotFound` accepts a 404 and the few 400 answers whose message says the
object does not exist (clusters/get answers that way). Anything else is an
error, and the shared exit codes tell the user why (no credentials,
permission denied, rate limited, ...).

### Set

```go
func (h *SecretScopeHandler) Set(ctx context.Context, desired SecretScopeState) (SecretScopeState, error) {
    current, err := h.Get(ctx, desired)
    if err != nil {
        return desired, err
    }
    w, err := workspaceClient(ctx, secrets.NewClient)
    if err != nil {
        return desired, err
    }
    if !current.ShouldExist() {
        logInfof(MsgCreate, "SecretScope", "scope="+desired.Scope)
        if _, err := w.CreateScope(ctx, secrets.CreateScopeRequest{Scope: new(desired.Scope)}); err != nil {
            return desired, err
        }
    } else {
        logDebugf(MsgAlreadyExists, "SecretScope", "scope="+desired.Scope)
        // update mutable properties here when the API supports it
    }
    return h.Get(ctx, desired)
}
```

SDK request construction happens inside the handler (or in a pure
`buildXxxRequest(*State)` helper for complex resources like Cluster) — state
structs never unmarshal into SDK types directly.

### Delete

```go
func (h *SecretScopeHandler) Delete(ctx context.Context, in SecretScopeState) error {
    if err := requireFields(field{"scope", in.Scope}); err != nil {
        return err
    }
    current, err := h.Get(ctx, in)
    if err != nil {
        return err // a failed lookup is not an absent instance
    }
    if !current.ShouldExist() {
        return nil // deleting an absent instance succeeds
    }
    w, err := workspaceClient(ctx, secrets.NewClient)
    if err != nil {
        return err
    }
    logDebugf(MsgDelete, "SecretScope", "scope="+in.Scope)
    _, err = w.DeleteScope(ctx, secrets.DeleteScopeRequest{Scope: new(in.Scope)})
    return err
}
```

If a lookup is needed first and it misses, log and `return nil` — never
error on delete-absent.

### DeleteWhatIf

```go
func (h *SecretScopeHandler) DeleteWhatIf(ctx context.Context, in SecretScopeState) ([]string, error) {
    if err := requireFields(field{"scope", in.Scope}); err != nil {
        return nil, err
    }
    current, err := h.Get(ctx, in)
    if err != nil {
        return nil, err
    }
    return whatIfDelete(current.ShouldExist(), "SecretScope", "scope="+in.Scope), nil
}
```

`whatIfDelete` logs and returns `"SecretScope: would delete scope=demo"` for
an existing instance and nothing for an absent one. When Delete does more
than the input says (Grant revokes every privilege of the principal), say so
in the key. For settings-style resources whose Delete is a no-op, return no
messages.

### Export

```go
func (h *SecretScopeHandler) Export(ctx context.Context, _ SecretScopeState) ([]SecretScopeState, error) {
    w, err := workspaceClient(ctx, secrets.NewClient)
    if err != nil {
        return nil, err
    }
    logDebugf(MsgListAll, "SecretScope")
    resp, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
    if err != nil {
        return nil, err
    }
    var all []SecretScopeState
    for i := range resp.Scopes {
        all = append(all, secretScopeToState(&resp.Scopes[i])) // calls SetExist(true)
    }
    return all, nil
}
```

With `ExportFilter: dsc.ExportFilterEngine` the engine never passes input to
Export, so the filter argument is the zero value. An export that walks
several kinds of objects through several APIs (Grant, WorkspaceBinding)
warns and skips a kind it cannot list, and fails only when every kind fails.

## What-if (SetWhatIf and DeleteWhatIf)

Every resource implements `WhatIfSettable` and `WhatIfDeletable`. The rdk
advertises both by appending a `whatIfArg` (`{"whatIfArg": "--what-if"}`) to
the `set` and `delete` args instead of emitting a separate `whatIf` method —
this replaces the deprecated dedicated `whatIf` operation
([PowerShell/DSC#1361](https://github.com/PowerShell/DSC/issues/1361)) and
requires DSC v3.2 or later. `dsc resource list` reports the capabilities as
`setWhatIf` and `deleteWhatIf`.

The engine reaches them through `dsc config set -w`, `dsc resource set
--what-if`, and `dsc resource delete --what-if`:

- **Set:** the engine runs `set --what-if`, reads the simulated after-state
  from `set`'s declared return (`stateAndDiff`), and computes
  `changedProperties` via a before-Get + `CompareAllStates`.
- **Delete** (an instance with `_exist: false`): the engine runs
  `delete --what-if` and reports the messages the resource returns under
  `_metadata.whatIf`. It does not compare states, so a resource that returns
  no message for an existing instance would look like "no change".

Canonical SetWhatIf pattern:

```go
// SetWhatIf predicts the state Set would produce without creating the scope.
func (h *SecretScopeHandler) SetWhatIf(ctx context.Context, desired SecretScopeState) (SecretScopeState, error) {
    if err := requireFields(field{"scope", desired.Scope}); err != nil {
        return desired, err
    }
    current, err := h.Get(ctx, desired)
    if err != nil {
        return desired, err
    }
    if current.ShouldExist() {
        logDebugf(MsgAlreadyExists, "SecretScope", "scope="+desired.Scope)
        return current, nil
    }
    logInfof(MsgWhatIfCreate, "SecretScope", "scope="+desired.Scope)
    projected := SecretScopeState{Scope: desired.Scope, BackendType: "DATABRICKS"}
    projected.SetExist(true)
    return projected, nil
}
```

**Projection rules:**

- NEVER call a mutating SDK method — the only allowed API calls are
  read-only lookups (Get, GetByName).
- Validate the same fields as Set, including the create-branch required
  fields when the instance is absent, so what-if surfaces the same errors.
- Would-create: server-computed fields (ids, `state`, `head_commit_id`)
  stay **empty**; everything else comes from desired.
- Would-update: start from current (keeps ids and read-only fields like
  `state`, `etag`, `num_clusters`) and overlay exactly what Set's SDK
  request would send — non-zero desired values win because `optional()`
  turns zero values into nil pointers the SDK omits; always-sent fields
  built with `new(v)` (e.g. `active`, `auto_stop_mins`, `read_only`,
  `num_workers` outside autoscale) always come from desired.
- A projected state never carries a secret (`dsc.SecureString` fields stay
  empty), exactly like the state Set returns from Get.
- Extract the merge into pure `projectXCreate` / `projectXUpdate` helpers
  next to the request builders and unit-test them
  (`whatif_projection_test.go`); trivial resources build the literal inline.
- Log `MsgWhatIfCreate` / `MsgWhatIfUpdate` / `MsgWhatIfPut` at Info instead
  of the mutating message.
- Keep projections in sync with Set: whenever Set's request building
  changes, update the matching `projectX*` helper.

## Engine compatibility and the rdk

- The default manifests load on **DSC 3.2 and later**. Export filtering
  (`supportsFiltering`) takes effect on 3.3 and later and is ignored by 3.2.
- `build.ps1 -ManifestList` writes one `dsc-databricks.dsc.manifests.json`
  instead of one file per manifest.
- Things the engine does that shape the code here: it validates input AND
  every output against the instance schema; it starts the binary three times
  (test, get, set)
  for each instance of a `dsc config set`; it skips Set when the test
  says the instance is in the desired state; it hides the resource's own
  messages when the input carries a write-only value, leaving the exit code
  description as the only detail.
- Working on the rdk and this repo together: `go.work` (git-ignored) at the
  repository root with `use ( . ../dsc-go-rdk )` builds against the local
  checkout. CI builds against the version in `go.mod`, so an rdk change must
  be released and `go.mod` bumped before code that needs it can merge.

## Localization

All log messages route through a `golang.org/x/text` message printer defined
in `internal/resources/i18n.go`:

- The `Msg*` constants in `messages.go` double as catalog keys (the key IS
  the canonical English format string), so untranslated languages fall back
  to readable English.
- The language is resolved once at startup from `DSC_DATABRICKS_LANG`, then
  `LC_ALL`, then `LANG` (POSIX values like `en_US.UTF-8` are normalized),
  defaulting to English. `supportedLanguages` lists the shipped catalogs —
  currently English only.
- Call sites use the localized wrappers, never `dsc.Logger.*f` directly:
  `logDebugf(MsgLookup, "Catalog", "name="+in.Name)`,
  `logInfof(MsgCreate, ...)`, `logDebug(MsgCreatingWorkspaceClient)`.
- Adding a message: add the constant to `messages.go` AND register it in
  `localizedMessages` in `i18n.go` (the `TestCatalogCompleteness` unit test
  enforces this).
- Adding a language: append its tag to `supportedLanguages` and register a
  translation for every key via `message.SetString(tag, key, translation)`
  in `newPrinter`. No call-site changes are needed.

## Validation and Errors

Validate identifying fields at the top of Get/Set/Delete using the helpers
in `internal/resources/validate.go`:

```go
if err := requireFields(field{"scope", in.Scope}, field{"key", in.Key}); err != nil { ... }
if err := requireAtLeastOne("string_value or bytes_value", in.StringValue, in.BytesValue); err != nil { ... }
```

Both return `dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, ...)`. For other
typed failures use `dsc.NewExitCodeError(f)`; `*dsc.NotFoundError` maps to
exit code 6 automatically.

| Code | Constant | Description |
| --- | --- | --- |
| 0 | `dsc.ExitSuccess` | Success |
| 1 | `dsc.ExitError` | General error |
| 2 | `dsc.ExitResourceError` | Resource raised an error |
| 3 | `dsc.ExitJSONError` | JSON serialization error |
| 4 | `dsc.ExitInvalidInput` | Invalid input |
| 5 | `dsc.ExitSchemaValidation` | Schema validation error |
| 6 | `dsc.ExitNotFound` | Resource not found |
| 10 | `exitAuthentication` | Authentication failed or no credentials configured |
| 11 | `exitPermissionDenied` | API denied permission (403) |
| 12 | `exitConflict` | Object exists or conflicting state (409) |
| 13 | `exitBadRequest` | API rejected the request (other 4xx) |
| 14 | `exitRateLimited` | API rate limit reached (429) |
| 15 | `exitServerError` | API unavailable or server error (5xx) |
| 16 | `exitAPINotFound` | API did not find an object the request depends on (404) |

Codes 10-16 come from `databricksExitCodes()` in `exitcodes.go`; handlers
just return the SDK error. The engine prints the description, and it is the
only detail it shows when the input carries a secret.

## Logging

All diagnostics go through the localized wrappers in `i18n.go` (`logDebug`,
`logDebugf`, `logInfof`), which render via the message printer and emit
through the rdk's `dsc.Logger` — JSON lines on stderr (`{"info": "..."}`
etc.), level controlled by `DSC_TRACE_LEVEL`
(OFF/ERROR/WARN/INFO/DEBUG/TRACE, default WARN). Never write diagnostics to
stdout; stdout is reserved for JSON results.

Message format strings are centralized in `internal/resources/messages.go`
(`MsgLookup`, `MsgNotFound`, `MsgCreate`, `MsgUpdate`, `MsgDelete`,
`MsgPut`, `MsgListAll`, `MsgAlreadyExists`, `MsgWhatIf*`, ...). Conventions:
`logDebugf` for lookups/deletes/listings, `logInfof` for
creates/updates/not-found and what-if predictions.

## Authentication

Handled entirely by the Databricks SDK — no custom auth logic. Credentials
come from env vars (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, ...),
`.databrickscfg`, or provider-specific methods (the `auth` module's default
credential chain: PAT → OAuth M2M → Databricks CLI → OIDC). Use the generic
helpers in `internal/resources/clients.go`, passing the API module's
`NewClient`:

```go
w, err := workspaceClient(ctx, clusters.NewClient) // *clusters.Client
a, err := accountClient(ctx, scim.NewClient)       // honors DATABRICKS_ACCOUNT_HOST; account ID from DATABRICKS_ACCOUNT_ID or the profile
```

Endpoints the modular SDK does not cover yet (only `/api/2.0/workspace-conf`
today) go through `newRawWorkspaceClient()` in `rawclient.go`, which
resolves the host and credentials through the same profile/env chain.

The `context.Context` given to handler methods flows into every SDK call.

### Modular SDK conventions

The modular SDK (`github.com/databricks/sdk-go`) differs from the old
monolithic `databricks-sdk-go` in ways every handler relies on:

- **One client per API module.** There is no `WorkspaceClient` with
  service fields; a resource that needs several APIs creates several
  clients (Repo uses `repos` + `workspacefiles`, SqlWarehousePermission uses
  `warehouses` + `accessmanagement`, Grant's export uses five). Import
  paths are versioned (`clusters/v2`, `settings/v2`, `scim/v1`,
  `uc/catalogs/v1`, ...); alias `uc/credentials/v1` as `uccredentials`.
- **Pointer fields instead of `ForceSendFields`.** Optional request fields
  are pointers: nil is omitted, non-nil is always sent. Use `optional(v)`
  (nil when zero — the old omit-empty behavior) or `new(v)` (always sent —
  the old `ForceSendFields`), and read responses with `deref(p)`. Enum
  fields stay plain string types (`""` is omitted). Keep the `projectX*`
  helpers in sync with which of the two a request builder uses.
- **Oneofs are pointer wrappers.** Mutually exclusive fields (cluster size,
  credential block, secret value, setting value, permission principal) are
  set with `req.Size = &clusters.CreateClusterRequest_Size_NumWorkers{...}`
  and read with a type switch over the `*Xxx_Field_Variant` wrapper types.
- **No `GetByName`/`ListAll` helpers.** Lookups take a request struct
  (`GetCatalog(ctx, catalogs.GetCatalogRequest{NameArg: new(name)})`); name
  lookups iterate `ListXxxIter` (see `findClusterByName`). Paginated lists
  are range-over-func iterators — drain them with
  `collectAll(w.ListUsersIter(ctx, req))` or `firstOf(...)`; non-paginated
  lists return a response struct with a slice.
- **Long-running operations return waiters.** `wait.Wait(ctx,
  lro.WithTimeout(...))` replaces `wait.Get()`; always pass a timeout.
- **Errors.** `isNotFound(err)` replaces `apierr.IsMissing`. It checks the
  canonical code AND the HTTP status because `codes.FromString` only maps
  canonical names — a 404 with `RESOURCE_DOES_NOT_EXIST` comes back as
  `codes.Unknown`.
- **Generated code is read-only.** Never patch the module cache; when an
  API has no module yet (workspace-conf), use `rawWorkspaceClient`.

## Build

```powershell
.\build.ps1        # go build → output/, then manifest generation
```

Manifest generation runs `dsc-databricks manifest --out-dir output/`,
producing one `libredsc.databricks.<name>.dsc.resource.json` per resource.
The DSC engine discovers them via `DSC_RESOURCE_PATH=output`.

## Testing

### Go unit tests

Live next to the code (`internal/resources/*_test.go`). Test **pure logic
only** — no live SDK calls, no client mocking:

- Request builders (`buildCreateRequest` / `buildEditRequest` field mapping)
- State conversion and SCIM complex-value helpers
- Validation helpers (exit-code behavior)
- Principal matching / key computation
- Projection helpers (`projectXCreate`/`projectXUpdate` overlay semantics —
  see `whatif_projection_test.go`)
- Localization (`i18n_test.go`: language resolution, catalog completeness)
- `register_test.go` — the parity net: `RegisterAll` into a Manager, then
  assert resource count, manifest methods and returns per resource
  (including a `whatIfArg` (`--what-if`) entry on every resource's `set`
  method rather than a deprecated dedicated `whatIf` method), and schema
  invariants (`_exist` default true, expected
  `required` lists, no `additionalProperties: false`).

Use table-driven tests. Run with `go test ./...`.

### E2E tests (Pester)

E2E suites live in `tests/` (Pester v5+), one file per resource, and drive
the real `dsc` CLI against a live workspace.

**Prerequisites:** PowerShell 7+ with Pester, a built binary in `output/`,
and `DATABRICKS_HOST` + `DATABRICKS_TOKEN`. When anything is missing the
suite is **skipped**, not failed.

```powershell
Invoke-Pester -Path ./tests -Output Detailed          # all
Invoke-Pester -Path ./tests/User.Tests.ps1            # one resource
```

Every test file dot-sources `tools/Initialize-DatabricksTests.ps1` in
**both** `BeforeDiscovery` and `BeforeAll`:

```powershell
BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
}

Describe 'Resource' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) { $env:DSC_RESOURCE_PATH = $outputDir }
    }
}
```

The WhatIf context also calls `dsc resource delete --what-if` on the
suite's fixture, asserts `_metadata.whatIf` holds one message, and proves the
fixture still exists. The Test context includes an absent instance declared
with `_exist = $false`, which must report `inDesiredState` true.

`Initialize-DatabricksTests.ps1` also provides unique-name generators
(`New-TestScopeName`, `New-TestUserName`, `New-TestClusterName`, ...) — add
one there when a new resource needs one.

**Unity Catalog object suites** (Schema, Volume, Table, ...) share a
provisioned parent fixture instead of assuming one exists. Gate discovery on
`Test-UnityCatalogAvailable` (checks the workspace has a metastore attached
— attaching one needs an account admin and is never automated; suites skip
when it returns `$false`):

```powershell
BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
    $script:unityCatalogAvailable = $script:databricksAvailable -and (Test-UnityCatalogAvailable)
}
```

Then tear up/down the fixture catalog + schema via the raw REST API (never
via the resources under test): `New-UnityCatalogTestEnvironment` in
`BeforeAll` returns `@{ CatalogName; SchemaName; SchemaFullName }` (or
`$null` — skip), and `Remove-UnityCatalogTestEnvironment` in `AfterAll`
force-deletes the catalog, cascading over everything the suite created
inside it. Managed data lands in the metastore's default managed storage;
for metastores without one, set `DATABRICKS_CATALOG_STORAGE_LOCATION` and a
per-catalog subdirectory is appended (managed locations must not overlap).

**UC storage fixture chain.** Suites that need catalogs with managed
storage (Schema, Volume, Grant) gate on
`Test-UnityCatalogManagedStorageAvailable` instead: it passes when the
metastore has default storage OR both `DATABRICKS_CATALOG_STORAGE_LOCATION`
and `DATABRICKS_ACCESS_CONNECTOR_ID` are set, in which case
`Initialize-UnityCatalogStorage` (called automatically by
`New-UnityCatalogTestEnvironment`) idempotently provisions the persistent
metastore-scoped fixtures `dsc-ci-storage-credential` +
`dsc-ci-managed-location` — these survive ephemeral CI workspaces and are
never deleted by suites. The chain: access connector (Azure, from
build.ps1's bootstrap) → storage credential → external location → catalog
`storage_root` → schema → managed volume. The StorageCredential and
ServiceCredential suites gate on `DATABRICKS_ACCESS_CONNECTOR_ID`; the
ExternalLocation suite additionally needs `DATABRICKS_EXTERNAL_LOCATION_URL`
(a container NOT covered by any existing external location — UC rejects
overlapping locations) and creates its own storage credential fixture via
REST. The Grant suite uses `Get-DatabricksCurrentUserName` (SCIM `/Me`) as
its principal. build.ps1's CI bootstrap provisions the storage account (two
containers: `managed`, `external`), the access connector, and the role
assignment, exporting all three env vars; killed runs may orphan uniquely
named `dsc_test_*`/`dsc-test-*` objects in the metastore.

**Context order per Describe:** Discovery (`dsc resource list`,
capabilities incl. `setWhatIf`) → Schema Validation (`_exist` present,
`default: true`) → Get (missing → `_exist=false`) → Set–Create →
Set–Update → Test → WhatIf → Export → Delete → Idempotency.

**WhatIf contexts** use the `Invoke-DscWhatIf` helper in
`tools/Initialize-DatabricksTests.ps1` — it wraps the instance in a config
document and pipes it to `dsc config set -w -f -` (the engine has no
`dsc resource set --what-if`). Assert
`metadata.'Microsoft.DSC'.executionType -eq 'whatIf'` and the predicted
`results[0].result.afterState`, then prove nothing changed with a follow-up
`dsc resource get`. Would-create predictions use a fresh unique name (zero
cost, no cleanup); would-update predictions target the suite's existing
fixture.

**Assertion caveats:**

- `changedProperties` NEVER contains `_exist` (canonical properties are
  skipped by the rdk diff) — assert on a real property or
  `-Not -BeNullOrEmpty` instead.
- `actualState._exist` / `afterState._exist` assertions work because
  handlers always `SetExist(true)` on found instances.

**Cleanup rules:** `AfterAll` deletes everything the suite created, wrapped
in try/catch so cleanup failures never mask results; dependent resources
(Secret, SecretAcl) create a dedicated scope in `BeforeAll`; use the
unique-name generators to avoid collisions.

## Common Pitfalls

- **Reporting a failed lookup as not found** — only `isNotFound(err)` means
  `_exist: false`; every other error is returned. Delete trusts Get.
- **Ignoring desired `_exist` in a custom Test** — use `existenceDiff`.
- **A custom Test without `TestReturn: dsc.TestReturnStateAndDiff`** — the
  engine then recomputes the differing properties itself.
- **A secret typed `string`** — use `dsc.SecureString`; and never put
  `dsc:"writeOnly"` on a non-secret.
- **A closed enum** — the engine validates output too; add `dsc:"openEnum"`.
- **`DeleteWhatIf` returning no message for an existing instance** — the
  engine then reports "no change".
- **A hard-coded version** — use `resourceVersion()`.

- **Forgetting `SetExist(true)`** on found/exported states — `_exist`
  silently disappears from output (pointer + omitempty).
- **Returning errors for not-found in Get** — always `dsc.NotFound(...)`
  (nil error).
- **Erroring on delete-absent** — Delete must return nil when the instance
  is already gone.
- **Checking `_exist` in Set** — the DSC engine routes `_exist: false` to
  Delete; Set only creates/updates.
- **omitempty ↔ required coupling** — removing `,omitempty` from a field
  makes it schema-required; adding it makes it optional. Use
  `dsc:"required"`/`dsc:"optional"` to decouple when needed.
- **Expecting `_exist` in diffs** — `CompareStates`/`CompareAllStates` skip
  `_`-prefixed keys.
- **Writing to stdout** — diagnostics go through `dsc.Logger` (stderr) only.
- **Forgetting registration** — a new resource needs its `MustRegister` line
  in `register.go`.
- **Forgetting `AllowAdditionalProperties: true`** — the rdk default emits
  `additionalProperties: false`.
- **Mutating inside `SetWhatIf`** — the what-if contract is read-only;
  only lookups are allowed.
- **Projection drift** — when Set's request building changes, the matching
  `projectXCreate`/`projectXUpdate` helper must change with it.
- **Calling `dsc.Logger.*f` directly** — always use the localized wrappers
  (`logDebugf`/`logInfof`/`logDebug`), and register new `Msg*` constants in
  `localizedMessages`.
- **Wrong changelog entries** — `NEXT_CHANGELOG.md` is only for changes to
  what users install (the executable, manifests, or packages). Documentation,
  test, and CI changes stay out: any entry there is enough to cut a release,
  and the site publishes from `main` without one. No workflow checks for a
  missing entry; changelog-guard only blocks direct edits to `CHANGELOG.md`.
- **Using `optional()` for a field that must always be sent** — a false
  boolean or zero integer built with `optional()` is silently dropped from
  the request; use `new(v)` (see `read_only`, `auto_stop_mins`, `active`).
- **Comparing enum fields to generated constants that don't exist** — the
  generated enums are plain string types and may lack values the API
  accepts (there is no `PermissionLevel_CanManage`); cast the string.
