package resources

// Log message format strings.
// Each constant doubles as a localization catalog key (see i18n.go): the
// constant value is the canonical English format string, and translations are
// registered against it per language. Every new constant must also be added
// to localizedMessages in i18n.go.

// Resource-level messages used across all resource handlers.
const (
	MsgLookup        = "%s: looking up by %s"
	MsgNotFound      = "%s: not found by %s"
	MsgUpdate        = "%s: updating %s"
	MsgCreate        = "%s: creating %s"
	MsgDelete        = "%s: deleting %s"
	MsgListAll       = "%s: listing all"
	MsgAlreadyExists = "%s: %s already exists"
	MsgPut           = "%s: setting %s"
	MsgSkipping      = "%s: skipping %s: %s"
	MsgSettingUnset  = "%s: %s has never been written; using its server-side default"
	MsgReadLagging   = "%s: reads of %s still return the previous value; reporting the value that was written"
)

// Messages for a write that a lookup by name cannot confirm yet.
const (
	MsgNameLookupLagging = "%s: written, but a lookup by %s does not find it yet"
	MsgNameLookupFailed  = "%s: written, but the lookup by %s that confirms it failed: %s"
)

// What-if messages: emitted by SetWhatIf instead of the mutating message.
const (
	MsgWhatIfCreate = "%s: would create %s"
	MsgWhatIfUpdate = "%s: would update %s"
	MsgWhatIfPut    = "%s: would set %s"
)

// What-if messages for delete: MsgWhatIfDelete is both logged and returned
// to the engine as the prediction of a native delete what-if.
const (
	MsgWhatIfDelete       = "%s: would delete %s"
	MsgWhatIfDeleteAbsent = "%s: %s does not exist; nothing to delete"
)

// Export messages.
const (
	MsgExportSkipped = "%s: skipped %s during export: %s"
)

// Action messages.
const (
	MsgAction       = "%s: %s"
	MsgWhatIfAction = "%s: would %s"
)

// Client initialization messages.
const (
	MsgCreatingWorkspaceClient = "Creating Databricks workspace client"
	MsgCreatingAccountClient   = "Creating Databricks account client"
)
