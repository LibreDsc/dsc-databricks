package resources

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// workspaceConfPath is the workspace configuration endpoint. The modular SDK
// has no module for it yet, so the resource calls it directly through
// rawWorkspaceClient.
const workspaceConfPath = "/api/2.0/workspace-conf"

// WorkspaceConfState represents the state of a single workspace conf key.
type WorkspaceConfState struct {
	dsc.ExistProperty
	Key   string `json:"key" description:"Configuration key name. Common keys include: enableTokensConfig (enable/disable personal access tokens), maxTokenLifetimeDays (maximum PAT lifetime in days), enableIpAccessLists (enable IP access lists), enableDeprecatedClusterNamedInitScripts, enableDeprecatedGlobalInitScripts, enableDbfsFileBrowser (DBFS file browser in UI), enableWebTerminal (web terminal on clusters), enableWorkspaceFilesystem (workspace filesystem)."`
	Value string `json:"value,omitempty" description:"The configuration value. Boolean keys accept 'true' or 'false'. Integer keys like maxTokenLifetimeDays accept numeric strings."`
}

// ExportName names an exported configuration key after the key itself.
func (s WorkspaceConfState) ExportName() string {
	return s.Key
}

func workspaceConfConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/WorkspaceConf",
		Version:     resourceVersion(),
		Description: "Manage Databricks workspace configuration (advanced settings).",
		Tags:        []string{"databricks", "workspace", "configuration", "advanced"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export reads the well-known keys and ignores its filter argument, so
		// the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks workspace configuration keys.",
			AllowAdditionalProperties: true,
		},
	}
}

// WorkspaceConfHandler handles WorkspaceConf resource operations.
type WorkspaceConfHandler struct{}

// knownKeys lists the well-known workspace configuration keys used by Export.
// The WorkspaceConf API does not expose a list endpoint, so we maintain a
// static set of commonly documented keys.
var knownKeys = []string{
	"enableTokensConfig",
	"maxTokenLifetimeDays",
	"enableIpAccessLists",
	"enableDeprecatedClusterNamedInitScripts",
	"enableDeprecatedGlobalInitScripts",
	"enableDbfsFileBrowser",
	"enableWebTerminal",
	"enableWorkspaceFilesystem",
}

// getWorkspaceConf reads the given keys (GET /workspace-conf?keys=a,b).
func getWorkspaceConf(ctx context.Context, c *rawWorkspaceClient, keys []string) (map[string]string, error) {
	var result map[string]string
	query := url.Values{"keys": {strings.Join(keys, ",")}}
	if err := c.do(ctx, http.MethodGet, workspaceConfPath, query, nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

func (h *WorkspaceConfHandler) Get(ctx context.Context, in WorkspaceConfState) (WorkspaceConfState, error) {
	if err := requireFields(field{"key", in.Key}); err != nil {
		return in, err
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "WorkspaceConf", "key="+in.Key)
	// A configuration key cannot be absent from a workspace, so a failed read
	// is never "not found": it is an error (the API rejects a key it does not
	// know). Only a successful answer that leaves the key out is reported as
	// _exist:false below.
	result, err := getWorkspaceConf(ctx, c, []string{in.Key})
	if err != nil {
		return in, fmt.Errorf("failed to read configuration %q: %w", in.Key, err)
	}

	if value, ok := result[in.Key]; ok {
		state := WorkspaceConfState{Key: in.Key, Value: value}
		state.SetExist(true)
		return state, nil
	}

	logInfof(MsgNotFound, "WorkspaceConf", "key="+in.Key)
	return dsc.NotFound(WorkspaceConfState{Key: in.Key}, "WorkspaceConf", "key="+in.Key)
}

func (h *WorkspaceConfHandler) Set(ctx context.Context, desired WorkspaceConfState) (WorkspaceConfState, error) {
	if err := requireFields(field{"key", desired.Key}, field{"value", desired.Value}); err != nil {
		return desired, err
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return desired, err
	}

	logInfof(MsgPut, "WorkspaceConf", "key="+desired.Key)
	body := map[string]string{desired.Key: desired.Value}
	if err := c.do(ctx, http.MethodPatch, workspaceConfPath, nil, body, nil); err != nil {
		return desired, fmt.Errorf("failed to set configuration %q: %w", desired.Key, err)
	}

	state, err := readBackUntil(ctx,
		func(ctx context.Context) (WorkspaceConfState, error) { return h.Get(ctx, desired) },
		func(state WorkspaceConfState) bool { return strings.EqualFold(state.Value, desired.Value) })
	if err != nil {
		return state, err
	}
	return confStateAfterWrite(state, desired.Value), nil
}

// confStateAfterWrite returns the after-state of a write the API accepted.
// The workspace-conf API can keep answering reads with the previous value for
// up to a minute after a write, alternating between old and new, so a read
// that still lags is replaced by the value that was written: reporting the
// old value would make Set claim nothing changed, or that a value reverted.
func confStateAfterWrite(read WorkspaceConfState, written string) WorkspaceConfState {
	if !strings.EqualFold(read.Value, written) {
		logInfof(MsgReadLagging, "WorkspaceConf", "key="+read.Key)
		read.Value = written
	}
	return read
}

// SetWhatIf predicts the state Set would produce without applying the value.
func (h *WorkspaceConfHandler) SetWhatIf(_ context.Context, desired WorkspaceConfState) (WorkspaceConfState, error) {
	if err := requireFields(field{"key", desired.Key}, field{"value", desired.Value}); err != nil {
		return desired, err
	}

	logInfof(MsgWhatIfPut, "WorkspaceConf", "key="+desired.Key)
	projected := WorkspaceConfState{Key: desired.Key, Value: desired.Value}
	projected.SetExist(true)
	return projected, nil
}

func (h *WorkspaceConfHandler) Delete(_ context.Context, _ WorkspaceConfState) error {
	// Workspace configuration keys cannot be deleted — they always exist on a
	// workspace.  A Delete call is a no-op.  The user should set the value to
	// the desired default instead.
	return nil
}

// DeleteWhatIf reports what Delete would do. Delete is a no-op — a
// configuration key cannot be removed and is not reset either — so there is
// nothing to predict: no messages, and no API call that could fail where
// Delete itself would succeed.
func (h *WorkspaceConfHandler) DeleteWhatIf(_ context.Context, in WorkspaceConfState) ([]string, error) {
	logDebugf(MsgSkipping, "WorkspaceConf", "delete of key="+in.Key, "configuration keys cannot be deleted; the value stays as it is")
	return nil, nil
}

func (h *WorkspaceConfHandler) Export(ctx context.Context, _ WorkspaceConfState) ([]WorkspaceConfState, error) {
	c, err := newRawWorkspaceClient()
	if err != nil {
		return nil, err
	}

	// Read all known keys in a single API call.
	logDebugf(MsgListAll, "WorkspaceConf")
	result, err := getWorkspaceConf(ctx, c, knownKeys)
	if err != nil {
		return nil, fmt.Errorf("failed to export workspace configuration: %w", err)
	}

	var all []WorkspaceConfState
	for key, value := range result {
		state := WorkspaceConfState{Key: key, Value: value}
		state.SetExist(true)
		all = append(all, state)
	}
	return all, nil
}
