package resources

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/globalinitscripts/v2"
)

// globalInitScriptsPath is the global init scripts endpoint. The generated
// client's get response has no script body, so reads of a single script go
// through rawWorkspaceClient to keep drift in `script` detectable.
const globalInitScriptsPath = "/api/2.0/global-init-scripts"

// GlobalInitScriptState represents the full state of a Databricks global init
// script. script_id is computed on create; name is the human-readable
// identifier used for lookup — both are optional so inputs supplying only one
// of the two pass schema validation.
type GlobalInitScriptState struct {
	dsc.ExistProperty
	Position  *int   `json:"position,omitempty" description:"Position of the script in the run order, starting at 0. When omitted on create the script is added last; when omitted on update the position is kept."`
	Name      string `json:"name,omitempty" description:"Name of the script. Used for lookup when script_id is not given."`
	ScriptID  string `json:"script_id,omitempty" description:"Canonical unique identifier of the script. Computed on create."`
	Script    string `json:"script,omitempty" description:"Base64-encoded content of the script (standard encoding, with padding, without line breaks). Required on create."`
	CreatedBy string `json:"created_by,omitempty" dsc:"readOnly" description:"User name of the user who created the script (read-only)."`
	UpdatedBy string `json:"updated_by,omitempty" dsc:"readOnly" description:"User name of the user who last updated the script (read-only)."`
	Enabled   bool   `json:"enabled" dsc:"optional" description:"Whether the script runs on every cluster of the workspace. Always applied: an omitted value disables the script."`
}

// ExportName names an exported script after its name, or after its script_id
// when it has no name. Script names are not unique; the rdk numbers repeated
// names.
func (s GlobalInitScriptState) ExportName() string {
	if s.Name != "" {
		return s.Name
	}
	return s.ScriptID
}

func globalInitScriptConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/GlobalInitScript",
		Version:     resourceVersion(),
		Description: "Manage Databricks global init scripts.",
		Tags:        []string{"databricks", "globalinitscript", "initscript", "compute"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every script and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks global init scripts.",
			AllowAdditionalProperties: true,
		},
	}
}

// GlobalInitScriptHandler handles GlobalInitScript resource operations. Every
// property is compared literally, so the DSC synthetic test is sufficient —
// no Testable is implemented.
type GlobalInitScriptHandler struct{}

// globalInitScriptWithContent is the response of GET
// /api/2.0/global-init-scripts/{script_id}: the script details plus the
// Base64-encoded body the generated client leaves out.
type globalInitScriptWithContent struct {
	Position  *int   `json:"position"`
	Enabled   *bool  `json:"enabled"`
	ScriptID  string `json:"script_id"`
	Name      string `json:"name"`
	Script    string `json:"script"`
	CreatedBy string `json:"created_by"`
	UpdatedBy string `json:"updated_by"`
}

func globalInitScriptToState(s *globalInitScriptWithContent) GlobalInitScriptState {
	state := GlobalInitScriptState{
		ScriptID:  s.ScriptID,
		Name:      s.Name,
		Script:    s.Script,
		Position:  s.Position,
		Enabled:   deref(s.Enabled),
		CreatedBy: s.CreatedBy,
		UpdatedBy: s.UpdatedBy,
	}
	state.SetExist(true)
	return state
}

// globalInitScriptDetailsToState converts a list entry, which carries no
// script body.
func globalInitScriptDetailsToState(d *globalinitscripts.GlobalInitScriptDetails) GlobalInitScriptState {
	state := GlobalInitScriptState{
		ScriptID:  deref(d.ScriptId),
		Name:      deref(d.Name),
		Position:  d.Position,
		Enabled:   deref(d.Enabled),
		CreatedBy: deref(d.CreatedBy),
		UpdatedBy: deref(d.UpdatedBy),
	}
	state.SetExist(true)
	return state
}

// decodeGlobalInitScript decodes the Base64 script content, returning an
// invalid-input error when it is not valid Base64.
func decodeGlobalInitScript(script string) ([]byte, error) {
	data, err := base64.StdEncoding.DecodeString(script)
	if err != nil {
		return nil, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "script must be Base64-encoded: %v", err)
	}
	return data, nil
}

// buildGlobalInitScriptCreateRequest maps the desired state onto the create
// request. enabled is always sent; position is sent only when given, so the
// server appends the script otherwise.
func buildGlobalInitScriptCreateRequest(desired *GlobalInitScriptState) (globalinitscripts.CreateGlobalInitScriptRequest, error) {
	script, err := decodeGlobalInitScript(desired.Script)
	if err != nil {
		return globalinitscripts.CreateGlobalInitScriptRequest{}, err
	}
	return globalinitscripts.CreateGlobalInitScriptRequest{
		Name:     new(desired.Name),
		Script:   script,
		Position: desired.Position,
		Enabled:  new(desired.Enabled),
	}, nil
}

// buildGlobalInitScriptUpdateRequest maps a merged state (the result of
// projectGlobalInitScriptUpdate) onto the update request. The endpoint
// requires name and script on every update, which is why the request is built
// from the merged state rather than from desired alone.
func buildGlobalInitScriptUpdateRequest(merged *GlobalInitScriptState) (globalinitscripts.UpdateGlobalInitScriptRequest, error) {
	script, err := decodeGlobalInitScript(merged.Script)
	if err != nil {
		return globalinitscripts.UpdateGlobalInitScriptRequest{}, err
	}
	return globalinitscripts.UpdateGlobalInitScriptRequest{
		ScriptId: new(merged.ScriptID),
		Name:     new(merged.Name),
		Script:   script,
		Position: merged.Position,
		Enabled:  new(merged.Enabled),
	}, nil
}

// projectGlobalInitScriptCreate returns the state Set's create path would
// produce. The server-computed fields (script_id, created_by, updated_by)
// stay empty, and so does position when it is not given, because the server
// picks the last position.
func projectGlobalInitScriptCreate(desired *GlobalInitScriptState) GlobalInitScriptState {
	projected := *desired
	projected.ScriptID = ""
	projected.CreatedBy = ""
	projected.UpdatedBy = ""
	if desired.Position != nil {
		projected.Position = new(*desired.Position)
	}
	projected.SetExist(true)
	return projected
}

// projectGlobalInitScriptUpdate returns the state Set's update path would
// produce. It starts from the current script (keeps script_id and the
// read-only fields); name, script and position follow desired when it sets
// them and keep the current value otherwise; enabled always comes from
// desired.
func projectGlobalInitScriptUpdate(desired, current *GlobalInitScriptState) GlobalInitScriptState {
	projected := *current
	if desired.Name != "" {
		projected.Name = desired.Name
	}
	if desired.Script != "" {
		projected.Script = desired.Script
	}
	if desired.Position != nil {
		projected.Position = new(*desired.Position)
	}
	projected.Enabled = desired.Enabled
	projected.SetExist(true)
	return projected
}

// findGlobalInitScriptByName returns the id of the script with the given
// name, an empty string when none exists, or an error when the name is
// ambiguous (script names are not unique).
func findGlobalInitScriptByName(ctx context.Context, w *globalinitscripts.Client, name string) (string, error) {
	resp, err := w.ListGlobalInitScripts(ctx, globalinitscripts.ListGlobalInitScriptsRequest{})
	if err != nil {
		return "", err
	}
	id := ""
	for i := range resp.Scripts {
		if deref(resp.Scripts[i].Name) != name {
			continue
		}
		if id != "" {
			return "", fmt.Errorf("there are multiple global init scripts named %q", name)
		}
		id = deref(resp.Scripts[i].ScriptId)
	}
	return id, nil
}

// resolveGlobalInitScriptID returns the id a state refers to: script_id as
// given, or the id found for name. It is empty when no script has that name.
func resolveGlobalInitScriptID(ctx context.Context, in *GlobalInitScriptState) (string, error) {
	if in.ScriptID != "" {
		return in.ScriptID, nil
	}
	w, err := workspaceClient(ctx, globalinitscripts.NewClient)
	if err != nil {
		return "", err
	}
	logDebugf(MsgLookup, "GlobalInitScript", "name="+in.Name)
	return findGlobalInitScriptByName(ctx, w, in.Name)
}

func (h *GlobalInitScriptHandler) Get(ctx context.Context, in GlobalInitScriptState) (GlobalInitScriptState, error) {
	if err := requireAtLeastOne("script_id or name", in.ScriptID, in.Name); err != nil {
		return in, err
	}

	key := globalInitScriptInputKey(&in)
	notFound := func() (GlobalInitScriptState, error) {
		logInfof(MsgNotFound, "GlobalInitScript", key)
		return dsc.NotFound(GlobalInitScriptState{ScriptID: in.ScriptID, Name: in.Name}, "GlobalInitScript", key)
	}

	scriptID, err := resolveGlobalInitScriptID(ctx, &in)
	if err != nil {
		// A failed or ambiguous name lookup is a real error, not absence.
		return in, fmt.Errorf("failed to look up global init script by %s: %w", key, err)
	}
	if scriptID == "" {
		return notFound()
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return in, err
	}
	logDebugf(MsgLookup, "GlobalInitScript", "script_id="+scriptID)
	var script globalInitScriptWithContent
	if err := c.do(ctx, http.MethodGet, globalInitScriptsPath+"/"+scriptID, nil, nil, &script); err != nil {
		// Only the API saying that the script does not exist means absence;
		// any other failure says nothing about the script.
		if isNotFound(err) {
			return notFound()
		}
		return in, fmt.Errorf("failed to get global init script by script_id=%s: %w", scriptID, err)
	}
	if script.ScriptID == "" {
		script.ScriptID = scriptID
	}
	return globalInitScriptToState(&script), nil
}

// validateGlobalInitScriptCreate checks the fields the create endpoint
// requires.
func validateGlobalInitScriptCreate(desired *GlobalInitScriptState) error {
	if err := requireFields(field{"name", desired.Name}, field{"script", desired.Script}); err != nil {
		return err
	}
	_, err := decodeGlobalInitScript(desired.Script)
	return err
}

func (h *GlobalInitScriptHandler) Set(ctx context.Context, desired GlobalInitScriptState) (GlobalInitScriptState, error) {
	if err := requireAtLeastOne("script_id or name", desired.ScriptID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, globalinitscripts.NewClient)
	if err != nil {
		return desired, err
	}

	scriptID := current.ScriptID
	if current.ShouldExist() {
		logInfof(MsgUpdate, "GlobalInitScript", "script_id="+scriptID)
		merged := projectGlobalInitScriptUpdate(&desired, &current)
		req, err := buildGlobalInitScriptUpdateRequest(&merged)
		if err != nil {
			return desired, err
		}
		if _, err := w.UpdateGlobalInitScript(ctx, req); err != nil {
			return desired, fmt.Errorf("failed to update global init script: %w", err)
		}
	} else {
		if err := validateGlobalInitScriptCreate(&desired); err != nil {
			return desired, err
		}
		logInfof(MsgCreate, "GlobalInitScript", "name="+desired.Name)
		req, err := buildGlobalInitScriptCreateRequest(&desired)
		if err != nil {
			return desired, err
		}
		resp, err := w.CreateGlobalInitScript(ctx, req)
		if err != nil {
			return desired, fmt.Errorf("failed to create global init script: %w", err)
		}
		scriptID = deref(resp.ScriptId)
	}

	// Re-fetch by ID so a rename in the same call is followed.
	return h.Get(ctx, GlobalInitScriptState{ScriptID: scriptID, Name: desired.Name})
}

// SetWhatIf predicts the state Set would produce without touching the script.
func (h *GlobalInitScriptHandler) SetWhatIf(ctx context.Context, desired GlobalInitScriptState) (GlobalInitScriptState, error) {
	if err := requireAtLeastOne("script_id or name", desired.ScriptID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		merged := projectGlobalInitScriptUpdate(&desired, &current)
		if _, err := decodeGlobalInitScript(merged.Script); err != nil {
			return desired, err
		}
		logInfof(MsgWhatIfUpdate, "GlobalInitScript", "script_id="+current.ScriptID)
		return merged, nil
	}

	if err := validateGlobalInitScriptCreate(&desired); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "GlobalInitScript", "name="+desired.Name)
	return projectGlobalInitScriptCreate(&desired), nil
}

// globalInitScriptInputKey identifies the script an input refers to in
// messages.
func globalInitScriptInputKey(in *GlobalInitScriptState) string {
	if in.ScriptID != "" {
		return "script_id=" + in.ScriptID
	}
	return "name=" + in.Name
}

func (h *GlobalInitScriptHandler) Delete(ctx context.Context, in GlobalInitScriptState) error {
	if err := requireAtLeastOne("script_id or name", in.ScriptID, in.Name); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		// Already absent — deleting a missing instance succeeds.
		return nil
	}

	w, err := workspaceClient(ctx, globalinitscripts.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "GlobalInitScript", "script_id="+current.ScriptID)
	_, err = w.DeleteGlobalInitScript(ctx, globalinitscripts.DeleteGlobalInitScriptRequest{ScriptId: new(current.ScriptID)})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the script.
func (h *GlobalInitScriptHandler) DeleteWhatIf(ctx context.Context, in GlobalInitScriptState) ([]string, error) {
	if err := requireAtLeastOne("script_id or name", in.ScriptID, in.Name); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "GlobalInitScript", globalInitScriptInputKey(&in)), nil
	}
	return whatIfDelete(true, "GlobalInitScript", "script_id="+current.ScriptID), nil
}

// Export lists every script. The list endpoint returns no script bodies, so
// exported states carry the metadata only; get a single script for its
// content.
func (h *GlobalInitScriptHandler) Export(ctx context.Context, _ GlobalInitScriptState) ([]GlobalInitScriptState, error) {
	w, err := workspaceClient(ctx, globalinitscripts.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "GlobalInitScript")
	resp, err := w.ListGlobalInitScripts(ctx, globalinitscripts.ListGlobalInitScriptsRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list global init scripts: %w", err)
	}

	var all []GlobalInitScriptState
	for i := range resp.Scripts {
		all = append(all, globalInitScriptDetailsToState(&resp.Scripts[i]))
	}
	return all, nil
}
