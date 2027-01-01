package resources

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/settings/v2"
)

// WorkspaceSettingState represents the state of a single workspace setting.
type WorkspaceSettingState struct {
	dsc.ExistProperty
	SettingName string `json:"setting_name" description:"Name of the workspace setting. Valid values: aibi_dashboard_embedding_access_policy, automatic_cluster_update, compliance_security_profile, dashboard_email_subscriptions, default_namespace, default_warehouse_id, disable_legacy_access, disable_legacy_dbfs, enable_export_notebook, enable_notebook_table_clipboard, enable_results_downloading, enhanced_security_monitoring, llm_proxy_partner_powered, repo_allowlist_permission, restrict_workspace_admins, sql_results_download."`
	// value is always serialized (no omitempty) so a never-written setting
	// reads back as an explicit empty string
	Value string `json:"value" dsc:"optional" description:"The setting value. For boolean settings use 'true' or 'false'. For string settings use the string value. For enum settings use the enum constant (e.g. ALLOW_ALL, RESTRICT_TOKENS_AND_JOB_RUN_AS, ALLOW_APPROVED_DOMAINS, ALLOWLISTED_COMMIT_PUSH)."`
	Etag  string `json:"etag,omitempty" dsc:"readOnly" description:"Deprecated. The Settings v2 API does not use etags; always empty and retained only for schema compatibility. (read-only)"`
}

// ExportName names an exported setting after the setting itself.
func (s WorkspaceSettingState) ExportName() string {
	return s.SettingName
}

func workspaceSettingConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/WorkspaceSetting",
		Version:     resourceVersion(),
		Description: "Manage Databricks workspace-level settings.",
		Tags:        []string{"databricks", "settings", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export reads every supported setting and ignores its filter
		// argument, so the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks workspace-level settings.",
			AllowAdditionalProperties: true,
		},
	}
}

// WorkspaceSettingHandler handles WorkspaceSetting resource operations.
type WorkspaceSettingHandler struct{}

// settingKind selects which value message a setting uses in the Settings v2
// API. The kinds, settingValue and buildSettingPatch are shared by the
// workspace scope (GET/PATCH /api/2.1/settings/{name}, WorkspaceSetting) and
// the account scope (GET/PATCH /api/2.1/accounts/{account_id}/settings/{name},
// AccountSetting).
type settingKind int

const (
	settingBoolean settingKind = iota
	settingString
	settingInteger
	settingRestrictWorkspaceAdmins
	settingAibiAccessPolicy
	settingAutomaticClusterUpdate
	settingRepoAllowlistPermission
)

// settingDef maps a resource-facing setting_name to its Settings v2 API name
// and value kind.
type settingDef struct {
	apiName string
	kind    settingKind
}

// settingRegistry maps workspace setting_name values to their Settings v2
// definitions. The account-scope twin is accountSettingRegistry.
// The API names are the keys listed in the Databricks "Settings API keys
// reference"; the workspace's own list is available from
// GET /api/2.1/settings-metadata. default_warehouse_id,
// dashboard_email_subscriptions and sql_results_download are not in that
// reference: their names are carried over from the 2.0 typed settings API.
var settingRegistry = map[string]settingDef{
	"default_namespace":                      {apiName: "default_namespace_ws", kind: settingString},
	"default_warehouse_id":                   {apiName: "default_warehouse_id", kind: settingString},
	"restrict_workspace_admins":              {apiName: "restrict_workspace_admins", kind: settingRestrictWorkspaceAdmins},
	"enhanced_security_monitoring":           {apiName: "shield_esm_enablement_ws_db", kind: settingBoolean},
	"compliance_security_profile":            {apiName: "shield_csp_enablement_ws_db", kind: settingBoolean},
	"automatic_cluster_update":               {apiName: "automatic_cluster_update", kind: settingAutomaticClusterUpdate},
	"dashboard_email_subscriptions":          {apiName: "dashboard_email_subscriptions", kind: settingBoolean},
	"disable_legacy_access":                  {apiName: "disable_legacy_access", kind: settingBoolean},
	"disable_legacy_dbfs":                    {apiName: "disable_legacy_dbfs", kind: settingBoolean},
	"llm_proxy_partner_powered":              {apiName: "llm_proxy_partner_powered", kind: settingBoolean},
	"sql_results_download":                   {apiName: "sql_results_download", kind: settingBoolean},
	"aibi_dashboard_embedding_access_policy": {apiName: "aibi_dash_embed_ws_acc_policy", kind: settingAibiAccessPolicy},
	"enable_export_notebook":                 {apiName: "enableExportNotebook", kind: settingBoolean},
	"enable_notebook_table_clipboard":        {apiName: "enableNotebookTableClipboard", kind: settingBoolean},
	"enable_results_downloading":             {apiName: "enableResultsDownloading", kind: settingBoolean},
	"repo_allowlist_permission":              {apiName: "repo_allowlist_permission", kind: settingRepoAllowlistPermission},
}

// lookupSettingDef resolves a resource-facing setting_name in a registry. An
// unknown name is an invalid-input error.
func lookupSettingDef(registry map[string]settingDef, name string) (settingDef, error) {
	def, ok := registry[name]
	if !ok {
		return settingDef{}, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "unsupported setting_name %q", name)
	}
	return def, nil
}

// settingNames returns the setting names of a registry in sorted order, so
// export output is stable between runs.
func settingNames(registry map[string]settingDef) []string {
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// settingValue renders a Settings v2 value in the resource's string form. The
// effective value (what the workspace or account enforces after defaults and
// overrides) wins; the stored value is the fallback. The boolean result
// reports whether any value was present.
func settingValue(s *settings.Setting) (string, bool) {
	if s == nil {
		return "", false
	}
	switch v := s.EffectiveValue.(type) {
	case *settings.Setting_EffectiveValue_EffectiveBooleanVal:
		return strconv.FormatBool(deref(v.EffectiveBooleanVal.Value)), true
	case *settings.Setting_EffectiveValue_EffectiveStringVal:
		return deref(v.EffectiveStringVal.Value), true
	case *settings.Setting_EffectiveValue_EffectiveIntegerVal:
		return strconv.Itoa(deref(v.EffectiveIntegerVal.Value)), true
	case *settings.Setting_EffectiveValue_EffectiveRestrictWorkspaceAdmins:
		return string(v.EffectiveRestrictWorkspaceAdmins.Status), true
	case *settings.Setting_EffectiveValue_EffectiveAibiDashboardEmbeddingAccessPolicy:
		return string(v.EffectiveAibiDashboardEmbeddingAccessPolicy.AccessPolicyType), true
	case *settings.Setting_EffectiveValue_EffectiveAutomaticClusterUpdateWorkspace:
		return strconv.FormatBool(deref(v.EffectiveAutomaticClusterUpdateWorkspace.Enabled)), true
	case *settings.Setting_EffectiveValue_EffectiveRepoAllowlistPermission:
		return string(v.EffectiveRepoAllowlistPermission.Permission), true
	}
	switch v := s.Value.(type) {
	case *settings.Setting_Value_BooleanVal:
		return strconv.FormatBool(deref(v.BooleanVal.Value)), true
	case *settings.Setting_Value_StringVal:
		return deref(v.StringVal.Value), true
	case *settings.Setting_Value_IntegerVal:
		return strconv.Itoa(deref(v.IntegerVal.Value)), true
	case *settings.Setting_Value_RestrictWorkspaceAdmins:
		return string(v.RestrictWorkspaceAdmins.Status), true
	case *settings.Setting_Value_AibiDashboardEmbeddingAccessPolicy:
		return string(v.AibiDashboardEmbeddingAccessPolicy.AccessPolicyType), true
	case *settings.Setting_Value_AutomaticClusterUpdateWorkspace:
		return strconv.FormatBool(deref(v.AutomaticClusterUpdateWorkspace.Enabled)), true
	case *settings.Setting_Value_RepoAllowlistPermission:
		return string(v.RepoAllowlistPermission.Permission), true
	}
	return "", false
}

// buildSettingPatch builds the Settings v2 patch body for a setting: the
// value is carried in the message that matches the setting's kind.
func buildSettingPatch(name string, def settingDef, value string) (*settings.Setting, error) {
	s := &settings.Setting{Name: new(def.apiName)}
	switch def.kind {
	case settingBoolean:
		b, err := strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("%s value must be 'true' or 'false': %w", name, err)
		}
		s.Value = &settings.Setting_Value_BooleanVal{BooleanVal: settings.BooleanMessage{Value: new(b)}}
	case settingString:
		s.Value = &settings.Setting_Value_StringVal{StringVal: settings.StringMessage{Value: new(value)}}
	case settingInteger:
		n, err := strconv.Atoi(value)
		if err != nil {
			return nil, fmt.Errorf("%s value must be an integer: %w", name, err)
		}
		s.Value = &settings.Setting_Value_IntegerVal{IntegerVal: settings.IntegerMessage{Value: new(n)}}
	case settingRestrictWorkspaceAdmins:
		s.Value = &settings.Setting_Value_RestrictWorkspaceAdmins{RestrictWorkspaceAdmins: settings.RestrictWorkspaceAdminsMessage{
			Status: settings.RestrictWorkspaceAdminsMessage_Status(value),
		}}
	case settingAibiAccessPolicy:
		s.Value = &settings.Setting_Value_AibiDashboardEmbeddingAccessPolicy{AibiDashboardEmbeddingAccessPolicy: settings.AibiDashboardEmbeddingAccessPolicy{
			AccessPolicyType: settings.AibiDashboardEmbeddingAccessPolicy_AccessPolicyType(value),
		}}
	case settingAutomaticClusterUpdate:
		b, err := strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("%s value must be 'true' or 'false': %w", name, err)
		}
		s.Value = &settings.Setting_Value_AutomaticClusterUpdateWorkspace{AutomaticClusterUpdateWorkspace: settings.ClusterAutoRestartMessage{
			Enabled: new(b),
		}}
	case settingRepoAllowlistPermission:
		s.Value = &settings.Setting_Value_RepoAllowlistPermission{RepoAllowlistPermission: settings.ReposAllowListPermissionMessage{
			Permission: settings.ReposAllowListPermissionMessage_Permission(value),
		}}
	default:
		return nil, fmt.Errorf("unsupported setting kind for %s", name)
	}
	return s, nil
}

// settingDefaultState returns the state of a setting that has never been
// written on the workspace. The setting still exists (settings cannot be
// absent, only unset), so _exist is true with an empty value and no etag.
func settingDefaultState(name string) WorkspaceSettingState {
	state := WorkspaceSettingState{SettingName: name}
	state.SetExist(true)
	return state
}

// allSettingNames returns the list of supported workspace setting names for
// export.
func allSettingNames() []string {
	return settingNames(settingRegistry)
}

func (h *WorkspaceSettingHandler) Get(ctx context.Context, in WorkspaceSettingState) (WorkspaceSettingState, error) {
	if err := requireFields(field{"setting_name", in.SettingName}); err != nil {
		return in, err
	}

	def, err := lookupSettingDef(settingRegistry, in.SettingName)
	if err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, settings.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "WorkspaceSetting", "setting_name="+in.SettingName)
	resp, err := w.GetPublicWorkspaceSetting(ctx, settings.GetPublicWorkspaceSettingRequest{Name: new(def.apiName)})
	if err != nil {
		if isNotFound(err) {
			// Settings that were never written return 404 from the settings
			// API. The setting still exists at its server-side default.
			logInfof(MsgSettingUnset, "WorkspaceSetting", "setting_name="+in.SettingName)
			return settingDefaultState(in.SettingName), nil
		}
		// Any other error (e.g. permission denied) is a real error.
		return in, err
	}

	value, _ := settingValue(resp)
	state := WorkspaceSettingState{SettingName: in.SettingName, Value: value}
	state.SetExist(true)
	return state, nil
}

func (h *WorkspaceSettingHandler) Set(ctx context.Context, desired WorkspaceSettingState) (WorkspaceSettingState, error) {
	if err := requireFields(
		field{"setting_name", desired.SettingName},
		field{"value", desired.Value},
	); err != nil {
		return desired, err
	}

	def, err := lookupSettingDef(settingRegistry, desired.SettingName)
	if err != nil {
		return desired, err
	}
	patch, err := buildSettingPatch(desired.SettingName, def, desired.Value)
	if err != nil {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "%v", err)
	}

	w, err := workspaceClient(ctx, settings.NewClient)
	if err != nil {
		return desired, err
	}

	logInfof(MsgUpdate, "WorkspaceSetting", "setting_name="+desired.SettingName)
	if _, err := w.PatchPublicWorkspaceSetting(ctx, settings.PatchPublicWorkspaceSettingRequest{
		Name:    new(def.apiName),
		Setting: patch,
	}); err != nil {
		return desired, fmt.Errorf("failed to update setting %q: %w", desired.SettingName, err)
	}

	want, _ := settingValue(patch)
	return readBackUntil(ctx,
		func(ctx context.Context) (WorkspaceSettingState, error) { return h.Get(ctx, desired) },
		func(state WorkspaceSettingState) bool { return state.Value == want })
}

// projectWorkspaceSettingUpdate returns the state Set would produce. The
// etag (always empty with the Settings v2 API) carries over from current.
func projectWorkspaceSettingUpdate(desired, current *WorkspaceSettingState) WorkspaceSettingState {
	projected := WorkspaceSettingState{
		SettingName: desired.SettingName,
		Value:       desired.Value,
		Etag:        current.Etag,
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without updating the setting.
func (h *WorkspaceSettingHandler) SetWhatIf(ctx context.Context, desired WorkspaceSettingState) (WorkspaceSettingState, error) {
	if err := requireFields(
		field{"setting_name", desired.SettingName},
		field{"value", desired.Value},
	); err != nil {
		return desired, err
	}
	def, err := lookupSettingDef(settingRegistry, desired.SettingName)
	if err != nil {
		return desired, err
	}
	if _, err := buildSettingPatch(desired.SettingName, def, desired.Value); err != nil {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "%v", err)
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	logInfof(MsgWhatIfUpdate, "WorkspaceSetting", "setting_name="+desired.SettingName)
	return projectWorkspaceSettingUpdate(&desired, &current), nil
}

func (h *WorkspaceSettingHandler) Delete(_ context.Context, _ WorkspaceSettingState) error {
	// Workspace settings cannot be deleted — they always exist on a workspace.
	// A Delete call is a no-op.  The user should set the value to the desired
	// default instead.
	return nil
}

// DeleteWhatIf reports what Delete would do. Delete is a no-op — a setting
// cannot be removed and is not reset either — so there is nothing to predict:
// no messages, and no API call that could fail where Delete itself would
// succeed.
func (h *WorkspaceSettingHandler) DeleteWhatIf(_ context.Context, in WorkspaceSettingState) ([]string, error) {
	logDebugf(MsgSkipping, "WorkspaceSetting", "delete of setting_name="+in.SettingName, "settings cannot be deleted; the value stays as it is")
	return nil, nil
}

// settingExportFailure records a setting that could not be read during export.
type settingExportFailure struct {
	err  error
	name string
}

// settleSettingExport decides what unreadable settings mean for an export.
// The settings API has no list call: export reads each supported setting on
// its own. When none could be read the export as a whole failed and the first
// error is returned; when some could, the unreadable ones (for example a
// setting the caller may not read, or one this workspace does not offer) are
// reported as warnings and the export continues without them.
func settleSettingExport(kind string, exported int, failures []settingExportFailure) error {
	if len(failures) == 0 {
		return nil
	}
	if exported == 0 {
		return fmt.Errorf("failed to read any setting; first error (%s): %w", failures[0].name, failures[0].err)
	}
	for _, failure := range failures {
		logWarnf(MsgExportSkipped, kind, "setting_name="+failure.name, failure.err.Error())
	}
	return nil
}

func (h *WorkspaceSettingHandler) Export(ctx context.Context, _ WorkspaceSettingState) ([]WorkspaceSettingState, error) {
	logDebugf(MsgListAll, "WorkspaceSetting")
	var all []WorkspaceSettingState
	var failures []settingExportFailure
	for _, name := range allSettingNames() {
		state, err := h.Get(ctx, WorkspaceSettingState{SettingName: name})
		if err != nil {
			failures = append(failures, settingExportFailure{name: name, err: err})
			continue
		}
		all = append(all, state)
	}
	if err := settleSettingExport("WorkspaceSetting", len(all), failures); err != nil {
		return nil, err
	}
	return all, nil
}
