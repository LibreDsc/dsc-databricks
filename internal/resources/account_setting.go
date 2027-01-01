package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/settings/v2"
)

// AccountSettingState represents the state of a single account-level setting.
type AccountSettingState struct {
	dsc.ExistProperty
	SettingName string `json:"setting_name" description:"Name of the account setting. Valid values: disable_legacy_features, enforce_ai_gateway_v3_only, llm_proxy_partner_powered, llm_proxy_partner_powered_enforce, port_fwd_serverless_enabled, restrict_workspace_admins."`
	// value is always serialized (no omitempty) so a never-written setting
	// reads back as an explicit empty string
	Value string `json:"value" dsc:"optional" description:"The setting value, always as a string. For boolean settings use 'true' or 'false'. For restrict_workspace_admins use the enum constant ALLOW_ALL or RESTRICT_TOKENS_AND_JOB_RUN_AS."`
}

// ExportName names an exported setting after the setting itself.
func (s AccountSettingState) ExportName() string {
	return s.SettingName
}

func accountSettingConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/AccountSetting",
		Version:     resourceVersion(),
		Description: "Manage Databricks account-level settings.",
		Tags:        []string{"databricks", "settings", "account"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export reads every supported setting and ignores its filter
		// argument, so the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks account-level settings.",
			AllowAdditionalProperties: true,
		},
	}
}

// AccountSettingHandler handles AccountSetting resource operations.
type AccountSettingHandler struct{}

// accountSettingRegistry maps setting_name values to their Settings v2
// account-scope definitions (GET/PATCH
// /api/2.1/accounts/{account_id}/settings/{name}). The resource-facing names
// are the API keys themselves: every key below is listed under "Account
// settings" in the Databricks "Settings API keys reference", and the account's
// own list is available from
// GET /api/2.1/accounts/{account_id}/settings-metadata.
//
// The value kinds are the ones the Settings v2 Setting message can carry:
// restrict_workspace_admins has its own message, every other key here is an
// on/off switch carried in boolean_val. Account keys that the reference lists
// for one cloud only (shield_csp_enablement_ac, shield_esm_enablement_ac) or
// does not list at all (the Personal Compute setting) are deliberately not
// registered.
var accountSettingRegistry = map[string]settingDef{
	"disable_legacy_features":           {apiName: "disable_legacy_features", kind: settingBoolean},
	"enforce_ai_gateway_v3_only":        {apiName: "enforce_ai_gateway_v3_only", kind: settingBoolean},
	"llm_proxy_partner_powered":         {apiName: "llm_proxy_partner_powered", kind: settingBoolean},
	"llm_proxy_partner_powered_enforce": {apiName: "llm_proxy_partner_powered_enforce", kind: settingBoolean},
	"port_fwd_serverless_enabled":       {apiName: "port_fwd_serverless_enabled", kind: settingBoolean},
	"restrict_workspace_admins":         {apiName: "restrict_workspace_admins", kind: settingRestrictWorkspaceAdmins},
}

// accountSettingDefaultState returns the state of a setting that has never
// been written on the account. The setting still exists (settings cannot be
// absent, only unset), so _exist is true with an empty value.
func accountSettingDefaultState(name string) AccountSettingState {
	state := AccountSettingState{SettingName: name}
	state.SetExist(true)
	return state
}

func (h *AccountSettingHandler) Get(ctx context.Context, in AccountSettingState) (AccountSettingState, error) {
	if err := requireFields(field{"setting_name", in.SettingName}); err != nil {
		return in, err
	}

	def, err := lookupSettingDef(accountSettingRegistry, in.SettingName)
	if err != nil {
		return in, err
	}

	// The account ID is not passed per request: the client resolves it from
	// DATABRICKS_ACCOUNT_ID or the .databrickscfg profile (see accountClient).
	a, err := accountClient(ctx, settings.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "AccountSetting", "setting_name="+in.SettingName)
	resp, err := a.GetPublicAccountSetting(ctx, settings.GetPublicAccountSettingRequest{Name: new(def.apiName)})
	if err != nil {
		if isNotFound(err) {
			// Settings that were never written return 404 from the settings
			// API. The setting still exists at its server-side default.
			logInfof(MsgSettingUnset, "AccountSetting", "setting_name="+in.SettingName)
			return accountSettingDefaultState(in.SettingName), nil
		}
		// Any other error (e.g. permission denied) is a real error.
		return in, err
	}

	value, _ := settingValue(resp)
	state := AccountSettingState{SettingName: in.SettingName, Value: value}
	state.SetExist(true)
	return state, nil
}

func (h *AccountSettingHandler) Set(ctx context.Context, desired AccountSettingState) (AccountSettingState, error) {
	if err := requireFields(
		field{"setting_name", desired.SettingName},
		field{"value", desired.Value},
	); err != nil {
		return desired, err
	}

	def, err := lookupSettingDef(accountSettingRegistry, desired.SettingName)
	if err != nil {
		return desired, err
	}
	patch, err := buildSettingPatch(desired.SettingName, def, desired.Value)
	if err != nil {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "%v", err)
	}

	a, err := accountClient(ctx, settings.NewClient)
	if err != nil {
		return desired, err
	}

	logInfof(MsgUpdate, "AccountSetting", "setting_name="+desired.SettingName)
	if _, err := a.PatchPublicAccountSetting(ctx, settings.PatchPublicAccountSettingRequest{
		Name:    new(def.apiName),
		Setting: patch,
	}); err != nil {
		return desired, fmt.Errorf("failed to update account setting %q: %w", desired.SettingName, err)
	}

	want, _ := settingValue(patch)
	return readBackUntil(ctx,
		func(ctx context.Context) (AccountSettingState, error) { return h.Get(ctx, desired) },
		func(state AccountSettingState) bool { return state.Value == want })
}

// projectAccountSettingUpdate returns the state Set would produce. The value
// is rendered from the patch Set would send, so it comes back in the form Get
// reports ('TRUE' is predicted as 'true'). An account policy that overrides
// the stored value cannot be predicted and is not reflected.
func projectAccountSettingUpdate(desired *AccountSettingState, patch *settings.Setting) AccountSettingState {
	value, ok := settingValue(patch)
	if !ok {
		value = desired.Value
	}
	projected := AccountSettingState{SettingName: desired.SettingName, Value: value}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without updating the setting.
func (h *AccountSettingHandler) SetWhatIf(ctx context.Context, desired AccountSettingState) (AccountSettingState, error) {
	if err := requireFields(
		field{"setting_name", desired.SettingName},
		field{"value", desired.Value},
	); err != nil {
		return desired, err
	}
	def, err := lookupSettingDef(accountSettingRegistry, desired.SettingName)
	if err != nil {
		return desired, err
	}
	patch, err := buildSettingPatch(desired.SettingName, def, desired.Value)
	if err != nil {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "%v", err)
	}

	// The read-only lookup surfaces the same authentication and permission
	// errors Set would hit; its result does not shape the prediction because
	// a setting has no server-computed properties to carry over.
	if _, err := h.Get(ctx, desired); err != nil {
		return desired, err
	}

	logInfof(MsgWhatIfUpdate, "AccountSetting", "setting_name="+desired.SettingName)
	return projectAccountSettingUpdate(&desired, patch), nil
}

func (h *AccountSettingHandler) Delete(_ context.Context, in AccountSettingState) error {
	if err := requireFields(field{"setting_name", in.SettingName}); err != nil {
		return err
	}
	if _, err := lookupSettingDef(accountSettingRegistry, in.SettingName); err != nil {
		return err
	}
	// Account settings cannot be deleted: they always exist on an account.
	// A Delete call is a no-op. The user should set the value they want
	// instead.
	return nil
}

// DeleteWhatIf reports what Delete would do. After the same validation as
// Delete there is nothing to predict: Delete is a no-op — a setting cannot be
// removed and is not reset either — so it returns no messages and makes no
// API call that could fail where Delete itself would succeed.
func (h *AccountSettingHandler) DeleteWhatIf(_ context.Context, in AccountSettingState) ([]string, error) {
	if err := requireFields(field{"setting_name", in.SettingName}); err != nil {
		return nil, err
	}
	if _, err := lookupSettingDef(accountSettingRegistry, in.SettingName); err != nil {
		return nil, err
	}
	logDebugf(MsgSkipping, "AccountSetting", "delete of setting_name="+in.SettingName, "settings cannot be deleted; the value stays as it is")
	return nil, nil
}

func (h *AccountSettingHandler) Export(ctx context.Context, _ AccountSettingState) ([]AccountSettingState, error) {
	logDebugf(MsgListAll, "AccountSetting")
	var all []AccountSettingState
	var failures []settingExportFailure
	for _, name := range settingNames(accountSettingRegistry) {
		state, err := h.Get(ctx, AccountSettingState{SettingName: name})
		if err != nil {
			failures = append(failures, settingExportFailure{name: name, err: err})
			continue
		}
		all = append(all, state)
	}
	// See settleSettingExport: nothing readable is an error, a partly
	// readable account exports what it can and warns about the rest.
	if err := settleSettingExport("AccountSetting", len(all), failures); err != nil {
		return nil, err
	}
	return all, nil
}
