package resources

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/settings/v2"
)

// TestAccountSettingRegistry pins the registry: every documented setting_name
// resolves to the Settings v2 account key and value kind the documentation
// promises. A new entry must be added here, to the setting_name description
// and to docs/reference/resources/account-setting.md.
func TestAccountSettingRegistry(t *testing.T) {
	want := map[string]settingDef{
		"disable_legacy_features":           {apiName: "disable_legacy_features", kind: settingBoolean},
		"enforce_ai_gateway_v3_only":        {apiName: "enforce_ai_gateway_v3_only", kind: settingBoolean},
		"llm_proxy_partner_powered":         {apiName: "llm_proxy_partner_powered", kind: settingBoolean},
		"llm_proxy_partner_powered_enforce": {apiName: "llm_proxy_partner_powered_enforce", kind: settingBoolean},
		"port_fwd_serverless_enabled":       {apiName: "port_fwd_serverless_enabled", kind: settingBoolean},
		"restrict_workspace_admins":         {apiName: "restrict_workspace_admins", kind: settingRestrictWorkspaceAdmins},
	}

	if len(accountSettingRegistry) != len(want) {
		t.Errorf("registry has %d entries, want %d", len(accountSettingRegistry), len(want))
	}
	for name, wantDef := range want {
		t.Run(name, func(t *testing.T) {
			got, ok := accountSettingRegistry[name]
			if !ok {
				t.Fatalf("setting %q missing from registry", name)
			}
			if got != wantDef {
				t.Errorf("accountSettingRegistry[%q] = %+v, want %+v", name, got, wantDef)
			}
		})
	}
}

// TestAccountSettingRegistryNamesMatchSchemaDescription keeps the names the
// schema advertises in step with the registry.
func TestAccountSettingRegistryNamesMatchSchemaDescription(t *testing.T) {
	resource := dsc.MustResource[AccountSettingState](&AccountSettingHandler{}, accountSettingConfig())
	m := dsc.NewManager("dsc-databricks")
	dsc.MustRegister(m, resource)

	manifests := m.Manifests()
	if len(manifests) != 1 {
		t.Fatalf("got %d manifests, want 1", len(manifests))
	}
	raw, err := json.Marshal(manifests[0].Schema.Embedded)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	var doc struct {
		Properties struct {
			SettingName struct {
				Description string `json:"description"`
			} `json:"setting_name"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal schema: %v", err)
	}

	description := doc.Properties.SettingName.Description
	_, list, found := strings.Cut(description, "Valid values: ")
	if !found {
		t.Fatalf("setting_name description %q does not list the valid values", description)
	}
	documented := strings.Split(strings.TrimSuffix(list, "."), ", ")
	if want := settingNames(accountSettingRegistry); !slices.Equal(documented, want) {
		t.Errorf("documented setting names = %v, want %v", documented, want)
	}
}

func TestSettingNames(t *testing.T) {
	registry := map[string]settingDef{
		"b": {apiName: "b"},
		"c": {apiName: "c"},
		"a": {apiName: "a"},
	}
	if got, want := settingNames(registry), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("settingNames() = %v, want %v", got, want)
	}
	if got := settingNames(nil); len(got) != 0 {
		t.Errorf("settingNames(nil) = %v, want empty", got)
	}
}

func TestLookupSettingDef(t *testing.T) {
	tests := []struct {
		name    string
		setting string
		want    settingDef
		wantErr bool
	}{
		{
			name:    "known boolean setting",
			setting: "llm_proxy_partner_powered",
			want:    settingDef{apiName: "llm_proxy_partner_powered", kind: settingBoolean},
		},
		{
			name:    "known enum setting",
			setting: "restrict_workspace_admins",
			want:    settingDef{apiName: "restrict_workspace_admins", kind: settingRestrictWorkspaceAdmins},
		},
		{name: "workspace-only setting is not an account setting", setting: "default_namespace", wantErr: true},
		{name: "API key casing is significant", setting: "Restrict_Workspace_Admins", wantErr: true},
		{name: "empty name", setting: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := lookupSettingDef(accountSettingRegistry, tt.setting)
			if tt.wantErr != (err != nil) {
				t.Fatalf("lookupSettingDef() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				assertInvalidInput(t, err)
				if !strings.Contains(err.Error(), "unsupported setting_name") {
					t.Errorf("error %q does not name the unsupported setting", err.Error())
				}
				return
			}
			if got != tt.want {
				t.Errorf("lookupSettingDef() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// assertInvalidInput checks that err maps to the invalid-input exit code.
func assertInvalidInput(t *testing.T, err error) {
	t.Helper()
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected *dsc.ExitCodeError, got %T (%v)", err, err)
	}
	if exitErr.Code != dsc.ExitInvalidInput {
		t.Errorf("exit code = %d, want %d", exitErr.Code, dsc.ExitInvalidInput)
	}
}

// TestBuildAccountSettingPatch covers patch building for every kind the
// account registry uses, through the builder shared with WorkspaceSetting.
func TestBuildAccountSettingPatch(t *testing.T) {
	tests := []struct {
		name       string
		setting    string
		value      string
		wantBool   *bool
		wantStatus settings.RestrictWorkspaceAdminsMessage_Status
		wantErr    string
	}{
		{name: "boolean true", setting: "llm_proxy_partner_powered", value: "true", wantBool: new(true)},
		{name: "boolean false is sent, not omitted", setting: "llm_proxy_partner_powered_enforce", value: "false", wantBool: new(false)},
		{name: "boolean accepts ParseBool spellings", setting: "port_fwd_serverless_enabled", value: "TRUE", wantBool: new(true)},
		{name: "disable legacy features", setting: "disable_legacy_features", value: "true", wantBool: new(true)},
		{name: "enforce unity gateway", setting: "enforce_ai_gateway_v3_only", value: "false", wantBool: new(false)},
		{name: "boolean rejects other words", setting: "disable_legacy_features", value: "on", wantErr: "must be 'true' or 'false'"},
		{name: "boolean rejects an enum constant", setting: "llm_proxy_partner_powered", value: "ALLOW_ALL", wantErr: "must be 'true' or 'false'"},
		{
			name: "restrict workspace admins allow all", setting: "restrict_workspace_admins", value: "ALLOW_ALL",
			wantStatus: settings.RestrictWorkspaceAdminsMessage_Status_AllowAll,
		},
		{
			name: "restrict workspace admins restricted", setting: "restrict_workspace_admins", value: "RESTRICT_TOKENS_AND_JOB_RUN_AS",
			wantStatus: settings.RestrictWorkspaceAdminsMessage_Status_RestrictTokensAndJobRunAs,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			def := accountSettingRegistry[tt.setting]
			patch, err := buildSettingPatch(tt.setting, def, tt.value)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("buildSettingPatch() error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if deref(patch.Name) != def.apiName {
				t.Errorf("Name = %q, want the API key %q", deref(patch.Name), def.apiName)
			}
			if patch.EffectiveValue != nil {
				t.Errorf("EffectiveValue = %#v, want nil: the effective value is read-only", patch.EffectiveValue)
			}

			switch v := patch.Value.(type) {
			case *settings.Setting_Value_BooleanVal:
				if tt.wantBool == nil {
					t.Fatalf("Value = boolean_val, want %q", tt.wantStatus)
				}
				if v.BooleanVal.Value == nil || *v.BooleanVal.Value != *tt.wantBool {
					t.Errorf("boolean_val = %v, want %v", v.BooleanVal.Value, *tt.wantBool)
				}
			case *settings.Setting_Value_RestrictWorkspaceAdmins:
				if tt.wantStatus == "" {
					t.Fatalf("Value = restrict_workspace_admins, want boolean_val")
				}
				if v.RestrictWorkspaceAdmins.Status != tt.wantStatus {
					t.Errorf("status = %q, want %q", v.RestrictWorkspaceAdmins.Status, tt.wantStatus)
				}
				if v.RestrictWorkspaceAdmins.DisableGovTagCreation != nil {
					t.Errorf("disable_gov_tag_creation = %v, want it left unset", *v.RestrictWorkspaceAdmins.DisableGovTagCreation)
				}
			default:
				t.Fatalf("Value = %#v, want boolean_val or restrict_workspace_admins", patch.Value)
			}
		})
	}
}

// TestAccountSettingValue covers value rendering for the kinds the account
// registry uses, through the renderer shared with WorkspaceSetting.
func TestAccountSettingValue(t *testing.T) {
	tests := []struct {
		setting *settings.Setting
		name    string
		want    string
		wantOK  bool
	}{
		{name: "nil setting"},
		{name: "setting without a value", setting: &settings.Setting{Name: new("llm_proxy_partner_powered")}},
		{
			name: "stored boolean",
			setting: &settings.Setting{
				Value: &settings.Setting_Value_BooleanVal{BooleanVal: settings.BooleanMessage{Value: new(true)}},
			},
			want: "true", wantOK: true,
		},
		{
			name: "effective boolean wins over the stored one",
			setting: &settings.Setting{
				Value:          &settings.Setting_Value_BooleanVal{BooleanVal: settings.BooleanMessage{Value: new(false)}},
				EffectiveValue: &settings.Setting_EffectiveValue_EffectiveBooleanVal{EffectiveBooleanVal: settings.BooleanMessage{Value: new(true)}},
			},
			want: "true", wantOK: true,
		},
		{
			name: "effective boolean without a stored value",
			setting: &settings.Setting{
				EffectiveValue: &settings.Setting_EffectiveValue_EffectiveBooleanVal{EffectiveBooleanVal: settings.BooleanMessage{Value: new(false)}},
			},
			want: "false", wantOK: true,
		},
		{
			name: "stored restrict workspace admins",
			setting: &settings.Setting{Value: &settings.Setting_Value_RestrictWorkspaceAdmins{
				RestrictWorkspaceAdmins: settings.RestrictWorkspaceAdminsMessage{Status: settings.RestrictWorkspaceAdminsMessage_Status_RestrictTokensAndJobRunAs},
			}},
			want: "RESTRICT_TOKENS_AND_JOB_RUN_AS", wantOK: true,
		},
		{
			name: "effective restrict workspace admins wins over the stored one",
			setting: &settings.Setting{
				Value: &settings.Setting_Value_RestrictWorkspaceAdmins{
					RestrictWorkspaceAdmins: settings.RestrictWorkspaceAdminsMessage{Status: settings.RestrictWorkspaceAdminsMessage_Status_AllowAll},
				},
				EffectiveValue: &settings.Setting_EffectiveValue_EffectiveRestrictWorkspaceAdmins{
					EffectiveRestrictWorkspaceAdmins: settings.RestrictWorkspaceAdminsMessage{Status: settings.RestrictWorkspaceAdminsMessage_Status_RestrictTokensAndJobRunAs},
				},
			},
			want: "RESTRICT_TOKENS_AND_JOB_RUN_AS", wantOK: true,
		},
		{
			// The account API can answer with a message this resource does not
			// render (Personal Compute is not registered): no value, not a panic.
			name: "unrendered message",
			setting: &settings.Setting{Value: &settings.Setting_Value_PersonalCompute{
				PersonalCompute: settings.PersonalComputeMessage{Value: settings.PersonalComputeMessage_PersonalComputeMessageEnum_On},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := settingValue(tt.setting)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("settingValue() = (%q, %v), want (%q, %v)", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

// TestAccountSettingDefaultState guards the never-written-setting contract:
// the setting exists at its server-side default, so the state serializes with
// _exist true and an explicit empty value.
func TestAccountSettingDefaultState(t *testing.T) {
	state := accountSettingDefaultState("restrict_workspace_admins")

	if state.SettingName != "restrict_workspace_admins" {
		t.Errorf("SettingName = %q, want %q", state.SettingName, "restrict_workspace_admins")
	}
	assertExistTrue(t, state.Exist)

	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if exist, ok := m["_exist"]; !ok || exist != true {
		t.Errorf("_exist = %v (present=%v), want true", exist, ok)
	}
	if value, ok := m["value"]; !ok || value != "" {
		t.Errorf("value = %v (present=%v), want explicit empty string", value, ok)
	}
	if _, ok := m["etag"]; ok {
		t.Error("AccountSetting has no etag property")
	}
	if len(m) != 3 {
		t.Errorf("serialized state = %s, want exactly _exist, setting_name and value", raw)
	}
}

// TestProjectAccountSettingUpdate checks the what-if projection: the predicted
// value is the one Set's patch carries, in the form Get reports it.
func TestProjectAccountSettingUpdate(t *testing.T) {
	tests := []struct {
		name      string
		setting   string
		value     string
		wantValue string
	}{
		{name: "boolean", setting: "llm_proxy_partner_powered", value: "false", wantValue: "false"},
		{name: "boolean is predicted in canonical form", setting: "port_fwd_serverless_enabled", value: "TRUE", wantValue: "true"},
		{name: "boolean shorthand is predicted in canonical form", setting: "llm_proxy_partner_powered_enforce", value: "0", wantValue: "false"},
		{name: "enum", setting: "restrict_workspace_admins", value: "RESTRICT_TOKENS_AND_JOB_RUN_AS", wantValue: "RESTRICT_TOKENS_AND_JOB_RUN_AS"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := AccountSettingState{SettingName: tt.setting, Value: tt.value}
			patch, err := buildSettingPatch(tt.setting, accountSettingRegistry[tt.setting], tt.value)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			projected := projectAccountSettingUpdate(&desired, patch)

			if projected.SettingName != tt.setting {
				t.Errorf("SettingName = %q, want %q", projected.SettingName, tt.setting)
			}
			if projected.Value != tt.wantValue {
				t.Errorf("Value = %q, want %q", projected.Value, tt.wantValue)
			}
			assertExistTrue(t, projected.Exist)
			if desired.Exist != nil || desired.Value != tt.value {
				t.Errorf("SetWhatIf projection must not mutate desired: %+v", desired)
			}
		})
	}

	t.Run("a patch without a value falls back to the desired value", func(t *testing.T) {
		desired := AccountSettingState{SettingName: "llm_proxy_partner_powered", Value: "true"}
		projected := projectAccountSettingUpdate(&desired, &settings.Setting{Name: new("llm_proxy_partner_powered")})
		if projected.Value != "true" {
			t.Errorf("Value = %q, want the desired value", projected.Value)
		}
		assertExistTrue(t, projected.Exist)
	})
}

// TestAccountSettingInputValidation exercises the handler paths that reject
// input before any client is created, so no Databricks call is made.
func TestAccountSettingInputValidation(t *testing.T) {
	h := &AccountSettingHandler{}
	ctx := context.Background()

	tests := []struct {
		name        string
		state       AccountSettingState
		wantMessage string
	}{
		{name: "missing setting_name", state: AccountSettingState{Value: "true"}, wantMessage: "setting_name"},
		{name: "unsupported setting_name", state: AccountSettingState{SettingName: "default_namespace", Value: "main"}, wantMessage: "unsupported setting_name"},
	}
	for _, tt := range tests {
		t.Run("get "+tt.name, func(t *testing.T) {
			_, err := h.Get(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
		})
		t.Run("set "+tt.name, func(t *testing.T) {
			_, err := h.Set(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
		})
		t.Run("what-if "+tt.name, func(t *testing.T) {
			_, err := h.SetWhatIf(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
		})
		t.Run("delete "+tt.name, func(t *testing.T) {
			assertInvalidInputContains(t, h.Delete(ctx, tt.state), tt.wantMessage)
		})
		t.Run("delete what-if "+tt.name, func(t *testing.T) {
			messages, err := h.DeleteWhatIf(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
			if messages != nil {
				t.Errorf("messages = %v, want none on a validation error", messages)
			}
		})
	}

	writes := []struct {
		name        string
		state       AccountSettingState
		wantMessage string
	}{
		{name: "missing value", state: AccountSettingState{SettingName: "llm_proxy_partner_powered"}, wantMessage: "value"},
		{name: "non-boolean value", state: AccountSettingState{SettingName: "llm_proxy_partner_powered", Value: "enabled"}, wantMessage: "must be 'true' or 'false'"},
	}
	for _, tt := range writes {
		t.Run("set "+tt.name, func(t *testing.T) {
			_, err := h.Set(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
		})
		t.Run("what-if "+tt.name, func(t *testing.T) {
			_, err := h.SetWhatIf(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.wantMessage)
		})
	}
}

func assertInvalidInputContains(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an invalid-input error containing %q, got nil", want)
	}
	assertInvalidInput(t, err)
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not contain %q", err.Error(), want)
	}
}

// TestAccountSettingDeleteIsNoOp: a setting always exists, so deleting a
// supported setting succeeds without creating a client or calling the API.
func TestAccountSettingDeleteIsNoOp(t *testing.T) {
	h := &AccountSettingHandler{}
	for _, name := range settingNames(accountSettingRegistry) {
		t.Run(name, func(t *testing.T) {
			state := AccountSettingState{SettingName: name}
			state.SetExist(false)
			if err := h.Delete(context.Background(), state); err != nil {
				t.Errorf("Delete() = %v, want nil", err)
			}
			// The what-if of a no-op predicts no change and, like Delete,
			// needs no client.
			messages, err := h.DeleteWhatIf(context.Background(), state)
			if err != nil {
				t.Errorf("DeleteWhatIf() error = %v, want nil", err)
			}
			if len(messages) != 0 {
				t.Errorf("DeleteWhatIf() = %v, want no messages for a no-op", messages)
			}
		})
	}
}

func TestAccountSettingExportName(t *testing.T) {
	if got := (AccountSettingState{SettingName: "restrict_workspace_admins", Value: "ALLOW_ALL"}).ExportName(); got != "restrict_workspace_admins" {
		t.Errorf("ExportName() = %q, want the setting name", got)
	}
	if got := (AccountSettingState{}).ExportName(); got != "" {
		t.Errorf("ExportName() = %q, want empty for a state without a name", got)
	}
}
