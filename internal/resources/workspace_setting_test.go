package resources

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/settings/v2"
)

// TestSettingDefaultState guards the never-written-setting contract: the
// setting exists at its server-side default, so the state must serialize
// with _exist true and an explicit empty value (the Pester suite asserts
// value is not null), while etag stays omitted.
func TestSettingDefaultState(t *testing.T) {
	state := settingDefaultState("default_namespace")

	if state.SettingName != "default_namespace" {
		t.Errorf("SettingName = %q, want %q", state.SettingName, "default_namespace")
	}
	if !state.ShouldExist() {
		t.Error("ShouldExist() = false, want true")
	}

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
		t.Error("etag should be omitted for a never-written setting")
	}
}

func TestSettingRegistryNamesMatchSchemaDescription(t *testing.T) {
	// Every documented setting_name must resolve to a Settings v2 API name.
	documented := []string{
		"aibi_dashboard_embedding_access_policy", "automatic_cluster_update",
		"compliance_security_profile", "dashboard_email_subscriptions",
		"default_namespace", "default_warehouse_id", "disable_legacy_access",
		"disable_legacy_dbfs", "enable_export_notebook",
		"enable_notebook_table_clipboard", "enable_results_downloading",
		"enhanced_security_monitoring", "llm_proxy_partner_powered",
		"repo_allowlist_permission", "restrict_workspace_admins",
		"sql_results_download",
	}
	if len(settingRegistry) != len(documented) {
		t.Errorf("registry has %d entries, want %d", len(settingRegistry), len(documented))
	}
	for _, name := range documented {
		def, ok := settingRegistry[name]
		if !ok || def.apiName == "" {
			t.Errorf("setting %q missing from registry or has no API name", name)
		}
	}
}

// TestSettingRegistryAPINames pins the Settings v2 keys whose spelling differs
// from the resource-facing setting_name, as listed in the Databricks
// "Settings API keys reference".
func TestSettingRegistryAPINames(t *testing.T) {
	want := map[string]string{
		"default_namespace":                      "default_namespace_ws",
		"enhanced_security_monitoring":           "shield_esm_enablement_ws_db",
		"compliance_security_profile":            "shield_csp_enablement_ws_db",
		"aibi_dashboard_embedding_access_policy": "aibi_dash_embed_ws_acc_policy",
		"enable_export_notebook":                 "enableExportNotebook",
		"enable_notebook_table_clipboard":        "enableNotebookTableClipboard",
		"enable_results_downloading":             "enableResultsDownloading",
		"repo_allowlist_permission":              "repo_allowlist_permission",
	}
	for name, apiName := range want {
		if got := settingRegistry[name].apiName; got != apiName {
			t.Errorf("settingRegistry[%q].apiName = %q, want %q", name, got, apiName)
		}
	}
}

func TestSettingValue(t *testing.T) {
	tests := []struct {
		setting *settings.Setting
		name    string
		want    string
		wantOK  bool
	}{
		{name: "nil setting", setting: nil},
		{name: "no value", setting: &settings.Setting{Name: new("x")}},
		{
			name: "effective value wins over stored value",
			setting: &settings.Setting{
				Value:          &settings.Setting_Value_BooleanVal{BooleanVal: settings.BooleanMessage{Value: new(false)}},
				EffectiveValue: &settings.Setting_EffectiveValue_EffectiveBooleanVal{EffectiveBooleanVal: settings.BooleanMessage{Value: new(true)}},
			},
			want: "true", wantOK: true,
		},
		{
			name:    "stored string without effective value",
			setting: &settings.Setting{Value: &settings.Setting_Value_StringVal{StringVal: settings.StringMessage{Value: new("main")}}},
			want:    "main", wantOK: true,
		},
		{
			name:    "effective integer",
			setting: &settings.Setting{EffectiveValue: &settings.Setting_EffectiveValue_EffectiveIntegerVal{EffectiveIntegerVal: settings.IntegerMessage{Value: new(5)}}},
			want:    "5", wantOK: true,
		},
		{
			name: "restrict workspace admins",
			setting: &settings.Setting{EffectiveValue: &settings.Setting_EffectiveValue_EffectiveRestrictWorkspaceAdmins{
				EffectiveRestrictWorkspaceAdmins: settings.RestrictWorkspaceAdminsMessage{Status: settings.RestrictWorkspaceAdminsMessage_Status_AllowAll},
			}},
			want: "ALLOW_ALL", wantOK: true,
		},
		{
			name: "aibi access policy",
			setting: &settings.Setting{Value: &settings.Setting_Value_AibiDashboardEmbeddingAccessPolicy{
				AibiDashboardEmbeddingAccessPolicy: settings.AibiDashboardEmbeddingAccessPolicy{AccessPolicyType: settings.AibiDashboardEmbeddingAccessPolicy_AccessPolicyType_AllowApprovedDomains},
			}},
			want: "ALLOW_APPROVED_DOMAINS", wantOK: true,
		},
		{
			name: "automatic cluster update",
			setting: &settings.Setting{EffectiveValue: &settings.Setting_EffectiveValue_EffectiveAutomaticClusterUpdateWorkspace{
				EffectiveAutomaticClusterUpdateWorkspace: settings.ClusterAutoRestartMessage{Enabled: new(true)},
			}},
			want: "true", wantOK: true,
		},
		{
			name: "effective repo allowlist permission wins over stored value",
			setting: &settings.Setting{
				Value: &settings.Setting_Value_RepoAllowlistPermission{
					RepoAllowlistPermission: settings.ReposAllowListPermissionMessage{Permission: settings.ReposAllowListPermissionMessage_Permission_AllRepos},
				},
				EffectiveValue: &settings.Setting_EffectiveValue_EffectiveRepoAllowlistPermission{
					EffectiveRepoAllowlistPermission: settings.ReposAllowListPermissionMessage{Permission: settings.ReposAllowListPermissionMessage_Permission_AllowlistedCommitPush},
				},
			},
			want: "ALLOWLISTED_COMMIT_PUSH", wantOK: true,
		},
		{
			name: "stored repo allowlist permission",
			setting: &settings.Setting{Value: &settings.Setting_Value_RepoAllowlistPermission{
				RepoAllowlistPermission: settings.ReposAllowListPermissionMessage{Permission: settings.ReposAllowListPermissionMessage_Permission_AllRepos},
			}},
			want: "ALL_REPOS", wantOK: true,
		},
		{
			name:    "boolean message without value reads false",
			setting: &settings.Setting{Value: &settings.Setting_Value_BooleanVal{}},
			want:    "false", wantOK: true,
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

func TestBuildSettingPatch(t *testing.T) {
	t.Run("boolean", func(t *testing.T) {
		s, err := buildSettingPatch("sql_results_download", settingRegistry["sql_results_download"], "true")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(s.Name) != "sql_results_download" {
			t.Errorf("Name = %v, want API name", s.Name)
		}
		v, ok := s.Value.(*settings.Setting_Value_BooleanVal)
		if !ok || !deref(v.BooleanVal.Value) {
			t.Errorf("Value = %#v, want boolean_val true", s.Value)
		}
	})

	t.Run("boolean rejects non-boolean input", func(t *testing.T) {
		if _, err := buildSettingPatch("sql_results_download", settingRegistry["sql_results_download"], "yes"); err == nil {
			t.Error("expected error for non-boolean value")
		}
	})

	t.Run("string uses the API name", func(t *testing.T) {
		s, err := buildSettingPatch("default_namespace", settingRegistry["default_namespace"], "main")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(s.Name) != "default_namespace_ws" {
			t.Errorf("Name = %v, want default_namespace_ws", s.Name)
		}
		v, ok := s.Value.(*settings.Setting_Value_StringVal)
		if !ok || deref(v.StringVal.Value) != "main" {
			t.Errorf("Value = %#v, want string_val main", s.Value)
		}
	})

	t.Run("restrict workspace admins", func(t *testing.T) {
		s, err := buildSettingPatch("restrict_workspace_admins", settingRegistry["restrict_workspace_admins"], "RESTRICT_TOKENS_AND_JOB_RUN_AS")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		v, ok := s.Value.(*settings.Setting_Value_RestrictWorkspaceAdmins)
		if !ok || v.RestrictWorkspaceAdmins.Status != settings.RestrictWorkspaceAdminsMessage_Status_RestrictTokensAndJobRunAs {
			t.Errorf("Value = %#v, want restrict_workspace_admins status", s.Value)
		}
	})

	t.Run("aibi access policy", func(t *testing.T) {
		s, err := buildSettingPatch("aibi_dashboard_embedding_access_policy", settingRegistry["aibi_dashboard_embedding_access_policy"], "DENY_ALL_DOMAINS")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		v, ok := s.Value.(*settings.Setting_Value_AibiDashboardEmbeddingAccessPolicy)
		if !ok || v.AibiDashboardEmbeddingAccessPolicy.AccessPolicyType != settings.AibiDashboardEmbeddingAccessPolicy_AccessPolicyType_DenyAllDomains {
			t.Errorf("Value = %#v, want access policy", s.Value)
		}
	})

	t.Run("automatic cluster update", func(t *testing.T) {
		s, err := buildSettingPatch("automatic_cluster_update", settingRegistry["automatic_cluster_update"], "false")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		v, ok := s.Value.(*settings.Setting_Value_AutomaticClusterUpdateWorkspace)
		if !ok || v.AutomaticClusterUpdateWorkspace.Enabled == nil || *v.AutomaticClusterUpdateWorkspace.Enabled {
			t.Errorf("Value = %#v, want enabled=false", s.Value)
		}
	})

	t.Run("repo allowlist permission", func(t *testing.T) {
		s, err := buildSettingPatch("repo_allowlist_permission", settingRegistry["repo_allowlist_permission"], "ALLOWLISTED_CLONE_COMMIT_PUSH")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(s.Name) != "repo_allowlist_permission" {
			t.Errorf("Name = %v, want repo_allowlist_permission", s.Name)
		}
		v, ok := s.Value.(*settings.Setting_Value_RepoAllowlistPermission)
		if !ok || v.RepoAllowlistPermission.Permission != settings.ReposAllowListPermissionMessage_Permission_AllowlistedCloneCommitPush {
			t.Errorf("Value = %#v, want repo_allowlist_permission permission", s.Value)
		}
	})

	t.Run("integer", func(t *testing.T) {
		s, err := buildSettingPatch("n", settingDef{apiName: "n", kind: settingInteger}, "7")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		v, ok := s.Value.(*settings.Setting_Value_IntegerVal)
		if !ok || deref(v.IntegerVal.Value) != 7 {
			t.Errorf("Value = %#v, want integer_val 7", s.Value)
		}
		if _, err := buildSettingPatch("n", settingDef{apiName: "n", kind: settingInteger}, "x"); err == nil {
			t.Error("expected error for non-integer value")
		}
	})
}

func TestWorkspaceSettingExportName(t *testing.T) {
	if got := (WorkspaceSettingState{SettingName: "default_namespace", Value: "main"}).ExportName(); got != "default_namespace" {
		t.Errorf("ExportName() = %q, want the setting name", got)
	}
	if got := (WorkspaceSettingState{}).ExportName(); got != "" {
		t.Errorf("ExportName() = %q, want empty for a state without a name", got)
	}
}

// TestWorkspaceSettingDeleteIsNoOp: a setting cannot be removed, so Delete
// and its what-if succeed without creating a client, and the what-if predicts
// no change.
func TestWorkspaceSettingDeleteIsNoOp(t *testing.T) {
	h := &WorkspaceSettingHandler{}
	ctx := context.Background()

	for _, name := range append([]string{""}, allSettingNames()...) {
		state := WorkspaceSettingState{SettingName: name}
		state.SetExist(false)
		if err := h.Delete(ctx, state); err != nil {
			t.Errorf("Delete(%q) = %v, want nil", name, err)
		}
		messages, err := h.DeleteWhatIf(ctx, state)
		if err != nil {
			t.Errorf("DeleteWhatIf(%q) error = %v, want nil", name, err)
		}
		if len(messages) != 0 {
			t.Errorf("DeleteWhatIf(%q) = %v, want no messages for a no-op", name, messages)
		}
	}
}

// captureTraces redirects the resource logger into a buffer at WARN level
// for the duration of a test.
func captureTraces(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	dsc.Logger.SetOutput(&buf)
	dsc.Logger.SetLevel(dsc.TraceWarn)
	t.Cleanup(func() {
		dsc.Logger.SetOutput(os.Stderr)
		dsc.Logger.SetLevel(dsc.ParseTraceLevel(os.Getenv("DSC_TRACE_LEVEL")))
	})
	return &buf
}

// TestSettleSettingExport: settings are read one by one, so "nothing could be
// read" is the export failing as a whole, while single unreadable settings
// are reported as warnings and left out.
func TestSettleSettingExport(t *testing.T) {
	denied := errors.New("permission denied")
	unavailable := errors.New("setting is not available")

	t.Run("no failures", func(t *testing.T) {
		traces := captureTraces(t)
		if err := settleSettingExport("WorkspaceSetting", 3, nil); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
		if traces.Len() != 0 {
			t.Errorf("unexpected traces: %s", traces)
		}
	})

	t.Run("nothing readable is an error carrying the first cause", func(t *testing.T) {
		traces := captureTraces(t)
		err := settleSettingExport("WorkspaceSetting", 0, []settingExportFailure{
			{name: "default_namespace", err: denied},
			{name: "disable_legacy_dbfs", err: unavailable},
		})
		if !errors.Is(err, denied) {
			t.Fatalf("err = %v, want it to wrap the first failure", err)
		}
		if !strings.Contains(err.Error(), "default_namespace") {
			t.Errorf("err = %q, want it to name the setting", err)
		}
		if traces.Len() != 0 {
			t.Errorf("a failed export must not also warn per setting: %s", traces)
		}
	})

	t.Run("partly readable warns and continues", func(t *testing.T) {
		traces := captureTraces(t)
		err := settleSettingExport("AccountSetting", 2, []settingExportFailure{
			{name: "restrict_workspace_admins", err: denied},
			{name: "disable_legacy_features", err: unavailable},
		})
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		lines := strings.Split(strings.TrimSpace(traces.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("got %d trace lines, want one warning per unreadable setting: %s", len(lines), traces)
		}
		for i, want := range []string{
			"AccountSetting: skipped setting_name=restrict_workspace_admins during export: permission denied",
			"AccountSetting: skipped setting_name=disable_legacy_features during export: setting is not available",
		} {
			var trace map[string]string
			if err := json.Unmarshal([]byte(lines[i]), &trace); err != nil {
				t.Fatalf("trace line %q is not JSON: %v", lines[i], err)
			}
			if trace["warn"] != want {
				t.Errorf("warning = %q, want %q", trace["warn"], want)
			}
		}
	})
}
