package resources

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/globalinitscripts/v2"
)

// globalInitScriptTestBody is a script body and its Base64 form.
const globalInitScriptTestBody = "#!/bin/bash\necho hello\n"

var globalInitScriptTestBase64 = base64.StdEncoding.EncodeToString([]byte(globalInitScriptTestBody))

func assertGlobalInitScriptInvalidInput(t *testing.T, err error) {
	t.Helper()
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
		t.Errorf("err = %v, want an invalid-input exit code error", err)
	}
}

func TestDecodeGlobalInitScript(t *testing.T) {
	data, err := decodeGlobalInitScript(globalInitScriptTestBase64)
	if err != nil || string(data) != globalInitScriptTestBody {
		t.Errorf("decode = %q, %v", data, err)
	}

	_, err = decodeGlobalInitScript("not base64!")
	if err == nil {
		t.Fatalf("invalid Base64 must be rejected")
	}
	assertGlobalInitScriptInvalidInput(t, err)
}

func TestGlobalInitScriptToState(t *testing.T) {
	state := globalInitScriptToState(&globalInitScriptWithContent{
		ScriptID:  "ABC",
		Name:      "s",
		Script:    globalInitScriptTestBase64,
		Position:  new(0),
		Enabled:   new(true),
		CreatedBy: "a@example.com",
		UpdatedBy: "b@example.com",
	})

	assertExistTrue(t, state.Exist)
	if state.ScriptID != "ABC" || state.Name != "s" || state.Script != globalInitScriptTestBase64 || !state.Enabled {
		t.Errorf("fields not mapped: %+v", state)
	}
	if state.Position == nil || *state.Position != 0 {
		t.Errorf("position 0 must survive as a non-nil pointer")
	}
	if state.CreatedBy != "a@example.com" || state.UpdatedBy != "b@example.com" {
		t.Errorf("read-only fields not mapped: %+v", state)
	}
}

func TestGlobalInitScriptDetailsToState(t *testing.T) {
	state := globalInitScriptDetailsToState(&globalinitscripts.GlobalInitScriptDetails{
		ScriptId:  new("ABC"),
		Name:      new("s"),
		Position:  new(3),
		Enabled:   new(false),
		CreatedBy: new("a@example.com"),
	})

	assertExistTrue(t, state.Exist)
	if state.ScriptID != "ABC" || state.Name != "s" || deref(state.Position) != 3 || state.Enabled {
		t.Errorf("fields not mapped: %+v", state)
	}
	if state.Script != "" {
		t.Errorf("list entries carry no script body, got %q", state.Script)
	}
}

func TestBuildGlobalInitScriptCreateRequest(t *testing.T) {
	t.Run("disabled script without position", func(t *testing.T) {
		desired := GlobalInitScriptState{Name: "s", Script: globalInitScriptTestBase64}
		req, err := buildGlobalInitScriptCreateRequest(&desired)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(req.Name) != "s" || string(req.Script) != globalInitScriptTestBody {
			t.Errorf("name or script not mapped: %+v", req)
		}
		if req.Enabled == nil || *req.Enabled {
			t.Errorf("enabled=false must be sent explicitly")
		}
		if req.Position != nil {
			t.Errorf("an absent position must be omitted so the server appends the script")
		}
	})

	t.Run("position zero is sent", func(t *testing.T) {
		desired := GlobalInitScriptState{Name: "s", Script: globalInitScriptTestBase64, Position: new(0), Enabled: true}
		req, err := buildGlobalInitScriptCreateRequest(&desired)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.Position == nil || *req.Position != 0 || !deref(req.Enabled) {
			t.Errorf("position 0 and enabled must be sent: %+v", req)
		}
	})

	t.Run("invalid Base64", func(t *testing.T) {
		desired := GlobalInitScriptState{Name: "s", Script: "%%%"}
		_, err := buildGlobalInitScriptCreateRequest(&desired)
		if err == nil {
			t.Fatalf("invalid Base64 must be rejected")
		}
		assertGlobalInitScriptInvalidInput(t, err)
	})
}

func TestBuildGlobalInitScriptUpdateRequest(t *testing.T) {
	merged := GlobalInitScriptState{ScriptID: "ABC", Name: "s", Script: globalInitScriptTestBase64, Position: new(2)}
	req, err := buildGlobalInitScriptUpdateRequest(&merged)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deref(req.ScriptId) != "ABC" || deref(req.Name) != "s" || string(req.Script) != globalInitScriptTestBody {
		t.Errorf("required update fields not mapped: %+v", req)
	}
	if deref(req.Position) != 2 {
		t.Errorf("position not mapped: %+v", req)
	}
	if req.Enabled == nil || *req.Enabled {
		t.Errorf("enabled=false must be sent explicitly")
	}

	merged.Script = "%%%"
	if _, err := buildGlobalInitScriptUpdateRequest(&merged); err == nil {
		t.Errorf("invalid Base64 must be rejected")
	}
}

func TestProjectGlobalInitScriptCreate(t *testing.T) {
	desired := GlobalInitScriptState{
		ScriptID:  "ignored",
		Name:      "s",
		Script:    globalInitScriptTestBase64,
		CreatedBy: "x",
		UpdatedBy: "y",
		Position:  new(1),
		Enabled:   true,
	}

	projected := projectGlobalInitScriptCreate(&desired)

	if projected.ScriptID != "" || projected.CreatedBy != "" || projected.UpdatedBy != "" {
		t.Errorf("server-computed fields must stay empty on create: %+v", projected)
	}
	if projected.Name != "s" || projected.Script != globalInitScriptTestBase64 || !projected.Enabled || deref(projected.Position) != 1 {
		t.Errorf("desired fields not carried: %+v", projected)
	}
	assertExistTrue(t, projected.Exist)
	if desired.Exist != nil {
		t.Errorf("projection must not mutate desired")
	}
	*projected.Position = 9
	if *desired.Position != 1 {
		t.Errorf("projection aliases desired.Position")
	}

	t.Run("absent position stays unknown", func(t *testing.T) {
		projected := projectGlobalInitScriptCreate(&GlobalInitScriptState{Name: "s", Script: globalInitScriptTestBase64})
		if projected.Position != nil {
			t.Errorf("the server picks the position; the projection must leave it empty")
		}
	})
}

func TestProjectGlobalInitScriptUpdate(t *testing.T) {
	otherScript := base64.StdEncoding.EncodeToString([]byte("echo other\n"))
	current := GlobalInitScriptState{
		ScriptID:  "ABC",
		Name:      "old",
		Script:    globalInitScriptTestBase64,
		CreatedBy: "a@example.com",
		UpdatedBy: "b@example.com",
		Position:  new(4),
		Enabled:   true,
	}

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		desired := GlobalInitScriptState{ScriptID: "ABC", Enabled: true}
		projected := projectGlobalInitScriptUpdate(&desired, &current)

		if projected.Name != "old" || projected.Script != globalInitScriptTestBase64 || deref(projected.Position) != 4 {
			t.Errorf("fallback to current failed: %+v", projected)
		}
		if projected.ScriptID != "ABC" || projected.CreatedBy != "a@example.com" || projected.UpdatedBy != "b@example.com" {
			t.Errorf("id and read-only fields must carry over: %+v", projected)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("non-empty desired fields win", func(t *testing.T) {
		desired := GlobalInitScriptState{Name: "new", Script: otherScript, Position: new(0), Enabled: true}
		projected := projectGlobalInitScriptUpdate(&desired, &current)

		if projected.Name != "new" || projected.Script != otherScript {
			t.Errorf("desired overlay failed: %+v", projected)
		}
		if projected.Position == nil || *projected.Position != 0 {
			t.Errorf("an explicit position 0 must win over the current position")
		}
	})

	t.Run("enabled is always taken from desired", func(t *testing.T) {
		desired := GlobalInitScriptState{ScriptID: "ABC"}
		projected := projectGlobalInitScriptUpdate(&desired, &current)
		if projected.Enabled {
			t.Errorf("Enabled = true, want false (always sent by the update request)")
		}
	})

	t.Run("update request built from the projection carries the current script", func(t *testing.T) {
		desired := GlobalInitScriptState{ScriptID: "ABC", Enabled: true}
		merged := projectGlobalInitScriptUpdate(&desired, &current)
		req, err := buildGlobalInitScriptUpdateRequest(&merged)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(req.Name) != "old" || string(req.Script) != globalInitScriptTestBody || deref(req.Position) != 4 {
			t.Errorf("update request = %+v", req)
		}
	})

	if current.Name != "old" || *current.Position != 4 {
		t.Errorf("projection mutated current: %+v", current)
	}
}

func TestValidateGlobalInitScriptCreate(t *testing.T) {
	tests := []struct {
		name    string
		state   GlobalInitScriptState
		wantErr bool
	}{
		{name: "name and script", state: GlobalInitScriptState{Name: "s", Script: globalInitScriptTestBase64}},
		{name: "missing script", state: GlobalInitScriptState{Name: "s"}, wantErr: true},
		{name: "missing name", state: GlobalInitScriptState{Script: globalInitScriptTestBase64}, wantErr: true},
		{name: "script is not Base64", state: GlobalInitScriptState{Name: "s", Script: "#!/bin/bash"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGlobalInitScriptCreate(&tt.state)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				assertGlobalInitScriptInvalidInput(t, err)
			}
		})
	}
}

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = GlobalInitScriptState{}
	_ dsc.ExportNamer = &GlobalInitScriptState{}
)

func TestGlobalInitScriptExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state GlobalInitScriptState
	}{
		{name: "name wins over id", state: GlobalInitScriptState{ScriptID: "0A1B2C3D", Name: "install-agent"}, want: "install-agent"},
		{name: "id when the script has no name", state: GlobalInitScriptState{ScriptID: "0A1B2C3D"}, want: "0A1B2C3D"},
		{name: "empty state", state: GlobalInitScriptState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGlobalInitScriptInputKey(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state GlobalInitScriptState
	}{
		{name: "id wins over name", state: GlobalInitScriptState{ScriptID: "0A1B2C3D", Name: "install-agent"}, want: "script_id=0A1B2C3D"},
		{name: "name when there is no id", state: GlobalInitScriptState{Name: "install-agent"}, want: "name=install-agent"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := globalInitScriptInputKey(&tt.state); got != tt.want {
				t.Errorf("globalInitScriptInputKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestGlobalInitScriptDeleteWhatIfValidation(t *testing.T) {
	messages, err := (&GlobalInitScriptHandler{}).DeleteWhatIf(t.Context(), GlobalInitScriptState{Enabled: true})
	if messages != nil {
		t.Errorf("messages = %v, want none for invalid input", messages)
	}
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
		t.Fatalf("error = %v, want invalid-input exit code", err)
	}
	if !strings.Contains(err.Error(), "script_id or name") {
		t.Errorf("error = %q, want it to name the identifying properties", err)
	}
}
