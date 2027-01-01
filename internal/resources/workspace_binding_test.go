package resources

import (
	"errors"
	"slices"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/workspacebindings/v1"
)

func existingWorkspaceBinding(bindingType string) WorkspaceBindingState {
	state := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42, BindingType: bindingType}
	state.SetExist(true)
	return state
}

func absentWorkspaceBinding() WorkspaceBindingState {
	state := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42}
	state.SetExist(false)
	return state
}

func TestValidateWorkspaceBinding(t *testing.T) {
	tests := []struct {
		name    string
		state   WorkspaceBindingState
		wantErr bool
	}{
		{name: "complete identity", state: WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42}},
		{name: "missing securable type", state: WorkspaceBindingState{SecurableName: "main", WorkspaceID: 42}, wantErr: true},
		{name: "missing securable name", state: WorkspaceBindingState{SecurableType: "catalog", WorkspaceID: 42}, wantErr: true},
		{name: "missing workspace id", state: WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateWorkspaceBinding(&tt.state)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				var exitErr *dsc.ExitCodeError
				if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
					t.Errorf("err = %v, want invalid-input exit code", err)
				}
			}
		})
	}
}

func TestWorkspaceBindingEffectiveType(t *testing.T) {
	readOnly := string(workspacebindings.BindingType_BindingTypeReadOnly)
	tests := []struct {
		name    string
		desired string
		want    string
		current WorkspaceBindingState
	}{
		{name: "desired wins", desired: readOnly, current: existingWorkspaceBinding(workspaceBindingDefaultType), want: readOnly},
		{name: "empty desired keeps current", current: existingWorkspaceBinding(readOnly), want: readOnly},
		{name: "empty desired on create uses default", current: absentWorkspaceBinding(), want: workspaceBindingDefaultType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42, BindingType: tt.desired}
			if got := workspaceBindingEffectiveType(&desired, &tt.current); got != tt.want {
				t.Errorf("effective type = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBuildWorkspaceBindingRequests(t *testing.T) {
	state := existingWorkspaceBinding("BINDING_TYPE_READ_ONLY")

	add := buildWorkspaceBindingAddRequest(&state, "BINDING_TYPE_READ_WRITE")
	if deref(add.SecurableType) != "catalog" || deref(add.SecurableFullName) != "main" {
		t.Errorf("add securable = %q/%q", deref(add.SecurableType), deref(add.SecurableFullName))
	}
	if len(add.Add) != 1 || len(add.Remove) != 0 {
		t.Fatalf("add request must add exactly one binding and remove none: %+v", add)
	}
	if deref(add.Add[0].WorkspaceId) != 42 || add.Add[0].BindingType != "BINDING_TYPE_READ_WRITE" {
		t.Errorf("added binding = %+v", add.Add[0])
	}

	remove := buildWorkspaceBindingRemoveRequest(&state)
	if len(remove.Remove) != 1 || len(remove.Add) != 0 {
		t.Fatalf("remove request must remove exactly one binding and add none: %+v", remove)
	}
	if deref(remove.Remove[0].WorkspaceId) != 42 || remove.Remove[0].BindingType != "BINDING_TYPE_READ_ONLY" {
		t.Errorf("removed binding = %+v", remove.Remove[0])
	}
}

func TestFindWorkspaceBinding(t *testing.T) {
	bindings := []*workspacebindings.WorkspaceBindingInfo{
		{WorkspaceId: new(int64(7)), BindingType: workspacebindings.BindingType_BindingTypeReadWrite},
		{WorkspaceId: new(int64(42)), BindingType: workspacebindings.BindingType_BindingTypeReadOnly},
	}

	state, ok := findWorkspaceBinding("catalog", "main", 42, bindings)
	if !ok {
		t.Fatalf("binding of workspace 42 not found")
	}
	if state.SecurableType != "catalog" || state.SecurableName != "main" || state.WorkspaceID != 42 || state.BindingType != "BINDING_TYPE_READ_ONLY" {
		t.Errorf("state = %+v", state)
	}
	assertExistTrue(t, state.Exist)

	if _, ok := findWorkspaceBinding("catalog", "main", 99, bindings); ok {
		t.Errorf("workspace 99 is not bound and must not be found")
	}
	if _, ok := findWorkspaceBinding("catalog", "main", 42, nil); ok {
		t.Errorf("an empty binding list must not match")
	}
}

func TestProjectWorkspaceBinding(t *testing.T) {
	t.Run("create defaults to read-write", func(t *testing.T) {
		desired := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42}
		current := absentWorkspaceBinding()
		projected := projectWorkspaceBinding(&desired, &current)
		if projected.BindingType != workspaceBindingDefaultType {
			t.Errorf("binding_type = %q, want the default", projected.BindingType)
		}
		if projected.SecurableType != "catalog" || projected.SecurableName != "main" || projected.WorkspaceID != 42 {
			t.Errorf("identity not carried: %+v", projected)
		}
		assertExistTrue(t, projected.Exist)
		if desired.Exist != nil {
			t.Errorf("projection must not mutate desired")
		}
	})

	t.Run("update applies the desired type", func(t *testing.T) {
		desired := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42, BindingType: "BINDING_TYPE_READ_ONLY"}
		current := existingWorkspaceBinding(workspaceBindingDefaultType)
		projected := projectWorkspaceBinding(&desired, &current)
		if projected.BindingType != "BINDING_TYPE_READ_ONLY" {
			t.Errorf("binding_type = %q, want BINDING_TYPE_READ_ONLY", projected.BindingType)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("update without a desired type keeps the current one", func(t *testing.T) {
		desired := WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 42}
		current := existingWorkspaceBinding("BINDING_TYPE_READ_ONLY")
		projected := projectWorkspaceBinding(&desired, &current)
		if projected.BindingType != "BINDING_TYPE_READ_ONLY" {
			t.Errorf("binding_type = %q, want the current BINDING_TYPE_READ_ONLY", projected.BindingType)
		}
	})
}

func TestWorkspaceBindingStateExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state WorkspaceBindingState
	}{
		{
			name:  "securable and workspace",
			state: WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main", WorkspaceID: 1234567890},
			want:  "catalog main workspace 1234567890",
		},
		{
			name:  "binding type is not part of the name",
			state: WorkspaceBindingState{SecurableType: "external_location", SecurableName: "landing", WorkspaceID: 7, BindingType: "BINDING_TYPE_READ_ONLY"},
			want:  "external_location landing workspace 7",
		},
		{
			name:  "no workspace",
			state: WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main"},
			want:  "catalog main",
		},
		{name: "empty state", state: WorkspaceBindingState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWorkspaceBindingDeleteWhatIfRequiresIdentity(t *testing.T) {
	tests := []struct {
		name  string
		state WorkspaceBindingState
	}{
		{"nothing given", WorkspaceBindingState{}},
		{"securable type missing", WorkspaceBindingState{SecurableName: "main", WorkspaceID: 42}},
		{"securable name missing", WorkspaceBindingState{SecurableType: "catalog", WorkspaceID: 42}},
		{"workspace id missing", WorkspaceBindingState{SecurableType: "catalog", SecurableName: "main"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&WorkspaceBindingHandler{}).DeleteWhatIf(t.Context(), tt.state)
			assertUCInvalidInput(t, err)
			if messages != nil {
				t.Errorf("messages = %v, want none on invalid input", messages)
			}
		})
	}
}

// TestWorkspaceBindingListers covers the securable enumeration behind Export:
// the unified credentials list repeats storage credentials, and each name
// must be exported once.
func TestWorkspaceBindingListers(t *testing.T) {
	t.Run("a storage credential is exported once, as a storage credential", func(t *testing.T) {
		listers := workspaceBindingListers(
			ucNames("main"),
			ucNames("landing"),
			ucNames("lake-cred"),
			ucNames("lake-cred", "svc-cred"),
		)
		got, err := collectUCSecurables("WorkspaceBinding", listers)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []ucSecurable{
			{"catalog", "main"},
			{"external_location", "landing"},
			{"storage_credential", "lake-cred"},
			{"credential", "svc-cred"},
		}
		if !slices.Equal(got, want) {
			t.Errorf("securables = %v, want %v", got, want)
		}
	})

	t.Run("a kind that cannot be listed is left out with a warning", func(t *testing.T) {
		log := captureUCLog(t)
		errStorage := errors.New("storage credentials unavailable")
		listers := workspaceBindingListers(
			ucNames("main"),
			ucNames(),
			ucListFailure(errStorage),
			ucNames("svc-cred"),
		)
		got, err := collectUCSecurables("WorkspaceBinding", listers)
		if err != nil {
			t.Fatalf("a partial failure must not fail the export: %v", err)
		}
		want := []ucSecurable{{"catalog", "main"}, {"credential", "svc-cred"}}
		if !slices.Equal(got, want) {
			t.Errorf("securables = %v, want %v", got, want)
		}
		if logged := log.String(); !strings.Contains(logged, "securable_type=storage_credential") {
			t.Errorf("the skipped kind must be reported, got: %s", logged)
		}
	})

	t.Run("every kind failing is an error", func(t *testing.T) {
		errAPI := errors.New("unity catalog unavailable")
		listers := workspaceBindingListers(ucListFailure(errAPI), ucListFailure(errAPI), ucListFailure(errAPI), ucListFailure(errAPI))
		if _, err := collectUCSecurables("WorkspaceBinding", listers); !errors.Is(err, errAPI) {
			t.Errorf("err = %v, want the listing error", err)
		}
	})
}
