package resources

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
)

func assignmentEntry(principalID int64, name any, permissions ...accessmanagement.WorkspacePermission) accessmanagement.WorkspacePermissionAssignmentOutput {
	principal := &accessmanagement.PrincipalOutput{PrincipalId: new(principalID)}
	switch n := name.(type) {
	case *accessmanagement.PrincipalOutput_PrincipalName_UserName:
		principal.PrincipalName = n
	case *accessmanagement.PrincipalOutput_PrincipalName_GroupName:
		principal.PrincipalName = n
	case *accessmanagement.PrincipalOutput_PrincipalName_ServicePrincipalName:
		principal.PrincipalName = n
	}
	return accessmanagement.WorkspacePermissionAssignmentOutput{Principal: principal, Permissions: permissions}
}

func assignedUser(principalID int64, name string, permissions ...accessmanagement.WorkspacePermission) accessmanagement.WorkspacePermissionAssignmentOutput {
	return assignmentEntry(principalID, &accessmanagement.PrincipalOutput_PrincipalName_UserName{UserName: name}, permissions...)
}

func assignedGroup(principalID int64, name string, permissions ...accessmanagement.WorkspacePermission) accessmanagement.WorkspacePermissionAssignmentOutput {
	return assignmentEntry(principalID, &accessmanagement.PrincipalOutput_PrincipalName_GroupName{GroupName: name}, permissions...)
}

func assignedServicePrincipal(principalID int64, name string, permissions ...accessmanagement.WorkspacePermission) accessmanagement.WorkspacePermissionAssignmentOutput {
	return assignmentEntry(principalID, &accessmanagement.PrincipalOutput_PrincipalName_ServicePrincipalName{ServicePrincipalName: name}, permissions...)
}

// assertInvalidInput checks err against the expectation: nil when no message
// is wanted, otherwise an invalid-input exit code error containing it.
func assertAssignmentInvalidInput(t *testing.T, err error, wantMessage string) {
	t.Helper()
	if wantMessage == "" {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("expected an error containing %q, got nil", wantMessage)
	}
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
		t.Errorf("error %v is not an invalid-input exit code error", err)
	}
	if !strings.Contains(err.Error(), wantMessage) {
		t.Errorf("error = %q, want it to contain %q", err.Error(), wantMessage)
	}
}

func TestValidateWorkspaceAssignmentIdentity(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		state       WorkspaceAssignmentState
	}{
		{
			name:  "workspace and principal id",
			state: WorkspaceAssignmentState{WorkspaceID: 1, PrincipalID: 2},
		},
		{
			name:  "workspace and user name",
			state: WorkspaceAssignmentState{WorkspaceID: 1, UserName: "u@example.com"},
		},
		{
			name:  "workspace and group name",
			state: WorkspaceAssignmentState{WorkspaceID: 1, GroupName: "data-engineers"},
		},
		{
			name:  "workspace and service principal name",
			state: WorkspaceAssignmentState{WorkspaceID: 1, ServicePrincipalName: "app-id"},
		},
		{
			name:  "principal id together with one name, as export emits",
			state: WorkspaceAssignmentState{WorkspaceID: 1, PrincipalID: 2, GroupName: "data-engineers"},
		},
		{
			name:        "missing workspace id",
			state:       WorkspaceAssignmentState{GroupName: "data-engineers"},
			wantMessage: "workspace_id",
		},
		{
			name:        "negative workspace id",
			state:       WorkspaceAssignmentState{WorkspaceID: -1, GroupName: "data-engineers"},
			wantMessage: "workspace_id",
		},
		{
			name:        "no principal",
			state:       WorkspaceAssignmentState{WorkspaceID: 1},
			wantMessage: "at least one of principal_id, user_name, group_name, or service_principal_name",
		},
		{
			name:        "negative principal id",
			state:       WorkspaceAssignmentState{WorkspaceID: 1, PrincipalID: -2, GroupName: "data-engineers"},
			wantMessage: "principal_id must be a positive integer",
		},
		{
			name:        "user and group",
			state:       WorkspaceAssignmentState{WorkspaceID: 1, UserName: "u@example.com", GroupName: "data-engineers"},
			wantMessage: "only one of user_name, group_name, or service_principal_name",
		},
		{
			name:        "group and service principal",
			state:       WorkspaceAssignmentState{WorkspaceID: 1, GroupName: "data-engineers", ServicePrincipalName: "app-id"},
			wantMessage: "only one of user_name, group_name, or service_principal_name",
		},
		{
			name:        "all three names",
			state:       WorkspaceAssignmentState{WorkspaceID: 1, UserName: "u", GroupName: "g", ServicePrincipalName: "s"},
			wantMessage: "only one of user_name, group_name, or service_principal_name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertAssignmentInvalidInput(t, validateWorkspaceAssignmentIdentity(&tt.state), tt.wantMessage)
		})
	}
}

func TestValidateWorkspaceAssignmentPermissions(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		permissions []string
	}{
		{name: "user", permissions: []string{"USER"}},
		{name: "admin", permissions: []string{"ADMIN"}},
		{name: "both", permissions: []string{"ADMIN", "USER"}},
		{name: "nil", permissions: nil, wantMessage: "missing required field(s): permissions"},
		{name: "empty", permissions: []string{}, wantMessage: "missing required field(s): permissions"},
		{name: "unknown value", permissions: []string{"CAN_MANAGE"}, wantMessage: `invalid permissions value "CAN_MANAGE"`},
		{name: "case-sensitive", permissions: []string{"user"}, wantMessage: `invalid permissions value "user"`},
		{name: "one valid one unknown", permissions: []string{"USER", "OWNER"}, wantMessage: `invalid permissions value "OWNER"`},
		{name: "empty string value", permissions: []string{""}, wantMessage: `invalid permissions value ""`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertAssignmentInvalidInput(t, validateWorkspaceAssignmentPermissions(tt.permissions), tt.wantMessage)
		})
	}
}

func TestCheckResolvedPrincipal(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		state       WorkspaceAssignmentState
		resolvedID  int64
	}{
		{
			name:       "name only",
			state:      WorkspaceAssignmentState{GroupName: "data-engineers"},
			resolvedID: 42,
		},
		{
			name:       "principal id agrees with the name",
			state:      WorkspaceAssignmentState{PrincipalID: 42, GroupName: "data-engineers"},
			resolvedID: 42,
		},
		{
			name:        "principal id names another principal",
			state:       WorkspaceAssignmentState{PrincipalID: 7, GroupName: "data-engineers"},
			resolvedID:  42,
			wantMessage: "principal_id=7 does not match group_name=data-engineers, which resolves to principal_id=42",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertAssignmentInvalidInput(t, checkResolvedPrincipal(&tt.state, tt.resolvedID), tt.wantMessage)
		})
	}
}

func TestPrincipalNotFoundError(t *testing.T) {
	err := principalNotFoundError(&WorkspaceAssignmentState{WorkspaceID: 1, GroupName: "data-engineers"})
	assertAssignmentInvalidInput(t, err, "account principal not found by group_name=data-engineers")
}

func TestWorkspaceAssignmentPrincipalName(t *testing.T) {
	tests := []struct {
		name      string
		wantKind  string
		wantValue string
		wantKey   string
		state     WorkspaceAssignmentState
	}{
		{
			name:      "user",
			state:     WorkspaceAssignmentState{WorkspaceID: 10, UserName: "u@example.com"},
			wantKind:  "user_name",
			wantValue: "u@example.com",
			wantKey:   "workspace_id=10 user_name=u@example.com",
		},
		{
			name:      "group",
			state:     WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers"},
			wantKind:  "group_name",
			wantValue: "data-engineers",
			wantKey:   "workspace_id=10 group_name=data-engineers",
		},
		{
			name:      "service principal",
			state:     WorkspaceAssignmentState{WorkspaceID: 10, ServicePrincipalName: "app-id"},
			wantKind:  "service_principal_name",
			wantValue: "app-id",
			wantKey:   "workspace_id=10 service_principal_name=app-id",
		},
		{
			name:    "principal id only",
			state:   WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42},
			wantKey: "workspace_id=10 principal_id=42",
		},
		{
			name:      "name wins over principal id in the key",
			state:     WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, GroupName: "data-engineers"},
			wantKind:  "group_name",
			wantValue: "data-engineers",
			wantKey:   "workspace_id=10 group_name=data-engineers",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotKind, gotValue := tt.state.principalName()
			if gotKind != tt.wantKind || gotValue != tt.wantValue {
				t.Errorf("principalName() = (%q, %q), want (%q, %q)", gotKind, gotValue, tt.wantKind, tt.wantValue)
			}
			if got := workspaceAssignmentKey(&tt.state); got != tt.wantKey {
				t.Errorf("workspaceAssignmentKey() = %q, want %q", got, tt.wantKey)
			}
		})
	}
}

func TestWorkspaceAssignmentPrincipalNames(t *testing.T) {
	user := assignedUser(1, "u@example.com")
	group := assignedGroup(2, "data-engineers")
	sp := assignedServicePrincipal(3, "app-id")

	tests := []struct {
		principal *accessmanagement.PrincipalOutput
		name      string
		wantUser  string
		wantGroup string
		wantSP    string
	}{
		{name: "user", principal: user.Principal, wantUser: "u@example.com"},
		{name: "group", principal: group.Principal, wantGroup: "data-engineers"},
		{name: "service principal", principal: sp.Principal, wantSP: "app-id"},
		{name: "id without a name", principal: &accessmanagement.PrincipalOutput{PrincipalId: new(int64(4))}},
		{name: "nil principal", principal: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotUser, gotGroup, gotSP := workspaceAssignmentPrincipalNames(tt.principal)
			if gotUser != tt.wantUser || gotGroup != tt.wantGroup || gotSP != tt.wantSP {
				t.Errorf("workspaceAssignmentPrincipalNames() = (%q, %q, %q), want (%q, %q, %q)",
					gotUser, gotGroup, gotSP, tt.wantUser, tt.wantGroup, tt.wantSP)
			}
		})
	}
}

func TestFindWorkspaceAssignment(t *testing.T) {
	const user, admin = accessmanagement.WorkspacePermission_User, accessmanagement.WorkspacePermission_Admin
	assignments := []accessmanagement.WorkspacePermissionAssignmentOutput{
		{Permissions: []accessmanagement.WorkspacePermission{admin}},                                                 // no principal
		{Principal: &accessmanagement.PrincipalOutput{}, Permissions: []accessmanagement.WorkspacePermission{admin}}, // no principal id
		assignedUser(1, "u@example.com", user),
		assignedGroup(2, "data-engineers", admin),
		assignedGroup(3, "no-permissions"),
		assignedServicePrincipal(4, "app-id", user, admin),
	}

	tests := []struct {
		name        string
		wantPerms   []accessmanagement.WorkspacePermission
		principalID int64
		wantFound   bool
	}{
		{name: "user", principalID: 1, wantFound: true, wantPerms: []accessmanagement.WorkspacePermission{user}},
		{name: "group", principalID: 2, wantFound: true, wantPerms: []accessmanagement.WorkspacePermission{admin}},
		{name: "service principal", principalID: 4, wantFound: true, wantPerms: []accessmanagement.WorkspacePermission{user, admin}},
		{name: "listed without permissions is not assigned", principalID: 3},
		{name: "unknown principal", principalID: 99},
		{name: "zero id never matches an entry without id", principalID: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := findWorkspaceAssignment(assignments, tt.principalID)
			if (got != nil) != tt.wantFound {
				t.Fatalf("findWorkspaceAssignment() found = %v, want %v", got != nil, tt.wantFound)
			}
			if got != nil && !slices.Equal(got.Permissions, tt.wantPerms) {
				t.Errorf("permissions = %v, want %v", got.Permissions, tt.wantPerms)
			}
		})
	}

	if got := findWorkspaceAssignment(nil, 1); got != nil {
		t.Errorf("findWorkspaceAssignment(nil) = %v, want nil", got)
	}
}

func TestNormalizeWorkspacePermissions(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{name: "nil", in: nil, want: nil},
		{name: "empty becomes nil", in: []string{}, want: nil},
		{name: "single", in: []string{"USER"}, want: []string{"USER"}},
		{name: "sorted", in: []string{"USER", "ADMIN"}, want: []string{"ADMIN", "USER"}},
		{name: "already sorted", in: []string{"ADMIN", "USER"}, want: []string{"ADMIN", "USER"}},
		{name: "duplicates removed", in: []string{"USER", "ADMIN", "USER"}, want: []string{"ADMIN", "USER"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := slices.Clone(tt.in)
			got := normalizeWorkspacePermissions(tt.in)
			if !slices.Equal(got, tt.want) {
				t.Errorf("normalizeWorkspacePermissions(%v) = %v, want %v", tt.in, got, tt.want)
			}
			if (got == nil) != (tt.want == nil) {
				t.Errorf("normalizeWorkspacePermissions(%v) nil-ness = %v, want %v", tt.in, got == nil, tt.want == nil)
			}
			if !slices.Equal(tt.in, input) {
				t.Errorf("input was modified: %v, want %v", tt.in, input)
			}
		})
	}

	t.Run("sdk enum values", func(t *testing.T) {
		got := normalizeWorkspacePermissions([]accessmanagement.WorkspacePermission{
			accessmanagement.WorkspacePermission_User, accessmanagement.WorkspacePermission_Admin,
		})
		if !slices.Equal(got, []string{"ADMIN", "USER"}) {
			t.Errorf("normalizeWorkspacePermissions(enum) = %v, want [ADMIN USER]", got)
		}
	})
}

func TestToWorkspacePermissions(t *testing.T) {
	got := toWorkspacePermissions([]string{"USER", "ADMIN", "USER"})
	want := []accessmanagement.WorkspacePermission{
		accessmanagement.WorkspacePermission_Admin, accessmanagement.WorkspacePermission_User,
	}
	if !slices.Equal(got, want) {
		t.Errorf("toWorkspacePermissions() = %v, want %v", got, want)
	}
}

// TestWorkspaceAssignmentPermissionSetComparison pins the comparison Test
// performs: desired permissions are normalized before dsc.CompareStates, so
// order and duplicates never count as drift.
func TestWorkspaceAssignmentPermissionSetComparison(t *testing.T) {
	actual := func(permissions ...string) WorkspaceAssignmentState {
		state := WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, GroupName: "data-engineers", Permissions: permissions}
		state.SetExist(true)
		return state
	}

	tests := []struct {
		name    string
		want    []string
		desired WorkspaceAssignmentState
		actual  WorkspaceAssignmentState
	}{
		{
			name:    "same permissions",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER"}},
			actual:  actual("USER"),
		},
		{
			name:    "same permissions in another order",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER", "ADMIN"}},
			actual:  actual("ADMIN", "USER"),
		},
		{
			name:    "duplicates in desired",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER", "USER"}},
			actual:  actual("USER"),
		},
		{
			name:    "different permission",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"ADMIN"}},
			actual:  actual("USER"),
			want:    []string{"permissions"},
		},
		{
			name:    "subset is drift",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER"}},
			actual:  actual("ADMIN", "USER"),
			want:    []string{"permissions"},
		},
		{
			name:    "permissions not specified are not compared",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers"},
			actual:  actual("ADMIN"),
		},
		{
			name:    "resolved principal id in actual is not drift for a name-only desired state",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER"}},
			actual:  actual("USER"),
		},
		{
			name:    "principal id only",
			desired: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, Permissions: []string{"USER"}},
			actual: func() WorkspaceAssignmentState {
				state := WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, Permissions: []string{"USER"}}
				state.SetExist(true)
				return state
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dsc.CompareStates(normalizedWorkspaceAssignmentState(&tt.desired), tt.actual)
			if !slices.Equal(got, tt.want) {
				t.Errorf("differing properties = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNormalizedWorkspaceAssignmentStateKeepsInput(t *testing.T) {
	desired := WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER", "ADMIN"}}
	got := normalizedWorkspaceAssignmentState(&desired)
	if !slices.Equal(got.Permissions, []string{"ADMIN", "USER"}) {
		t.Errorf("normalized permissions = %v, want [ADMIN USER]", got.Permissions)
	}
	if !slices.Equal(desired.Permissions, []string{"USER", "ADMIN"}) {
		t.Errorf("input permissions were modified: %v", desired.Permissions)
	}
	if got.WorkspaceID != 10 || got.GroupName != "data-engineers" {
		t.Errorf("identity changed: %+v", got)
	}
}

func TestProjectWorkspaceAssignmentSet(t *testing.T) {
	tests := []struct {
		name        string
		desired     WorkspaceAssignmentState
		want        WorkspaceAssignmentState
		principalID int64
	}{
		{
			name:        "would create by group name: resolved id is filled in, name is echoed",
			desired:     WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER"}},
			principalID: 42,
			want:        WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, GroupName: "data-engineers", Permissions: []string{"USER"}},
		},
		{
			name:        "would create by principal id: no name is invented",
			desired:     WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, Permissions: []string{"ADMIN"}},
			principalID: 42,
			want:        WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, Permissions: []string{"ADMIN"}},
		},
		{
			name:        "would update: desired permissions replace the current ones in canonical order",
			desired:     WorkspaceAssignmentState{WorkspaceID: 10, UserName: "u@example.com", Permissions: []string{"USER", "ADMIN", "USER"}},
			principalID: 7,
			want:        WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 7, UserName: "u@example.com", Permissions: []string{"ADMIN", "USER"}},
		},
		{
			name:        "service principal",
			desired:     WorkspaceAssignmentState{WorkspaceID: 10, ServicePrincipalName: "app-id", Permissions: []string{"USER"}},
			principalID: 9,
			want:        WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 9, ServicePrincipalName: "app-id", Permissions: []string{"USER"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desiredPermissions := slices.Clone(tt.desired.Permissions)
			got := projectWorkspaceAssignmentSet(&tt.desired, tt.principalID)

			if got.Exist == nil || !*got.Exist {
				t.Errorf("projected state must have _exist true")
			}
			if got.WorkspaceID != tt.want.WorkspaceID || got.PrincipalID != tt.want.PrincipalID ||
				got.UserName != tt.want.UserName || got.GroupName != tt.want.GroupName ||
				got.ServicePrincipalName != tt.want.ServicePrincipalName {
				t.Errorf("identity = %+v, want %+v", got, tt.want)
			}
			if !slices.Equal(got.Permissions, tt.want.Permissions) {
				t.Errorf("permissions = %v, want %v", got.Permissions, tt.want.Permissions)
			}
			if !slices.Equal(tt.desired.Permissions, desiredPermissions) {
				t.Errorf("desired permissions were modified: %v", tt.desired.Permissions)
			}
		})
	}
}

// TestProjectWorkspaceAssignmentSetMatchesGetShape checks the prediction is
// indistinguishable from what Get returns after a real Set: a state built the
// way lookup builds it compares equal in both directions.
func TestProjectWorkspaceAssignmentSetMatchesGetShape(t *testing.T) {
	desired := WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-engineers", Permissions: []string{"USER", "ADMIN"}}

	afterSet := workspaceAssignmentIdentity(&desired)
	afterSet.PrincipalID = 42
	afterSet.Permissions = normalizeWorkspacePermissions([]accessmanagement.WorkspacePermission{
		accessmanagement.WorkspacePermission_Admin, accessmanagement.WorkspacePermission_User,
	})
	afterSet.SetExist(true)

	projected := projectWorkspaceAssignmentSet(&desired, 42)
	if diff := dsc.CompareAllStates(projected, afterSet); len(diff) != 0 {
		t.Errorf("projection differs from the state Get returns after Set: %v", diff)
	}
}

func TestWorkspaceAssignmentsToStates(t *testing.T) {
	const user, admin = accessmanagement.WorkspacePermission_User, accessmanagement.WorkspacePermission_Admin
	failed := assignedGroup(5, "failed", user)
	failed.Error = new("assignment failed")

	got := workspaceAssignmentsToStates(10, []accessmanagement.WorkspacePermissionAssignmentOutput{
		assignedUser(1, "u@example.com", user),
		assignedGroup(2, "data-engineers", user, admin),
		assignedServicePrincipal(3, "app-id", admin),
		assignedGroup(4, "no-permissions"),
		failed,
		{Permissions: []accessmanagement.WorkspacePermission{admin}},
		assignmentEntry(6, nil, user),
	})

	want := []WorkspaceAssignmentState{
		{WorkspaceID: 10, PrincipalID: 1, UserName: "u@example.com", Permissions: []string{"USER"}},
		{WorkspaceID: 10, PrincipalID: 2, GroupName: "data-engineers", Permissions: []string{"ADMIN", "USER"}},
		{WorkspaceID: 10, PrincipalID: 3, ServicePrincipalName: "app-id", Permissions: []string{"ADMIN"}},
		{WorkspaceID: 10, PrincipalID: 6, Permissions: []string{"USER"}},
	}

	if len(got) != len(want) {
		t.Fatalf("got %d states, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].Exist == nil || !*got[i].Exist {
			t.Errorf("state %d must have _exist true", i)
		}
		want[i].SetExist(true)
		if diff := dsc.CompareAllStates(want[i], got[i]); len(diff) != 0 {
			t.Errorf("state %d differs in %v: got %+v, want %+v", i, diff, got[i], want[i])
		}
	}

	// Every exported state must pass identity validation, so it can be fed
	// back to get, set, and delete unchanged.
	for i := range got {
		if err := validateWorkspaceAssignmentIdentity(&got[i]); err != nil {
			t.Errorf("exported state %d is not a valid instance: %v", i, err)
		}
	}

	if states := workspaceAssignmentsToStates(10, nil); states != nil {
		t.Errorf("workspaceAssignmentsToStates(nil) = %v, want nil", states)
	}
}

func TestWorkspaceAssignmentStateJSON(t *testing.T) {
	state := WorkspaceAssignmentState{WorkspaceID: 1234567890123456, PrincipalID: 9876543210987654, GroupName: "data-engineers", Permissions: []string{"USER"}}
	state.SetExist(true)

	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	const want = `{"_exist":true,"group_name":"data-engineers","permissions":["USER"],"workspace_id":1234567890123456,"principal_id":9876543210987654}`
	if string(raw) != want {
		t.Errorf("json = %s, want %s", raw, want)
	}

	var back WorkspaceAssignmentState
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if back.WorkspaceID != state.WorkspaceID || back.PrincipalID != state.PrincipalID {
		t.Errorf("ids did not survive the round trip: %+v", back)
	}

	// A name-only instance never carries principal_id or permissions.
	raw, err = json.Marshal(WorkspaceAssignmentState{WorkspaceID: 1, UserName: "u@example.com"})
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if string(raw) != `{"user_name":"u@example.com","workspace_id":1}` {
		t.Errorf("json = %s", raw)
	}
}

func TestWorkspaceAssignmentSchemaPermissionsEnum(t *testing.T) {
	m := newTestManager(t)

	for _, manifest := range m.Manifests() {
		if manifest.Type != "LibreDsc.Databricks/WorkspaceAssignment" {
			continue
		}
		raw, err := json.Marshal(manifest.Schema.Embedded)
		if err != nil {
			t.Fatalf("failed to marshal schema: %v", err)
		}
		var doc struct {
			Properties struct {
				WorkspaceID struct {
					Type string `json:"type"`
				} `json:"workspace_id"`
				PrincipalID struct {
					Type string `json:"type"`
				} `json:"principal_id"`
				Permissions struct {
					Type  string `json:"type"`
					Items struct {
						Type  string   `json:"type"`
						Enum  []string `json:"enum"`
						AnyOf []struct {
							Type string   `json:"type"`
							Enum []string `json:"enum"`
						} `json:"anyOf"`
					} `json:"items"`
				} `json:"permissions"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("failed to unmarshal schema: %v", err)
		}
		if doc.Properties.WorkspaceID.Type != "integer" || doc.Properties.PrincipalID.Type != "integer" {
			t.Errorf("workspace_id/principal_id types = %q/%q, want integer", doc.Properties.WorkspaceID.Type, doc.Properties.PrincipalID.Type)
		}
		permissions := doc.Properties.Permissions
		if permissions.Type != "array" || permissions.Items.Type != "string" {
			t.Errorf("permissions = %s of %s, want array of string", permissions.Type, permissions.Items.Type)
		}
		// The permission levels are documented as an open enumeration: the
		// schema also validates what the API returns, so a level the API adds
		// later must still validate. Set rejects unknown levels itself.
		if len(permissions.Items.Enum) != 0 {
			t.Errorf("permissions items carry a closed enum %v, want an open one", permissions.Items.Enum)
		}
		anyOf := permissions.Items.AnyOf
		if len(anyOf) != 2 || !slices.Equal(anyOf[0].Enum, []string{"USER", "ADMIN"}) || anyOf[1].Type != "string" {
			t.Errorf("permissions items anyOf = %+v, want [USER ADMIN] next to any string", anyOf)
		}
		return
	}
	t.Fatalf("WorkspaceAssignment manifest not found")
}

func TestWorkspaceAssignmentSchemaOverridesTolerateMissingProperties(t *testing.T) {
	// Must not panic on a schema without the expected shape.
	workspaceAssignmentSchemaOverrides(map[string]any{})
	workspaceAssignmentSchemaOverrides(map[string]any{"properties": map[string]any{}})
	workspaceAssignmentSchemaOverrides(map[string]any{"properties": map[string]any{"permissions": map[string]any{}}})
}

func TestAwaitPrincipal(t *testing.T) {
	oldTimeout, oldInterval := principalLookupTimeout, principalLookupInterval
	principalLookupTimeout, principalLookupInterval = 60*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { principalLookupTimeout, principalLookupInterval = oldTimeout, oldInterval })

	failure := errors.New("lookup failed")
	tests := []struct {
		wantErr   error
		name      string
		foundAt   int // 1-based lookup that finds the principal, 0 for never
		failAt    int // 1-based lookup that fails, 0 for none
		wantCalls int // exact number of lookups, 0 to skip the check
		wantFound bool
	}{
		{name: "found at once", foundAt: 1, wantFound: true, wantCalls: 1},
		{name: "found after the account lists it", foundAt: 3, wantFound: true, wantCalls: 3},
		{name: "never found gives up after the timeout", wantFound: false},
		{name: "a failing lookup is returned", failAt: 2, wantErr: failure, wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			id, found, err := awaitPrincipal(t.Context(), func(context.Context) (int64, bool, error) {
				calls++
				switch calls {
				case tt.failAt:
					return 0, false, failure
				case tt.foundAt:
					return 42, true, nil
				}
				return 0, false, nil
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if found != tt.wantFound {
				t.Errorf("found = %v, want %v", found, tt.wantFound)
			}
			if tt.wantFound && id != 42 {
				t.Errorf("id = %d, want 42", id)
			}
			if tt.wantCalls != 0 && calls != tt.wantCalls {
				t.Errorf("lookups = %d, want %d", calls, tt.wantCalls)
			}
			if !tt.wantFound && tt.wantErr == nil && calls < 2 {
				t.Errorf("lookups = %d, want more than one before giving up", calls)
			}
		})
	}
}

func TestAssignmentStateAfterWrite(t *testing.T) {
	desired := &WorkspaceAssignmentState{WorkspaceID: 7, GroupName: "sales-engineers", Permissions: []string{"USER"}}

	missing, _ := dsc.NotFound(WorkspaceAssignmentState{WorkspaceID: 7, GroupName: "sales-engineers"}, "WorkspaceAssignment", "x")
	got := assignmentStateAfterWrite(missing, desired, 42)
	if !got.ShouldExist() || got.PrincipalID != 42 || got.GroupName != "sales-engineers" || !slices.Equal(got.Permissions, []string{"USER"}) {
		t.Errorf("lagging read was not replaced by the written state: %+v", got)
	}

	read := WorkspaceAssignmentState{WorkspaceID: 7, GroupName: "sales-engineers", PrincipalID: 42, Permissions: []string{"ADMIN"}}
	read.SetExist(true)
	got = assignmentStateAfterWrite(read, desired, 42)
	if !slices.Equal(got.Permissions, []string{"ADMIN"}) {
		t.Errorf("a read that found the assignment must be returned as is: %+v", got)
	}
}

func TestWorkspaceAssignmentExportName(t *testing.T) {
	tests := []struct {
		want  string
		state WorkspaceAssignmentState
	}{
		{want: "10/alice@example.com", state: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, UserName: "alice@example.com"}},
		{want: "10/data-engineers", state: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, GroupName: "data-engineers"}},
		{want: "10/6f2c0f3e-app", state: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42, ServicePrincipalName: "6f2c0f3e-app"}},
		{want: "10/42", state: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 42}},
		{want: "10", state: WorkspaceAssignmentState{WorkspaceID: 10}},
		{want: "", state: WorkspaceAssignmentState{}},
	}
	for _, tt := range tests {
		if got := tt.state.ExportName(); got != tt.want {
			t.Errorf("ExportName(%+v) = %q, want %q", tt.state, got, tt.want)
		}
	}
}

// TestFilterWorkspaceAssignments pins what Export does with the filter
// properties next to workspace_id, which the API cannot apply: they narrow
// the listed assignments the way the engine filters an export.
func TestFilterWorkspaceAssignments(t *testing.T) {
	states := workspaceAssignmentsToStates(10, []accessmanagement.WorkspacePermissionAssignmentOutput{
		assignedUser(1, "alice@example.com", accessmanagement.WorkspacePermission_User),
		assignedUser(2, "bob@example.org", accessmanagement.WorkspacePermission_Admin, accessmanagement.WorkspacePermission_User),
		assignedGroup(3, "data-engineers", accessmanagement.WorkspacePermission_User),
		assignedGroup(4, "data-analysts", accessmanagement.WorkspacePermission_Admin),
		assignedServicePrincipal(5, "6f2c0f3e-app", accessmanagement.WorkspacePermission_User),
	})

	tests := []struct {
		name   string
		want   []int64
		filter WorkspaceAssignmentState
	}{
		{name: "workspace only keeps everything", filter: WorkspaceAssignmentState{WorkspaceID: 10}, want: []int64{1, 2, 3, 4, 5}},
		{name: "principal id", filter: WorkspaceAssignmentState{WorkspaceID: 10, PrincipalID: 3}, want: []int64{3}},
		{name: "user name", filter: WorkspaceAssignmentState{WorkspaceID: 10, UserName: "ALICE@example.com"}, want: []int64{1}},
		{name: "user name wildcard", filter: WorkspaceAssignmentState{WorkspaceID: 10, UserName: "*@example.org"}, want: []int64{2}},
		{name: "any user", filter: WorkspaceAssignmentState{WorkspaceID: 10, UserName: "*"}, want: []int64{1, 2}},
		{name: "group name wildcard", filter: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-*"}, want: []int64{3, 4}},
		{name: "service principal name", filter: WorkspaceAssignmentState{WorkspaceID: 10, ServicePrincipalName: "6f2c0f3e-app"}, want: []int64{5}},
		{name: "every filtered permission must be held", filter: WorkspaceAssignmentState{WorkspaceID: 10, Permissions: []string{"admin"}}, want: []int64{2, 4}},
		{name: "several permissions", filter: WorkspaceAssignmentState{WorkspaceID: 10, Permissions: []string{"USER", "ADMIN"}}, want: []int64{2}},
		{name: "properties combine", filter: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "data-*", Permissions: []string{"ADMIN"}}, want: []int64{4}},
		{name: "another workspace matches nothing", filter: WorkspaceAssignmentState{WorkspaceID: 11}},
		{name: "nothing matches", filter: WorkspaceAssignmentState{WorkspaceID: 10, GroupName: "finance"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []int64
			for _, state := range filterWorkspaceAssignments(&tt.filter, states) {
				got = append(got, state.PrincipalID)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("matched principal ids = %v, want %v", got, tt.want)
			}
		})
	}

	if kept := filterWorkspaceAssignments(&WorkspaceAssignmentState{WorkspaceID: 10}, nil); kept != nil {
		t.Errorf("filtering no assignments = %v, want nil", kept)
	}
}
