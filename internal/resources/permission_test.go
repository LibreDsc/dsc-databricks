package resources

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
)

// The userEntry, groupEntry and servicePrincipalEntry builders are defined in
// sql_warehouse_permission_test.go; withPermissions, directPermission and
// inheritedPermission in cluster_policy_permission_test.go.

func TestValidatePermission(t *testing.T) {
	tests := []struct {
		name         string
		wantMessage  string
		state        PermissionState
		wantIdentity bool // identity validation (get, delete) passes
		wantSet      bool // set validation passes
	}{
		{
			name:         "object and group with level",
			state:        PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "users", PermissionLevel: "CAN_VIEW"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "object and service principal with level",
			state:        PermissionState{ObjectType: "pipelines", ObjectID: "abc", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_RUN"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "identity without level is enough for get and delete only",
			state:        PermissionState{ObjectType: "jobs", ObjectID: "123", UserName: "u@example.com"},
			wantIdentity: true,
			wantMessage:  "permission_level",
		},
		{
			name:        "missing object type",
			state:       PermissionState{ObjectID: "123", GroupName: "users", PermissionLevel: "CAN_VIEW"},
			wantMessage: "object_type",
		},
		{
			name:        "missing object id and name",
			state:       PermissionState{ObjectType: "jobs", GroupName: "users", PermissionLevel: "CAN_VIEW"},
			wantMessage: "object_id or object_name",
		},
		{
			name:         "cluster policy by name",
			state:        PermissionState{ObjectType: "cluster-policies", ObjectName: "pinned-runtime", GroupName: "users", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "warehouse by name",
			state:        PermissionState{ObjectType: "warehouses", ObjectName: "analytics", GroupName: "users", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "id and name together, as get returns them",
			state:        PermissionState{ObjectType: "warehouses", ObjectID: "abc", ObjectName: "analytics", GroupName: "users", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:        "name on an object type without name lookup",
			state:       PermissionState{ObjectType: "jobs", ObjectName: "nightly", GroupName: "users", PermissionLevel: "CAN_VIEW"},
			wantMessage: "object_name is not supported for object_type jobs, only for cluster-policies and warehouses",
		},
		{
			name:        "name next to an id on an object type without name lookup",
			state:       PermissionState{ObjectType: "jobs", ObjectID: "123", ObjectName: "nightly", GroupName: "users", PermissionLevel: "CAN_VIEW"},
			wantMessage: "object_name is not supported",
		},
		{
			name:        "missing principal",
			state:       PermissionState{ObjectType: "jobs", ObjectID: "123", PermissionLevel: "CAN_VIEW"},
			wantMessage: "user_name, group_name, or service_principal_name",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identityErr := validatePermissionIdentity(&tt.state)
			if (identityErr == nil) != tt.wantIdentity {
				t.Errorf("identity validation error = %v, want pass = %v", identityErr, tt.wantIdentity)
			}
			setErr := validatePermissionSet(&tt.state)
			if (setErr == nil) != tt.wantSet {
				t.Errorf("set validation error = %v, want pass = %v", setErr, tt.wantSet)
			}
			if setErr == nil {
				return
			}
			if !strings.Contains(setErr.Error(), tt.wantMessage) {
				t.Errorf("error = %q, want it to mention %q", setErr, tt.wantMessage)
			}
			var exitErr *dsc.ExitCodeError
			if !errors.As(setErr, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Errorf("error = %v, want invalid-input exit code", setErr)
			}
		})
	}
}

func TestBuildPermissionUpdateRequest(t *testing.T) {
	desired := PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "users", PermissionLevel: "CAN_MANAGE_RUN"}

	req := buildPermissionUpdateRequest(&desired)

	if deref(req.RequestObjectType) != "jobs" || deref(req.RequestObjectId) != "123" {
		t.Errorf("object = %q/%q, want jobs/123", deref(req.RequestObjectType), deref(req.RequestObjectId))
	}
	if len(req.AccessControlList) != 1 {
		t.Fatalf("access control list has %d entries, want exactly the desired principal", len(req.AccessControlList))
	}
	entry := req.AccessControlList[0]
	if string(entry.PermissionLevel) != "CAN_MANAGE_RUN" {
		t.Errorf("permission level = %q, want CAN_MANAGE_RUN", entry.PermissionLevel)
	}
	group, ok := entry.PrincipalName.(*accessmanagement.AccessControlRequest_PrincipalName_GroupName)
	if !ok || group.GroupName != "users" {
		t.Errorf("principal = %#v, want group users", entry.PrincipalName)
	}
}

func TestBuildPermissionReplaceRequest(t *testing.T) {
	acl := []accessmanagement.AccessControlRequest{
		permissionPrincipal{UserName: "u@example.com"}.accessControlRequest("CAN_VIEW"),
	}

	req := buildPermissionReplaceRequest("pipelines", "abc", acl)
	if deref(req.RequestObjectType) != "pipelines" || deref(req.RequestObjectId) != "abc" {
		t.Errorf("object = %q/%q, want pipelines/abc", deref(req.RequestObjectType), deref(req.RequestObjectId))
	}
	if !reflect.DeepEqual(req.AccessControlList, acl) {
		t.Errorf("access control list = %+v, want %+v", req.AccessControlList, acl)
	}

	// An empty list removes every direct permission.
	empty := buildPermissionReplaceRequest("pipelines", "abc", nil)
	if len(empty.AccessControlList) != 0 {
		t.Errorf("access control list = %+v, want empty", empty.AccessControlList)
	}
}

func TestPermissionEntryState(t *testing.T) {
	t.Run("direct permission is an instance", func(t *testing.T) {
		entry := withPermissions(servicePrincipalEntry("sp-app-id"), directPermission("CAN_MANAGE"))
		state, ok := permissionEntryState("jobs", "123", &entry)
		if !ok {
			t.Fatalf("expected an instance for a direct permission")
		}
		assertExistTrue(t, state.Exist)
		want := PermissionState{ObjectType: "jobs", ObjectID: "123", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_MANAGE"}
		want.SetExist(true)
		if !reflect.DeepEqual(state, want) {
			t.Errorf("state = %+v, want %+v", state, want)
		}
	})

	t.Run("inherited-only permission is not an instance", func(t *testing.T) {
		entry := withPermissions(groupEntry("admins"), inheritedPermission("CAN_MANAGE"))
		if state, ok := permissionEntryState("jobs", "123", &entry); ok {
			t.Errorf("state = %+v, want no instance for an inherited-only entry", state)
		}
	})

	t.Run("direct level wins over an inherited one", func(t *testing.T) {
		entry := withPermissions(groupEntry("admins"), inheritedPermission("CAN_MANAGE"), directPermission("CAN_VIEW"))
		state, ok := permissionEntryState("jobs", "123", &entry)
		if !ok || state.PermissionLevel != "CAN_VIEW" {
			t.Errorf("state = %+v, ok = %v, want the direct level CAN_VIEW", state, ok)
		}
	})
}

func TestPermissionEntryStates(t *testing.T) {
	entries := []accessmanagement.AccessControlResponse{
		withPermissions(groupEntry("admins"), inheritedPermission("CAN_MANAGE")),
		withPermissions(groupEntry("users"), directPermission("CAN_VIEW")),
		withPermissions(userEntry("u@example.com"), directPermission("IS_OWNER")),
	}

	states := permissionEntryStates("jobs", "123", entries)
	if len(states) != 2 {
		t.Fatalf("got %d states, want 2 (inherited-only entry left out): %+v", len(states), states)
	}
	if states[0].GroupName != "users" || states[0].PermissionLevel != "CAN_VIEW" {
		t.Errorf("first state = %+v", states[0])
	}
	if states[1].UserName != "u@example.com" || states[1].PermissionLevel != "IS_OWNER" {
		t.Errorf("second state = %+v", states[1])
	}
	for i := range states {
		assertExistTrue(t, states[i].Exist)
		if states[i].ObjectType != "jobs" || states[i].ObjectID != "123" {
			t.Errorf("object not carried: %+v", states[i])
		}
	}

	// No direct entries yields an empty, non-nil list.
	none := permissionEntryStates("jobs", "123", entries[:1])
	if none == nil || len(none) != 0 {
		t.Errorf("states = %#v, want empty non-nil slice", none)
	}
}

func TestFindPermissionEntry(t *testing.T) {
	entries := []accessmanagement.AccessControlResponse{
		withPermissions(groupEntry("admins"), inheritedPermission("CAN_MANAGE")),
		withPermissions(groupEntry("users"), directPermission("CAN_VIEW")),
		withPermissions(userEntry("users"), directPermission("CAN_MANAGE")),
	}

	tests := []struct {
		name      string
		wantLevel string
		principal permissionPrincipal
		wantFound bool
	}{
		{name: "group with direct permission", principal: permissionPrincipal{GroupName: "users"}, wantFound: true, wantLevel: "CAN_VIEW"},
		{name: "user of the same name is a different principal", principal: permissionPrincipal{UserName: "users"}, wantFound: true, wantLevel: "CAN_MANAGE"},
		{name: "inherited-only principal", principal: permissionPrincipal{GroupName: "admins"}},
		{name: "unknown principal", principal: permissionPrincipal{ServicePrincipalName: "nobody"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, ok := findPermissionEntry("jobs", "123", entries, tt.principal)
			if ok != tt.wantFound {
				t.Fatalf("found = %v, want %v (state %+v)", ok, tt.wantFound, state)
			}
			if ok && state.PermissionLevel != tt.wantLevel {
				t.Errorf("level = %q, want %q", state.PermissionLevel, tt.wantLevel)
			}
		})
	}
}

func TestProjectPermission(t *testing.T) {
	desired := PermissionState{ObjectType: "jobs", ObjectID: "123", UserName: "u@example.com", PermissionLevel: "CAN_MANAGE"}

	projected := projectPermission(&desired)

	assertExistTrue(t, projected.Exist)
	want := desired
	want.SetExist(true)
	if !reflect.DeepEqual(projected, want) {
		t.Errorf("projected = %+v, want %+v", projected, want)
	}
	if desired.Exist != nil {
		t.Errorf("projection must not mutate desired")
	}
}

// A named object that does not exist yet has no id to predict.
func TestProjectPermissionNamedObject(t *testing.T) {
	desired := PermissionState{ObjectType: "cluster-policies", ObjectName: "pinned-runtime", GroupName: "users", PermissionLevel: "CAN_USE"}

	projected := projectPermission(&desired)

	if projected.ObjectID != "" || projected.ObjectName != "pinned-runtime" {
		t.Errorf("object = %q/%q, want an empty id and the desired name", projected.ObjectID, projected.ObjectName)
	}
	assertExistTrue(t, projected.Exist)
}

func TestPermissionNotFoundState(t *testing.T) {
	for _, identity := range []PermissionState{
		{ObjectType: "jobs", ObjectID: "123", GroupName: "users"},
		{ObjectType: "warehouses", ObjectName: "analytics", GroupName: "users"},
		{ObjectType: "warehouses", ObjectID: "abc", ObjectName: "analytics", GroupName: "users"},
	} {
		in := identity
		in.PermissionLevel = "CAN_VIEW"
		if got := permissionNotFoundState(&in); !reflect.DeepEqual(got, identity) {
			t.Errorf("not-found state = %+v, want %+v (identity only, no level)", got, identity)
		}
	}
}

// An object_id is taken as given, so no lookup and no client is needed.
func TestResolvePermissionObjectByID(t *testing.T) {
	for _, in := range []PermissionState{
		{ObjectType: "jobs", ObjectID: "123"},
		{ObjectType: "warehouses", ObjectID: "abc", ObjectName: "analytics"},
	} {
		got, err := resolvePermissionObject(t.Context(), in)
		if err != nil {
			t.Fatalf("resolvePermissionObject(%+v) error = %v", in, err)
		}
		if !reflect.DeepEqual(got, in) {
			t.Errorf("resolvePermissionObject() = %+v, want the input %+v", got, in)
		}
	}
}

func TestPermissionObjectKey(t *testing.T) {
	tests := []struct {
		want  string
		state PermissionState
	}{
		{state: PermissionState{ObjectType: "cluster-policies", ObjectID: "ABC"}, want: "object_type=cluster-policies object_id=ABC"},
		{state: PermissionState{ObjectType: "cluster-policies", ObjectName: "pinned"}, want: "object_type=cluster-policies object_name=pinned"},
		{state: PermissionState{ObjectType: "cluster-policies", ObjectID: "ABC", ObjectName: "pinned"}, want: "object_type=cluster-policies object_id=ABC"},
	}
	for _, tt := range tests {
		if got := tt.state.objectKey(); got != tt.want {
			t.Errorf("objectKey() = %q, want %q", got, tt.want)
		}
	}
}

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = PermissionState{}
	_ dsc.ExportNamer = &PermissionState{}
)

func TestPermissionExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state PermissionState
	}{
		{
			name:  "object and group",
			state: PermissionState{ObjectType: "cluster-policies", ObjectID: "ABC123", GroupName: "users", PermissionLevel: "CAN_USE"},
			want:  "cluster-policies ABC123 users",
		},
		{
			name:  "object and user",
			state: PermissionState{ObjectType: "jobs", ObjectID: "123", UserName: "u@example.com"},
			want:  "jobs 123 u@example.com",
		},
		{
			name:  "object and service principal",
			state: PermissionState{ObjectType: "pipelines", ObjectID: "abc", ServicePrincipalName: "sp-app-id"},
			want:  "pipelines abc sp-app-id",
		},
		{name: "empty state", state: PermissionState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPermissionEntryKey(t *testing.T) {
	state := PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "users"}
	if got, want := state.entryKey(), "group_name=users object_type=jobs object_id=123"; got != want {
		t.Errorf("entryKey() = %q, want %q", got, want)
	}
}

func TestFilterPermissionStates(t *testing.T) {
	entry := func(userName, groupName, servicePrincipalName, level string) PermissionState {
		state := PermissionState{
			ObjectType:           "jobs",
			ObjectID:             "123",
			UserName:             userName,
			GroupName:            groupName,
			ServicePrincipalName: servicePrincipalName,
			PermissionLevel:      level,
		}
		state.SetExist(true)
		return state
	}
	states := []PermissionState{
		entry("u@example.com", "", "", "CAN_MANAGE"),
		entry("", "users", "", "CAN_VIEW"),
		entry("", "data-engineers", "", "CAN_MANAGE"),
		entry("", "", "sp-app-id", "CAN_VIEW"),
	}
	object := PermissionState{ObjectType: "jobs", ObjectID: "123"}

	tests := []struct {
		filter PermissionState
		name   string
		want   []string // principal names, in order
	}{
		{name: "object only keeps every entry", filter: object, want: []string{"u@example.com", "users", "data-engineers", "sp-app-id"}},
		{name: "user", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", UserName: "u@example.com"}, want: []string{"u@example.com"}},
		{name: "group", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "users"}, want: []string{"users"}},
		{name: "service principal", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", ServicePrincipalName: "sp-app-id"}, want: []string{"sp-app-id"}},
		{name: "level", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", PermissionLevel: "CAN_MANAGE"}, want: []string{"u@example.com", "data-engineers"}},
		{name: "group and level combine", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "users", PermissionLevel: "CAN_MANAGE"}, want: []string{}},
		{name: "a group never matches a user of the same name", filter: PermissionState{ObjectType: "jobs", ObjectID: "123", GroupName: "u@example.com"}, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := filterPermissionStates(states, &tt.filter)
			if got == nil {
				t.Fatal("filterPermissionStates() = nil, want an empty slice when nothing matches")
			}
			names := []string{}
			for i := range got {
				names = append(names, got[i].principal().name())
				if !got[i].ShouldExist() {
					t.Errorf("entry %d lost _exist", i)
				}
			}
			if !reflect.DeepEqual(names, tt.want) {
				t.Errorf("kept %v, want %v", names, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestPermissionDeleteWhatIfValidation(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		state       PermissionState
	}{
		{name: "no object type", state: PermissionState{ObjectID: "123", GroupName: "users"}, wantMessage: "object_type"},
		{name: "no object id", state: PermissionState{ObjectType: "jobs", GroupName: "users"}, wantMessage: "object_id"},
		{name: "no principal", state: PermissionState{ObjectType: "jobs", ObjectID: "123"}, wantMessage: "user_name, group_name, or service_principal_name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&PermissionHandler{}).DeleteWhatIf(t.Context(), tt.state)
			if messages != nil {
				t.Errorf("messages = %v, want none for invalid input", messages)
			}
			var exitErr *dsc.ExitCodeError
			if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Fatalf("error = %v, want invalid-input exit code", err)
			}
			if !strings.Contains(err.Error(), tt.wantMessage) {
				t.Errorf("error = %q, want it to mention %q", err, tt.wantMessage)
			}
		})
	}
}

// An export without the object returns nothing, before any client is created.
func TestPermissionExportWithoutObject(t *testing.T) {
	for _, filter := range []PermissionState{{}, {ObjectType: "jobs"}, {ObjectID: "123"}, {GroupName: "users"}, {ObjectType: "warehouses", ObjectName: "analytics"}} {
		got, err := (&PermissionHandler{}).Export(t.Context(), filter)
		if err != nil {
			t.Errorf("Export(%+v) error = %v", filter, err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("Export(%+v) = %v, want an empty slice", filter, got)
		}
	}
}
