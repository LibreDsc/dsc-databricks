package resources

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
)

// withPermissions returns the entry with the given permissions attached. The
// userEntry, groupEntry and servicePrincipalEntry builders are defined in
// sql_warehouse_permission_test.go.
func withPermissions(entry accessmanagement.AccessControlResponse, permissions ...accessmanagement.Permission) accessmanagement.AccessControlResponse {
	entry.AllPermissions = permissions
	return entry
}

func directPermission(level string) accessmanagement.Permission {
	return accessmanagement.Permission{PermissionLevel: accessmanagement.PermissionLevel(level), Inherited: new(false)}
}

func inheritedPermission(level string) accessmanagement.Permission {
	return accessmanagement.Permission{
		PermissionLevel:     accessmanagement.PermissionLevel(level),
		Inherited:           new(true),
		InheritedFromObject: []string{"/cluster-policies/"},
	}
}

func TestValidateClusterPolicyPermission(t *testing.T) {
	tests := []struct {
		name         string
		wantMessage  string
		state        ClusterPolicyPermissionState
		wantIdentity bool // identity validation (get, delete) passes
		wantSet      bool // set validation passes
	}{
		{
			name:         "policy id and group",
			state:        ClusterPolicyPermissionState{PolicyID: "ABC123", GroupName: "users", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "policy name and user",
			state:        ClusterPolicyPermissionState{PolicyName: "team", UserName: "u@example.com", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "policy name and service principal",
			state:        ClusterPolicyPermissionState{PolicyName: "team", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
			wantIdentity: true,
			wantSet:      true,
		},
		{
			name:         "identity without level is enough for get and delete only",
			state:        ClusterPolicyPermissionState{PolicyID: "ABC123", GroupName: "users"},
			wantIdentity: true,
			wantSet:      false,
			wantMessage:  "permission_level",
		},
		{
			name:        "no policy",
			state:       ClusterPolicyPermissionState{GroupName: "users", PermissionLevel: "CAN_USE"},
			wantMessage: "policy_id or policy_name",
		},
		{
			name:        "no principal",
			state:       ClusterPolicyPermissionState{PolicyID: "ABC123", PermissionLevel: "CAN_USE"},
			wantMessage: "user_name, group_name, or service_principal_name",
		},
		{
			name:        "empty",
			state:       ClusterPolicyPermissionState{},
			wantMessage: "policy_id or policy_name",
		},
	}

	assertInvalidInput := func(t *testing.T, err error, wantMessage string) {
		t.Helper()
		var exitErr *dsc.ExitCodeError
		if !errors.As(err, &exitErr) {
			t.Fatalf("expected *dsc.ExitCodeError, got %T (%v)", err, err)
		}
		if exitErr.Code != dsc.ExitInvalidInput {
			t.Errorf("exit code = %d, want %d", exitErr.Code, dsc.ExitInvalidInput)
		}
		if !strings.Contains(err.Error(), wantMessage) {
			t.Errorf("error %q does not contain %q", err.Error(), wantMessage)
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateClusterPolicyPermissionIdentity(&tt.state)
			if tt.wantIdentity != (err == nil) {
				t.Fatalf("validateClusterPolicyPermissionIdentity() error = %v, want pass %v", err, tt.wantIdentity)
			}
			if err != nil {
				assertInvalidInput(t, err, tt.wantMessage)
			}

			err = validateClusterPolicyPermissionSet(&tt.state)
			if tt.wantSet != (err == nil) {
				t.Fatalf("validateClusterPolicyPermissionSet() error = %v, want pass %v", err, tt.wantSet)
			}
			if err != nil {
				assertInvalidInput(t, err, tt.wantMessage)
			}
		})
	}
}

func TestClusterPolicyPermissionPrincipal(t *testing.T) {
	tests := []struct {
		name      string
		wantType  string
		wantValue string
		state     ClusterPolicyPermissionState
	}{
		{name: "user", state: ClusterPolicyPermissionState{UserName: "u@example.com"}, wantType: "user_name", wantValue: "u@example.com"},
		{name: "group", state: ClusterPolicyPermissionState{GroupName: "users"}, wantType: "group_name", wantValue: "users"},
		{name: "service principal", state: ClusterPolicyPermissionState{ServicePrincipalName: "sp-app-id"}, wantType: "service_principal_name", wantValue: "sp-app-id"},
		{name: "user wins over group", state: ClusterPolicyPermissionState{UserName: "u", GroupName: "g"}, wantType: "user_name", wantValue: "u"},
		{name: "group wins over service principal", state: ClusterPolicyPermissionState{GroupName: "g", ServicePrincipalName: "sp"}, wantType: "group_name", wantValue: "g"},
		{name: "none", state: ClusterPolicyPermissionState{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotValue := tt.state.principal().key()
			if gotType != tt.wantType || gotValue != tt.wantValue {
				t.Errorf("principal().key() = (%q, %q), want (%q, %q)", gotType, gotValue, tt.wantType, tt.wantValue)
			}
		})
	}
}

func TestPermissionPrincipalMatches(t *testing.T) {
	tests := []struct {
		name      string
		principal permissionPrincipal
		entry     accessmanagement.AccessControlResponse
		want      bool
	}{
		{name: "user match", entry: userEntry("u@example.com"), principal: permissionPrincipal{UserName: "u@example.com"}, want: true},
		{name: "user mismatch", entry: userEntry("other@example.com"), principal: permissionPrincipal{UserName: "u@example.com"}},
		{name: "group match", entry: groupEntry("users"), principal: permissionPrincipal{GroupName: "users"}, want: true},
		{name: "group mismatch", entry: groupEntry("admins"), principal: permissionPrincipal{GroupName: "users"}},
		{name: "service principal match", entry: servicePrincipalEntry("sp"), principal: permissionPrincipal{ServicePrincipalName: "sp"}, want: true},
		{name: "group does not match a user of the same name", entry: groupEntry("users"), principal: permissionPrincipal{UserName: "users"}},
		{name: "user does not match a service principal of the same name", entry: userEntry("sp"), principal: permissionPrincipal{ServicePrincipalName: "sp"}},
		{name: "matching is case-sensitive", entry: groupEntry("Users"), principal: permissionPrincipal{GroupName: "users"}},
		{name: "no principal in request", entry: userEntry("u@example.com"), principal: permissionPrincipal{}},
		{name: "entry without principal", entry: accessmanagement.AccessControlResponse{}, principal: permissionPrincipal{GroupName: "users"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.principal.matches(&tt.entry); got != tt.want {
				t.Errorf("matches() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEntryPrincipal(t *testing.T) {
	tests := []struct {
		name  string
		want  permissionPrincipal
		entry accessmanagement.AccessControlResponse
	}{
		{name: "user", entry: userEntry("u@example.com"), want: permissionPrincipal{UserName: "u@example.com"}},
		{name: "group", entry: groupEntry("users"), want: permissionPrincipal{GroupName: "users"}},
		{name: "service principal", entry: servicePrincipalEntry("sp"), want: permissionPrincipal{ServicePrincipalName: "sp"}},
		{name: "none", entry: accessmanagement.AccessControlResponse{}, want: permissionPrincipal{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := entryPrincipal(&tt.entry); got != tt.want {
				t.Errorf("entryPrincipal() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestBuildClusterPolicyPermissionUpdateRequest(t *testing.T) {
	tests := []struct {
		wantPrincipal any
		name          string
		desired       ClusterPolicyPermissionState
	}{
		{
			name:          "group",
			desired:       ClusterPolicyPermissionState{GroupName: "users", PermissionLevel: "CAN_USE"},
			wantPrincipal: &accessmanagement.AccessControlRequest_PrincipalName_GroupName{GroupName: "users"},
		},
		{
			name:          "user",
			desired:       ClusterPolicyPermissionState{UserName: "u@example.com", PermissionLevel: "CAN_USE"},
			wantPrincipal: &accessmanagement.AccessControlRequest_PrincipalName_UserName{UserName: "u@example.com"},
		},
		{
			name:          "service principal",
			desired:       ClusterPolicyPermissionState{ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
			wantPrincipal: &accessmanagement.AccessControlRequest_PrincipalName_ServicePrincipalName{ServicePrincipalName: "sp-app-id"},
		},
		{
			name:          "user wins when several principals are given",
			desired:       ClusterPolicyPermissionState{UserName: "u@example.com", GroupName: "users", PermissionLevel: "CAN_USE"},
			wantPrincipal: &accessmanagement.AccessControlRequest_PrincipalName_UserName{UserName: "u@example.com"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := buildClusterPolicyPermissionUpdateRequest("ABC123", &tt.desired)

			if got := deref(req.RequestObjectType); got != "cluster-policies" {
				t.Errorf("RequestObjectType = %q, want cluster-policies", got)
			}
			if got := deref(req.RequestObjectId); got != "ABC123" {
				t.Errorf("RequestObjectId = %q, want ABC123", got)
			}
			// One entry: a PATCH with only the desired principal leaves the
			// entries of every other principal alone.
			if len(req.AccessControlList) != 1 {
				t.Fatalf("AccessControlList has %d entries, want 1", len(req.AccessControlList))
			}
			entry := req.AccessControlList[0]
			if entry.PermissionLevel != accessmanagement.PermissionLevel_CanUse {
				t.Errorf("PermissionLevel = %q, want CAN_USE", entry.PermissionLevel)
			}
			if !reflect.DeepEqual(entry.PrincipalName, tt.wantPrincipal) {
				t.Errorf("PrincipalName = %#v, want %#v", entry.PrincipalName, tt.wantPrincipal)
			}
		})
	}
}

func TestBuildClusterPolicyPermissionReplaceRequest(t *testing.T) {
	t.Run("keeps the given list", func(t *testing.T) {
		acl := []accessmanagement.AccessControlRequest{
			permissionPrincipal{GroupName: "data-engineers"}.accessControlRequest("CAN_USE"),
		}
		req := buildClusterPolicyPermissionReplaceRequest("ABC123", acl)
		if got := deref(req.RequestObjectType); got != "cluster-policies" {
			t.Errorf("RequestObjectType = %q, want cluster-policies", got)
		}
		if got := deref(req.RequestObjectId); got != "ABC123" {
			t.Errorf("RequestObjectId = %q, want ABC123", got)
		}
		if !reflect.DeepEqual(req.AccessControlList, acl) {
			t.Errorf("AccessControlList = %#v, want %#v", req.AccessControlList, acl)
		}
	})

	t.Run("empty list removes every direct permission", func(t *testing.T) {
		req := buildClusterPolicyPermissionReplaceRequest("ABC123", nil)
		if len(req.AccessControlList) != 0 {
			t.Errorf("AccessControlList = %#v, want empty", req.AccessControlList)
		}
	})
}

func TestAccessControlListWithout(t *testing.T) {
	users := withPermissions(groupEntry("users"), directPermission("CAN_USE"))
	engineers := withPermissions(groupEntry("data-engineers"), directPermission("CAN_USE"))
	alice := withPermissions(userEntry("alice@example.com"), directPermission("CAN_USE"))
	spn := withPermissions(servicePrincipalEntry("sp-app-id"), directPermission("CAN_USE"))
	admins := withPermissions(groupEntry("admins"), inheritedPermission("CAN_USE"))

	groupRequest := func(name string) accessmanagement.AccessControlRequest {
		return permissionPrincipal{GroupName: name}.accessControlRequest("CAN_USE")
	}

	tests := []struct {
		name        string
		principal   permissionPrincipal
		entries     []accessmanagement.AccessControlResponse
		wantKept    []accessmanagement.AccessControlRequest
		wantRemoved bool
	}{
		{
			name:        "removes the principal and keeps the other direct entries",
			entries:     []accessmanagement.AccessControlResponse{admins, users, engineers, alice, spn},
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: true,
			wantKept: []accessmanagement.AccessControlRequest{
				groupRequest("data-engineers"),
				permissionPrincipal{UserName: "alice@example.com"}.accessControlRequest("CAN_USE"),
				permissionPrincipal{ServicePrincipalName: "sp-app-id"}.accessControlRequest("CAN_USE"),
			},
		},
		{
			name:        "the only direct entry leaves an empty list",
			entries:     []accessmanagement.AccessControlResponse{admins, users},
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: true,
			wantKept:    nil,
		},
		{
			name:        "absent principal removes nothing",
			entries:     []accessmanagement.AccessControlResponse{admins, engineers},
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: false,
			wantKept:    []accessmanagement.AccessControlRequest{groupRequest("data-engineers")},
		},
		{
			name:        "inherited-only principal has nothing to remove",
			entries:     []accessmanagement.AccessControlResponse{admins, engineers},
			principal:   permissionPrincipal{GroupName: "admins"},
			wantRemoved: false,
			wantKept:    []accessmanagement.AccessControlRequest{groupRequest("data-engineers")},
		},
		{
			name: "inherited levels of a kept principal are not written back",
			entries: []accessmanagement.AccessControlResponse{
				withPermissions(groupEntry("data-engineers"), inheritedPermission("CAN_MANAGE"), directPermission("CAN_USE")),
				users,
			},
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: true,
			wantKept:    []accessmanagement.AccessControlRequest{groupRequest("data-engineers")},
		},
		{
			name:        "a user of the same name is kept",
			entries:     []accessmanagement.AccessControlResponse{withPermissions(userEntry("users"), directPermission("CAN_USE")), users},
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: true,
			wantKept:    []accessmanagement.AccessControlRequest{permissionPrincipal{UserName: "users"}.accessControlRequest("CAN_USE")},
		},
		{
			name:        "empty list",
			entries:     nil,
			principal:   permissionPrincipal{GroupName: "users"},
			wantRemoved: false,
			wantKept:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kept, removed := accessControlListWithout(tt.entries, tt.principal)
			if removed != tt.wantRemoved {
				t.Errorf("removed = %v, want %v", removed, tt.wantRemoved)
			}
			if !reflect.DeepEqual(kept, tt.wantKept) {
				t.Errorf("kept = %#v, want %#v", kept, tt.wantKept)
			}
		})
	}
}

func TestFindClusterPolicyPermission(t *testing.T) {
	entries := []accessmanagement.AccessControlResponse{
		withPermissions(groupEntry("admins"), inheritedPermission("CAN_USE")),
		withPermissions(groupEntry("users"), directPermission("CAN_USE")),
		withPermissions(userEntry("alice@example.com"), inheritedPermission("CAN_USE"), directPermission("CAN_USE")),
		withPermissions(servicePrincipalEntry("sp-app-id"), directPermission("CAN_USE")),
	}

	tests := []struct {
		name      string
		principal permissionPrincipal
		want      ClusterPolicyPermissionState
		wantFound bool
	}{
		{
			name:      "group with a direct permission",
			principal: permissionPrincipal{GroupName: "users"},
			wantFound: true,
			want:      ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team", GroupName: "users", PermissionLevel: "CAN_USE"},
		},
		{
			name:      "user with a direct permission next to an inherited one",
			principal: permissionPrincipal{UserName: "alice@example.com"},
			wantFound: true,
			want:      ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team", UserName: "alice@example.com", PermissionLevel: "CAN_USE"},
		},
		{
			name:      "service principal",
			principal: permissionPrincipal{ServicePrincipalName: "sp-app-id"},
			wantFound: true,
			want:      ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
		},
		{
			name:      "inherited-only permission is not reported",
			principal: permissionPrincipal{GroupName: "admins"},
			wantFound: false,
		},
		{
			name:      "principal without an entry",
			principal: permissionPrincipal{GroupName: "data-engineers"},
			wantFound: false,
		},
		{
			name:      "principal kind has to match",
			principal: permissionPrincipal{UserName: "users"},
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found := findClusterPolicyPermission("ABC123", "team", entries, tt.principal)
			if found != tt.wantFound {
				t.Fatalf("found = %v, want %v", found, tt.wantFound)
			}
			if !found {
				return
			}
			if !got.ShouldExist() || got.Exist == nil {
				t.Errorf("_exist not set to true on a found permission")
			}
			tt.want.SetExist(true)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("state = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestClusterPolicyPermissionStates(t *testing.T) {
	entries := []accessmanagement.AccessControlResponse{
		withPermissions(groupEntry("admins"), inheritedPermission("CAN_USE")),
		withPermissions(groupEntry("users"), directPermission("CAN_USE")),
		withPermissions(userEntry("alice@example.com"), directPermission("CAN_USE")),
		withPermissions(servicePrincipalEntry("sp-app-id"), directPermission("CAN_USE")),
		groupEntry("no-permissions"),
	}

	states := clusterPolicyPermissionStates("ABC123", "team", entries)

	want := []ClusterPolicyPermissionState{
		{PolicyID: "ABC123", PolicyName: "team", GroupName: "users", PermissionLevel: "CAN_USE"},
		{PolicyID: "ABC123", PolicyName: "team", UserName: "alice@example.com", PermissionLevel: "CAN_USE"},
		{PolicyID: "ABC123", PolicyName: "team", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
	}
	for i := range want {
		want[i].SetExist(true)
	}
	if !reflect.DeepEqual(states, want) {
		t.Errorf("states = %+v, want %+v", states, want)
	}

	t.Run("no direct permissions exports nothing", func(t *testing.T) {
		inheritedOnly := []accessmanagement.AccessControlResponse{
			withPermissions(groupEntry("admins"), inheritedPermission("CAN_USE")),
		}
		if got := clusterPolicyPermissionStates("ABC123", "team", inheritedOnly); len(got) != 0 {
			t.Errorf("states = %+v, want none", got)
		}
	})
}

func TestProjectClusterPolicyPermission(t *testing.T) {
	tests := []struct {
		name       string
		policyID   string
		policyName string
		desired    ClusterPolicyPermissionState
		want       ClusterPolicyPermissionState
	}{
		{
			name:       "policy resolved by name carries its id",
			desired:    ClusterPolicyPermissionState{PolicyName: "team", GroupName: "users", PermissionLevel: "CAN_USE"},
			policyID:   "ABC123",
			policyName: "team",
			want:       ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team", GroupName: "users", PermissionLevel: "CAN_USE"},
		},
		{
			name:     "policy given by id has no name to report",
			desired:  ClusterPolicyPermissionState{PolicyID: "ABC123", UserName: "u@example.com", PermissionLevel: "CAN_USE"},
			policyID: "ABC123",
			want:     ClusterPolicyPermissionState{PolicyID: "ABC123", UserName: "u@example.com", PermissionLevel: "CAN_USE"},
		},
		{
			name:       "policy that does not exist yet keeps an empty id",
			desired:    ClusterPolicyPermissionState{PolicyName: "team", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
			policyID:   "",
			policyName: "team",
			want:       ClusterPolicyPermissionState{PolicyName: "team", ServicePrincipalName: "sp-app-id", PermissionLevel: "CAN_USE"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := projectClusterPolicyPermission(&tt.desired, tt.policyID, tt.policyName)
			if got.Exist == nil || !*got.Exist {
				t.Errorf("_exist not set to true on the projection")
			}
			tt.want.SetExist(true)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("projection = %+v, want %+v", got, tt.want)
			}
		})
	}

	t.Run("desired _exist does not leak into the projection", func(t *testing.T) {
		desired := ClusterPolicyPermissionState{PolicyID: "ABC123", GroupName: "users", PermissionLevel: "CAN_USE"}
		desired.SetExist(false)
		got := projectClusterPolicyPermission(&desired, "ABC123", "")
		if got.Exist == nil || !*got.Exist {
			t.Errorf("projection _exist = %v, want true", got.Exist)
		}
	})
}

// The what-if projection must equal what Get reports once Set has run: the
// same entry that Set's PATCH writes, read back as a direct permission.
func TestClusterPolicyPermissionProjectionMatchesGet(t *testing.T) {
	desired := ClusterPolicyPermissionState{PolicyName: "team", GroupName: "users", PermissionLevel: "CAN_USE"}

	req := buildClusterPolicyPermissionUpdateRequest("ABC123", &desired)
	written := req.AccessControlList[0]
	group, ok := written.PrincipalName.(*accessmanagement.AccessControlRequest_PrincipalName_GroupName)
	if !ok {
		t.Fatalf("PrincipalName = %#v, want group_name", written.PrincipalName)
	}
	afterSet := []accessmanagement.AccessControlResponse{
		withPermissions(groupEntry("admins"), inheritedPermission("CAN_USE")),
		withPermissions(groupEntry(group.GroupName), directPermission(string(written.PermissionLevel))),
	}

	actual, found := findClusterPolicyPermission("ABC123", "team", afterSet, desired.principal())
	if !found {
		t.Fatalf("the written permission was not found")
	}
	projected := projectClusterPolicyPermission(&desired, "ABC123", "team")
	if !reflect.DeepEqual(projected, actual) {
		t.Errorf("projection = %+v, want what Get reports: %+v", projected, actual)
	}
}

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = ClusterPolicyPermissionState{}
	_ dsc.ExportNamer = &ClusterPolicyPermissionState{}
)

func TestClusterPolicyPermissionExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state ClusterPolicyPermissionState
	}{
		{
			name:  "policy name and group",
			state: ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team-policy", GroupName: "users", PermissionLevel: "CAN_USE"},
			want:  "team-policy users",
		},
		{
			name:  "policy id when the name is not known",
			state: ClusterPolicyPermissionState{PolicyID: "ABC123", UserName: "u@example.com"},
			want:  "ABC123 u@example.com",
		},
		{
			name:  "service principal",
			state: ClusterPolicyPermissionState{PolicyName: "team-policy", ServicePrincipalName: "sp-app-id"},
			want:  "team-policy sp-app-id",
		},
		{name: "empty state", state: ClusterPolicyPermissionState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestClusterPolicyPermissionKey(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state ClusterPolicyPermissionState
	}{
		{
			name:  "policy id wins over policy name",
			state: ClusterPolicyPermissionState{PolicyID: "ABC123", PolicyName: "team-policy", GroupName: "users"},
			want:  "group_name=users policy_id=ABC123",
		},
		{
			name:  "policy name when the id is not known",
			state: ClusterPolicyPermissionState{PolicyName: "team-policy", UserName: "u@example.com"},
			want:  "user_name=u@example.com policy_name=team-policy",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := clusterPolicyPermissionKey(&tt.state); got != tt.want {
				t.Errorf("clusterPolicyPermissionKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPermissionPrincipalName(t *testing.T) {
	tests := []struct {
		name      string
		want      string
		principal permissionPrincipal
	}{
		{name: "user", principal: permissionPrincipal{UserName: "u@example.com"}, want: "u@example.com"},
		{name: "group", principal: permissionPrincipal{GroupName: "users"}, want: "users"},
		{name: "service principal", principal: permissionPrincipal{ServicePrincipalName: "sp-app-id"}, want: "sp-app-id"},
		{name: "user wins over group", principal: permissionPrincipal{UserName: "u@example.com", GroupName: "users"}, want: "u@example.com"},
		{name: "no principal", principal: permissionPrincipal{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.principal.name(); got != tt.want {
				t.Errorf("name() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestClusterPolicyPermissionDeleteWhatIfValidation(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		state       ClusterPolicyPermissionState
	}{
		{name: "no policy", state: ClusterPolicyPermissionState{GroupName: "users"}, wantMessage: "policy_id or policy_name"},
		{name: "no principal", state: ClusterPolicyPermissionState{PolicyID: "ABC123"}, wantMessage: "user_name, group_name, or service_principal_name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&ClusterPolicyPermissionHandler{}).DeleteWhatIf(t.Context(), tt.state)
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
