package resources

import (
	"errors"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
)

func userEntry(name string) accessmanagement.AccessControlResponse {
	return accessmanagement.AccessControlResponse{
		PrincipalName: &accessmanagement.AccessControlResponse_PrincipalName_UserName{UserName: name},
	}
}

func groupEntry(name string) accessmanagement.AccessControlResponse {
	return accessmanagement.AccessControlResponse{
		PrincipalName: &accessmanagement.AccessControlResponse_PrincipalName_GroupName{GroupName: name},
	}
}

func servicePrincipalEntry(name string) accessmanagement.AccessControlResponse {
	return accessmanagement.AccessControlResponse{
		PrincipalName: &accessmanagement.AccessControlResponse_PrincipalName_ServicePrincipalName{ServicePrincipalName: name},
	}
}

func TestPrincipalKey(t *testing.T) {
	tests := []struct {
		name      string
		state     SqlWarehousePermissionState
		wantType  string
		wantValue string
	}{
		{
			name:      "user",
			state:     SqlWarehousePermissionState{UserName: "u@example.com"},
			wantType:  "user_name",
			wantValue: "u@example.com",
		},
		{
			name:      "group",
			state:     SqlWarehousePermissionState{GroupName: "admins"},
			wantType:  "group_name",
			wantValue: "admins",
		},
		{
			name:      "service principal",
			state:     SqlWarehousePermissionState{ServicePrincipalName: "sp-app-id"},
			wantType:  "service_principal_name",
			wantValue: "sp-app-id",
		},
		{
			name:      "user wins over group",
			state:     SqlWarehousePermissionState{UserName: "u", GroupName: "g"},
			wantType:  "user_name",
			wantValue: "u",
		},
		{
			name:      "none",
			state:     SqlWarehousePermissionState{},
			wantType:  "",
			wantValue: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotValue := tt.state.principalKey()
			if gotType != tt.wantType || gotValue != tt.wantValue {
				t.Errorf("principalKey() = (%q, %q), want (%q, %q)",
					gotType, gotValue, tt.wantType, tt.wantValue)
			}
		})
	}
}

func TestMatchesWarehousePrincipal(t *testing.T) {
	tests := []struct {
		req   SqlWarehousePermissionState
		name  string
		entry accessmanagement.AccessControlResponse
		want  bool
	}{
		{
			name:  "user match",
			entry: userEntry("u@example.com"),
			req:   SqlWarehousePermissionState{UserName: "u@example.com"},
			want:  true,
		},
		{
			name:  "user mismatch",
			entry: userEntry("other@example.com"),
			req:   SqlWarehousePermissionState{UserName: "u@example.com"},
			want:  false,
		},
		{
			name:  "group match",
			entry: groupEntry("admins"),
			req:   SqlWarehousePermissionState{GroupName: "admins"},
			want:  true,
		},
		{
			name:  "service principal match",
			entry: servicePrincipalEntry("sp"),
			req:   SqlWarehousePermissionState{ServicePrincipalName: "sp"},
			want:  true,
		},
		{
			name:  "principal kind mismatch",
			entry: groupEntry("u@example.com"),
			req:   SqlWarehousePermissionState{UserName: "u@example.com"},
			want:  false,
		},
		{
			name:  "no principal in request",
			entry: userEntry("u@example.com"),
			req:   SqlWarehousePermissionState{},
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchesWarehousePrincipal(tt.entry, &tt.req); got != tt.want {
				t.Errorf("matchesWarehousePrincipal() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDirectWarehousePermissionLevel(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		entry accessmanagement.AccessControlResponse
	}{
		{
			name: "direct permission",
			entry: accessmanagement.AccessControlResponse{
				AllPermissions: []accessmanagement.Permission{
					{PermissionLevel: accessmanagement.PermissionLevel_CanUse, Inherited: new(false)},
				},
			},
			want: "CAN_USE",
		},
		{
			name: "missing inherited flag counts as direct",
			entry: accessmanagement.AccessControlResponse{
				AllPermissions: []accessmanagement.Permission{
					{PermissionLevel: accessmanagement.PermissionLevel_CanView},
				},
			},
			want: "CAN_VIEW",
		},
		{
			name: "inherited only",
			entry: accessmanagement.AccessControlResponse{
				AllPermissions: []accessmanagement.Permission{
					{PermissionLevel: accessmanagement.PermissionLevel("CAN_MANAGE"), Inherited: new(true)},
				},
			},
			want: "",
		},
		{
			name: "direct among inherited",
			entry: accessmanagement.AccessControlResponse{
				AllPermissions: []accessmanagement.Permission{
					{PermissionLevel: accessmanagement.PermissionLevel("CAN_MANAGE"), Inherited: new(true)},
					{PermissionLevel: accessmanagement.PermissionLevel_CanMonitor, Inherited: new(false)},
				},
			},
			want: "CAN_MONITOR",
		},
		{
			name:  "no permissions",
			entry: accessmanagement.AccessControlResponse{},
			want:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := directWarehousePermissionLevel(tt.entry); got != tt.want {
				t.Errorf("directWarehousePermissionLevel() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWarehouseAccessControlRequest(t *testing.T) {
	t.Run("user", func(t *testing.T) {
		req := warehouseAccessControlRequest("u@example.com", "", "", "CAN_USE")
		p, ok := req.PrincipalName.(*accessmanagement.AccessControlRequest_PrincipalName_UserName)
		if !ok || p.UserName != "u@example.com" {
			t.Errorf("PrincipalName = %#v, want user_name", req.PrincipalName)
		}
		if req.PermissionLevel != accessmanagement.PermissionLevel_CanUse {
			t.Errorf("PermissionLevel = %q", req.PermissionLevel)
		}
	})

	t.Run("group", func(t *testing.T) {
		req := warehouseAccessControlRequest("", "admins", "", "CAN_MANAGE")
		if p, ok := req.PrincipalName.(*accessmanagement.AccessControlRequest_PrincipalName_GroupName); !ok || p.GroupName != "admins" {
			t.Errorf("PrincipalName = %#v, want group_name", req.PrincipalName)
		}
	})

	t.Run("service principal", func(t *testing.T) {
		req := warehouseAccessControlRequest("", "", "sp", "CAN_VIEW")
		if p, ok := req.PrincipalName.(*accessmanagement.AccessControlRequest_PrincipalName_ServicePrincipalName); !ok || p.ServicePrincipalName != "sp" {
			t.Errorf("PrincipalName = %#v, want service_principal_name", req.PrincipalName)
		}
	})

	t.Run("round trips through principalNames", func(t *testing.T) {
		u, g, s := principalNames(&accessmanagement.AccessControlResponse{
			PrincipalName: &accessmanagement.AccessControlResponse_PrincipalName_GroupName{GroupName: "admins"},
		})
		if u != "" || g != "admins" || s != "" {
			t.Errorf("principalNames = (%q, %q, %q), want group only", u, g, s)
		}
	})
}

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = SqlWarehousePermissionState{}
	_ dsc.ExportNamer = &SqlWarehousePermissionState{}
)

func TestSqlWarehousePermissionExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state SqlWarehousePermissionState
	}{
		{
			name:  "warehouse name and group",
			state: SqlWarehousePermissionState{WarehouseID: "1234567890abcdef", WarehouseName: "reporting", GroupName: "users", PermissionLevel: "CAN_USE"},
			want:  "reporting users",
		},
		{
			name:  "warehouse id when the name is not known",
			state: SqlWarehousePermissionState{WarehouseID: "1234567890abcdef", UserName: "u@example.com"},
			want:  "1234567890abcdef u@example.com",
		},
		{
			name:  "service principal",
			state: SqlWarehousePermissionState{WarehouseName: "reporting", ServicePrincipalName: "sp-app-id"},
			want:  "reporting sp-app-id",
		},
		{name: "empty state", state: SqlWarehousePermissionState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWarehousePermissionKey(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state SqlWarehousePermissionState
	}{
		{
			name:  "warehouse id wins over warehouse name",
			state: SqlWarehousePermissionState{WarehouseID: "1234567890abcdef", WarehouseName: "reporting", GroupName: "users"},
			want:  "group_name=users warehouse_id=1234567890abcdef",
		},
		{
			name:  "warehouse name when the id is not known",
			state: SqlWarehousePermissionState{WarehouseName: "reporting", UserName: "u@example.com"},
			want:  "user_name=u@example.com warehouse_name=reporting",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := warehousePermissionKey(&tt.state); got != tt.want {
				t.Errorf("warehousePermissionKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestSqlWarehousePermissionDeleteWhatIfValidation(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		state       SqlWarehousePermissionState
	}{
		{name: "no warehouse", state: SqlWarehousePermissionState{GroupName: "users"}, wantMessage: "warehouse_id or warehouse_name"},
		{name: "no principal", state: SqlWarehousePermissionState{WarehouseID: "1234567890abcdef"}, wantMessage: "user_name, group_name, or service_principal_name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&SqlWarehousePermissionHandler{}).DeleteWhatIf(t.Context(), tt.state)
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
