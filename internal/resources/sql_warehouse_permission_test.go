package resources

import (
	"testing"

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
