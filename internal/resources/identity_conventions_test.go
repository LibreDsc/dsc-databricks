package resources

import (
	"context"
	"errors"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// Every identity resource predicts a delete natively and names its exported
// instances. The assertions fail to compile when a signature drifts from the
// rdk interface, in which case the rdk would quietly stop advertising the
// capability.
var (
	_ dsc.WhatIfDeletable[UserState]                    = (*UserHandler)(nil)
	_ dsc.WhatIfDeletable[AccountUserState]             = (*AccountUserHandler)(nil)
	_ dsc.WhatIfDeletable[GroupState]                   = (*GroupHandler)(nil)
	_ dsc.WhatIfDeletable[AccountGroupState]            = (*AccountGroupHandler)(nil)
	_ dsc.WhatIfDeletable[ServicePrincipalState]        = (*ServicePrincipalHandler)(nil)
	_ dsc.WhatIfDeletable[AccountServicePrincipalState] = (*AccountServicePrincipalHandler)(nil)
	_ dsc.WhatIfDeletable[WorkspaceAssignmentState]     = (*WorkspaceAssignmentHandler)(nil)
	_ dsc.WhatIfDeletable[GitCredentialState]           = (*GitCredentialHandler)(nil)

	_ dsc.ExportNamer = UserState{}
	_ dsc.ExportNamer = AccountUserState{}
	_ dsc.ExportNamer = GroupState{}
	_ dsc.ExportNamer = AccountGroupState{}
	_ dsc.ExportNamer = ServicePrincipalState{}
	_ dsc.ExportNamer = AccountServicePrincipalState{}
	_ dsc.ExportNamer = WorkspaceAssignmentState{}
	_ dsc.ExportNamer = GitCredentialState{}
)

func TestIdentityExportNames(t *testing.T) {
	tests := []struct {
		name  string
		state dsc.ExportNamer
		want  string
	}{
		{"user by user name", UserState{ID: "1", UserName: "alice@example.com"}, "alice@example.com"},
		{"user without a user name", UserState{ID: "1"}, "1"},
		{"user without identity", UserState{}, ""},

		{"account user by user name", AccountUserState{ID: "2", UserName: "bob@example.com"}, "bob@example.com"},
		{"account user without a user name", AccountUserState{ID: "2"}, "2"},

		{"group by display name", GroupState{ID: "3", DisplayName: "data-engineers"}, "data-engineers"},
		{"group without a display name", GroupState{ID: "3"}, "3"},

		{"account group by display name", AccountGroupState{ID: "4", DisplayName: "admins"}, "admins"},
		{"account group without a display name", AccountGroupState{ID: "4"}, "4"},

		{"service principal by display name", ServicePrincipalState{ID: "5", ApplicationID: "app-5", DisplayName: "ci"}, "ci"},
		{"service principal by application id", ServicePrincipalState{ID: "5", ApplicationID: "app-5"}, "app-5"},
		{"service principal by id", ServicePrincipalState{ID: "5"}, "5"},

		{"account service principal by display name", AccountServicePrincipalState{ID: "6", ApplicationID: "app-6", DisplayName: "deploy"}, "deploy"},
		{"account service principal by application id", AccountServicePrincipalState{ID: "6", ApplicationID: "app-6"}, "app-6"},
		{"account service principal by id", AccountServicePrincipalState{ID: "6"}, "6"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestIdentityDeleteWhatIfValidatesLikeDelete pins that a delete what-if
// rejects an instance that names nothing with the invalid-input exit code,
// before any client is created: exactly what Delete does.
func TestIdentityDeleteWhatIfValidatesLikeDelete(t *testing.T) {
	// Validation comes first, so nothing is sent. Should that ever change,
	// the request goes to a host that cannot resolve instead of a workspace
	// from the developer's profile.
	useTestProfile(t, "https://workspace.invalid")
	ctx := context.Background()

	tests := []struct {
		whatIf func() ([]string, error)
		delete func() error
		name   string
	}{
		{
			name: "User",
			whatIf: func() ([]string, error) {
				return (&UserHandler{}).DeleteWhatIf(ctx, UserState{DisplayName: "no identity"})
			},
			delete: func() error { return (&UserHandler{}).Delete(ctx, UserState{DisplayName: "no identity"}) },
		},
		{
			name: "AccountUser",
			whatIf: func() ([]string, error) {
				return (&AccountUserHandler{}).DeleteWhatIf(ctx, AccountUserState{DisplayName: "no identity"})
			},
			delete: func() error {
				return (&AccountUserHandler{}).Delete(ctx, AccountUserState{DisplayName: "no identity"})
			},
		},
		{
			name: "Group",
			whatIf: func() ([]string, error) {
				return (&GroupHandler{}).DeleteWhatIf(ctx, GroupState{ExternalID: "no identity"})
			},
			delete: func() error { return (&GroupHandler{}).Delete(ctx, GroupState{ExternalID: "no identity"}) },
		},
		{
			name: "AccountGroup",
			whatIf: func() ([]string, error) {
				return (&AccountGroupHandler{}).DeleteWhatIf(ctx, AccountGroupState{ExternalID: "no identity"})
			},
			delete: func() error {
				return (&AccountGroupHandler{}).Delete(ctx, AccountGroupState{ExternalID: "no identity"})
			},
		},
		{
			name: "ServicePrincipal",
			whatIf: func() ([]string, error) {
				return (&ServicePrincipalHandler{}).DeleteWhatIf(ctx, ServicePrincipalState{ApplicationID: "no identity"})
			},
			delete: func() error {
				return (&ServicePrincipalHandler{}).Delete(ctx, ServicePrincipalState{ApplicationID: "no identity"})
			},
		},
		{
			name: "AccountServicePrincipal",
			whatIf: func() ([]string, error) {
				return (&AccountServicePrincipalHandler{}).DeleteWhatIf(ctx, AccountServicePrincipalState{ApplicationID: "no identity"})
			},
			delete: func() error {
				return (&AccountServicePrincipalHandler{}).Delete(ctx, AccountServicePrincipalState{ApplicationID: "no identity"})
			},
		},
		{
			name: "WorkspaceAssignment without a workspace",
			whatIf: func() ([]string, error) {
				return (&WorkspaceAssignmentHandler{}).DeleteWhatIf(ctx, WorkspaceAssignmentState{GroupName: "data-engineers"})
			},
			delete: func() error {
				return (&WorkspaceAssignmentHandler{}).Delete(ctx, WorkspaceAssignmentState{GroupName: "data-engineers"})
			},
		},
		{
			name: "WorkspaceAssignment without a principal",
			whatIf: func() ([]string, error) {
				return (&WorkspaceAssignmentHandler{}).DeleteWhatIf(ctx, WorkspaceAssignmentState{WorkspaceID: 10})
			},
			delete: func() error {
				return (&WorkspaceAssignmentHandler{}).Delete(ctx, WorkspaceAssignmentState{WorkspaceID: 10})
			},
		},
		{
			name: "GitCredential",
			whatIf: func() ([]string, error) {
				return (&GitCredentialHandler{}).DeleteWhatIf(ctx, GitCredentialState{Name: "ci"})
			},
			delete: func() error { return (&GitCredentialHandler{}).Delete(ctx, GitCredentialState{Name: "ci"}) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := tt.whatIf()
			var exitErr *dsc.ExitCodeError
			if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Fatalf("DeleteWhatIf error = %v, want an invalid-input exit code error", err)
			}
			if messages != nil {
				t.Errorf("DeleteWhatIf messages = %v, want none next to an error", messages)
			}

			deleteErr := tt.delete()
			if deleteErr == nil || deleteErr.Error() != err.Error() {
				t.Errorf("Delete error = %v, want the same validation error as DeleteWhatIf: %v", deleteErr, err)
			}
		})
	}
}
