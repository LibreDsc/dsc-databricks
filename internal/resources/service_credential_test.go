package resources

import (
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	uccredentials "github.com/databricks/sdk-go/uc/credentials/v1"
)

func TestBuildServiceCredentialCreateSelectsCredentialBlock(t *testing.T) {
	req := buildServiceCredentialCreate(&ServiceCredentialState{
		Name:                 "svc",
		Purpose:              "SERVICE",
		Comment:              "c",
		AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac-id", CredentialID: "ignored"},
	})

	if deref(req.Name) != "svc" || deref(req.Comment) != "c" {
		t.Errorf("fields not mapped: %+v", req)
	}
	block, ok := req.Credential.(*uccredentials.CreateCredentialRequest_Credential_AzureManagedIdentity)
	if !ok {
		t.Fatalf("Credential = %T, want managed identity block", req.Credential)
	}
	if deref(block.AzureManagedIdentity.AccessConnectorId) != "ac-id" || block.AzureManagedIdentity.CredentialId != nil {
		t.Errorf("managed identity block = %+v", block.AzureManagedIdentity)
	}
	if req.ReadOnly == nil || *req.ReadOnly {
		t.Errorf("ReadOnly = %v, want explicit false", req.ReadOnly)
	}
}

func TestBuildServiceCredentialUpdateServicePrincipal(t *testing.T) {
	current := ServiceCredentialState{Name: "svc", AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac", CredentialID: "cred-1"}}
	desired := ServiceCredentialState{
		Name:                  "svc",
		ReadOnly:              true,
		AzureServicePrincipal: &AzureServicePrincipalState{ApplicationID: "app", DirectoryID: "dir", ClientSecret: "s"},
	}

	req := buildServiceCredentialUpdate(&desired, &current)

	if deref(req.NameArg) != "svc" || !deref(req.ReadOnly) {
		t.Errorf("fields not mapped: %+v", req)
	}
	block, ok := req.Credential.(*uccredentials.UpdateCredentialRequest_Credential_AzureServicePrincipal)
	if !ok {
		t.Fatalf("Credential = %T, want service principal block", req.Credential)
	}
	if deref(block.AzureServicePrincipal.DirectoryId) != "dir" || deref(block.AzureServicePrincipal.ClientSecret) != "s" {
		t.Errorf("service principal block = %+v", block.AzureServicePrincipal)
	}
}

func TestCredentialInfoToState(t *testing.T) {
	t.Run("list entry", func(t *testing.T) {
		state := credentialInfoToState(&uccredentials.CredentialInfo{
			Name:     new("svc"),
			Owner:    new("o"),
			ReadOnly: new(false),
			Credential: &uccredentials.CredentialInfo_Credential_AzureServicePrincipal{
				AzureServicePrincipal: uccredentials.AzureServicePrincipal{ApplicationId: new("app"), DirectoryId: new("dir"), ClientSecret: new("hidden")},
			},
		})
		if state.Name != "svc" || state.Owner != "o" || state.ReadOnly {
			t.Errorf("scalar fields not mapped: %+v", state)
		}
		if state.AzureServicePrincipal == nil || state.AzureServicePrincipal.ApplicationID != "app" || state.AzureServicePrincipal.ClientSecret != "" {
			t.Errorf("service principal block = %+v", state.AzureServicePrincipal)
		}
		if state.Purpose != "" {
			t.Errorf("Purpose = %q, want empty (not returned by the API)", state.Purpose)
		}
		assertExistTrue(t, state.Exist)
	})

	t.Run("get response", func(t *testing.T) {
		state := serviceCredentialFromStorageInfo(&uccredentials.StorageCredentialInfo{
			Name: new("svc"),
			Id:   new("id-1"),
			Credential: &uccredentials.StorageCredentialInfo_Credential_AzureManagedIdentity{
				AzureManagedIdentity: uccredentials.AzureManagedIdentity{AccessConnectorId: new("ac"), CredentialId: new("cred-1")},
			},
		})
		if state.ID != "id-1" || state.AzureManagedIdentity == nil || state.AzureManagedIdentity.CredentialID != "cred-1" {
			t.Errorf("get response not mapped: %+v", state)
		}
		assertExistTrue(t, state.Exist)
	})
}

func TestNormalizeServiceCredentialDesiredIgnoresPurpose(t *testing.T) {
	desired := ServiceCredentialState{
		Name:                 "svc",
		Purpose:              "SERVICE",
		SkipValidation:       true,
		AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac"},
	}
	actual := ServiceCredentialState{
		Name:                 "svc",
		AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac", ManagedIdentityID: "mi", CredentialID: "cred-1"},
	}

	norm := normalizeServiceCredentialDesired(&desired, &actual)

	if norm.Purpose != "" || norm.SkipValidation {
		t.Errorf("deprecated/write-only fields must be stripped: %+v", norm)
	}
	if diff := dsc.CompareStates(norm, actual); len(diff) != 0 {
		t.Errorf("normalized compare = %v, want no drift", diff)
	}
}
