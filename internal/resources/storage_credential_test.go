package resources

import (
	"encoding/json"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	uccredentials "github.com/databricks/sdk-go/uc/credentials/v1"
)

func TestAmiStateToCreateDropsCredentialID(t *testing.T) {
	req := amiStateToCreate(&AzureManagedIdentityState{
		AccessConnectorID: "/subscriptions/s/resourceGroups/rg/providers/Microsoft.Databricks/accessConnectors/ac",
		ManagedIdentityID: "mi-id",
		CredentialID:      "server-side-id",
	})

	if deref(req.AccessConnectorId) == "" || deref(req.ManagedIdentityId) != "mi-id" {
		t.Errorf("fields not mapped: %+v", req)
	}
	if req.CredentialId != nil {
		t.Error("credential_id is server-assigned and must not be sent on create")
	}

	if amiStateToCreate(nil) != nil {
		t.Error("nil input must map to nil")
	}
}

func TestAmiStateToUpdateCarriesCurrentCredentialID(t *testing.T) {
	desired := &AzureManagedIdentityState{AccessConnectorID: "ac-id"}
	current := &AzureManagedIdentityState{AccessConnectorID: "ac-id", CredentialID: "cred-1"}

	ami := amiStateToUpdate(desired, current)
	if deref(ami.CredentialId) != "cred-1" {
		t.Errorf("CredentialId = %v, want carried over from current", ami.CredentialId)
	}
	// The system-assigned identity is omitted rather than sent empty.
	if ami.ManagedIdentityId != nil {
		t.Errorf("ManagedIdentityId = %v, want omitted when unset", ami.ManagedIdentityId)
	}

	desired.CredentialID = "explicit"
	ami = amiStateToUpdate(desired, current)
	if deref(ami.CredentialId) != "explicit" {
		t.Errorf("CredentialId = %v, want explicit desired value to win", ami.CredentialId)
	}

	if amiStateToUpdate(nil, current) != nil {
		t.Error("nil desired must map to nil")
	}
}

func TestAspSdkToStateDropsClientSecret(t *testing.T) {
	state := aspSdkToState(&uccredentials.AzureServicePrincipal{
		ApplicationId: new("app"),
		DirectoryId:   new("dir"),
		ClientSecret:  new("should-never-surface"),
	})

	if state.ApplicationID != "app" || state.DirectoryID != "dir" {
		t.Errorf("fields not mapped: %+v", state)
	}
	if state.ClientSecret != "" {
		t.Error("client_secret must never be populated from API responses")
	}
	if aspSdkToState(nil) != nil {
		t.Error("nil input must map to nil")
	}
}

func TestBuildStorageCredentialCreateSelectsCredentialBlock(t *testing.T) {
	t.Run("managed identity", func(t *testing.T) {
		req := buildStorageCredentialCreate(&StorageCredentialState{
			Name:                 "cred",
			AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac-id", CredentialID: "ignored"},
		})

		if deref(req.Name) != "cred" {
			t.Errorf("Name = %v, want cred", req.Name)
		}
		block, ok := req.Credential.(*uccredentials.CreateStorageCredentialRequest_Credential_AzureManagedIdentity)
		if !ok {
			t.Fatalf("Credential = %T, want managed identity block", req.Credential)
		}
		if deref(block.AzureManagedIdentity.AccessConnectorId) != "ac-id" || block.AzureManagedIdentity.CredentialId != nil {
			t.Errorf("managed identity block = %+v", block.AzureManagedIdentity)
		}
		// read_only is always sent so false is enforced; skip_validation is
		// omitted when false.
		if req.ReadOnly == nil || *req.ReadOnly {
			t.Errorf("ReadOnly = %v, want explicit false", req.ReadOnly)
		}
		if req.SkipValidation != nil {
			t.Errorf("SkipValidation = %v, want omitted when false", req.SkipValidation)
		}
	})

	t.Run("service principal", func(t *testing.T) {
		req := buildStorageCredentialCreate(&StorageCredentialState{
			Name:                  "cred",
			ReadOnly:              true,
			SkipValidation:        true,
			AzureServicePrincipal: &AzureServicePrincipalState{ApplicationID: "app", DirectoryID: "dir", ClientSecret: "s"},
		})

		block, ok := req.Credential.(*uccredentials.CreateStorageCredentialRequest_Credential_AzureServicePrincipal)
		if !ok {
			t.Fatalf("Credential = %T, want service principal block", req.Credential)
		}
		if deref(block.AzureServicePrincipal.ApplicationId) != "app" || deref(block.AzureServicePrincipal.ClientSecret) != "s" {
			t.Errorf("service principal block = %+v", block.AzureServicePrincipal)
		}
		if !deref(req.ReadOnly) || !deref(req.SkipValidation) {
			t.Errorf("flags not mapped: %+v", req)
		}
	})

	t.Run("no block", func(t *testing.T) {
		if req := buildStorageCredentialCreate(&StorageCredentialState{Name: "cred"}); req.Credential != nil {
			t.Errorf("Credential = %#v, want nil without a credential block", req.Credential)
		}
	})
}

func TestBuildStorageCredentialUpdateCarriesCredentialID(t *testing.T) {
	current := StorageCredentialState{
		Name:                 "cred",
		AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac-id", CredentialID: "cred-1"},
	}
	desired := StorageCredentialState{
		Name:                 "cred",
		Owner:                "owner@example.com",
		IsolationMode:        "ISOLATION_MODE_ISOLATED",
		AzureManagedIdentity: &AzureManagedIdentityState{AccessConnectorID: "ac-id"},
	}

	req := buildStorageCredentialUpdate(&desired, &current)

	if deref(req.NameArg) != "cred" || deref(req.Owner) != "owner@example.com" {
		t.Errorf("identity fields not mapped: %+v", req)
	}
	if req.IsolationMode != uccredentials.IsolationMode("ISOLATION_MODE_ISOLATED") {
		t.Errorf("IsolationMode = %q", req.IsolationMode)
	}
	block, ok := req.Credential.(*uccredentials.UpdateStorageCredentialRequest_Credential_AzureManagedIdentity)
	if !ok {
		t.Fatalf("Credential = %T, want managed identity block", req.Credential)
	}
	if deref(block.AzureManagedIdentity.CredentialId) != "cred-1" {
		t.Errorf("CredentialId = %v, want carried over from current", block.AzureManagedIdentity.CredentialId)
	}
	if req.ReadOnly == nil {
		t.Error("ReadOnly must always be sent on update")
	}
}

func TestStorageCredentialInfoToState(t *testing.T) {
	info := &uccredentials.StorageCredentialInfo{
		Name:          new("cred"),
		Id:            new("id-1"),
		ReadOnly:      new(true),
		IsolationMode: uccredentials.IsolationMode_IsolationModeOpen,
		Credential: &uccredentials.StorageCredentialInfo_Credential_AzureManagedIdentity{
			AzureManagedIdentity: uccredentials.AzureManagedIdentity{AccessConnectorId: new("ac-id"), CredentialId: new("cred-1")},
		},
	}

	state := storageCredentialInfoToState(info)

	if state.Name != "cred" || state.ID != "id-1" || !state.ReadOnly || state.IsolationMode != "ISOLATION_MODE_OPEN" {
		t.Errorf("scalar fields not mapped: %+v", state)
	}
	if state.AzureManagedIdentity == nil || state.AzureManagedIdentity.CredentialID != "cred-1" {
		t.Errorf("managed identity block not mapped: %+v", state.AzureManagedIdentity)
	}
	if state.AzureServicePrincipal != nil {
		t.Error("service principal block must stay nil for a managed identity credential")
	}
	assertExistTrue(t, state.Exist)
}

func TestNormalizeStorageCredentialDesired(t *testing.T) {
	desired := StorageCredentialState{
		Name:           "cred",
		SkipValidation: true,
		AzureManagedIdentity: &AzureManagedIdentityState{
			AccessConnectorID: "ac-id",
		},
	}
	actual := StorageCredentialState{
		Name: "cred",
		AzureManagedIdentity: &AzureManagedIdentityState{
			AccessConnectorID: "ac-id",
			ManagedIdentityID: "system-mi",
			CredentialID:      "cred-1",
		},
	}

	norm := normalizeStorageCredentialDesired(&desired, &actual)

	if norm.SkipValidation {
		t.Error("skip_validation must be stripped (write-only toggle)")
	}
	if norm.AzureManagedIdentity.CredentialID != "cred-1" {
		t.Error("server-computed credential_id must derive from actual")
	}
	if norm.AzureManagedIdentity.ManagedIdentityID != "system-mi" {
		t.Error("system-assigned managed_identity_id must derive from actual")
	}
	if desired.AzureManagedIdentity.CredentialID != "" {
		t.Error("normalization must not mutate the desired state")
	}

	// The normalized desired must now compare clean against actual.
	if diff := dsc.CompareStates(norm, actual); len(diff) != 0 {
		t.Errorf("normalized compare = %v, want no drift", diff)
	}
}

func TestNormalizeStorageCredentialDesiredServicePrincipal(t *testing.T) {
	desired := StorageCredentialState{
		Name: "cred",
		AzureServicePrincipal: &AzureServicePrincipalState{
			ApplicationID: "app",
			DirectoryID:   "dir",
			ClientSecret:  "secret",
		},
	}
	actual := StorageCredentialState{
		Name: "cred",
		AzureServicePrincipal: &AzureServicePrincipalState{
			ApplicationID: "app",
			DirectoryID:   "dir",
		},
	}

	norm := normalizeStorageCredentialDesired(&desired, &actual)

	if norm.AzureServicePrincipal.ClientSecret != "" {
		t.Error("client_secret must be stripped before comparison")
	}
	if diff := dsc.CompareStates(norm, actual); len(diff) != 0 {
		t.Errorf("normalized compare = %v, want no drift", diff)
	}
}

// TestAzureServicePrincipalClientSecretForms guards the two input forms of
// the secret: a plain string, and the wrapper object the DSC engine passes
// for a secureString parameter or the secret() function. Both must reach the
// API request as the bare value.
func TestAzureServicePrincipalClientSecretForms(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"plain string", `{"application_id":"app","directory_id":"dir","client_secret":"s3cr3t"}`},
		{"secure wrapper", `{"application_id":"app","directory_id":"dir","client_secret":{"secureString":"s3cr3t"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var asp AzureServicePrincipalState
			if err := json.Unmarshal([]byte(tt.input), &asp); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if asp.ClientSecret.Value() != "s3cr3t" {
				t.Errorf("client_secret = %q, want the secret value", asp.ClientSecret.Value())
			}
			if got := deref(aspStateToSdk(&asp).ClientSecret); got != "s3cr3t" {
				t.Errorf("request ClientSecret = %q, want the bare secret value", got)
			}
		})
	}

	t.Run("omitted secret is not sent", func(t *testing.T) {
		var asp AzureServicePrincipalState
		if err := json.Unmarshal([]byte(`{"application_id":"app","directory_id":"dir"}`), &asp); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if aspStateToSdk(&asp).ClientSecret != nil {
			t.Error("ClientSecret must be omitted from the request when no secret is given")
		}
	})
}

// TestStorageCredentialStateNeverEmitsPlainSecret guards the output side: a
// state read from the API has no client_secret at all, and a state that does
// carry one marshals it in the wrapper form the engine redacts.
func TestStorageCredentialStateNeverEmitsPlainSecret(t *testing.T) {
	state := storageCredentialInfoToState(&uccredentials.StorageCredentialInfo{
		Name: new("cred"),
		Credential: &uccredentials.StorageCredentialInfo_Credential_AzureServicePrincipal{
			AzureServicePrincipal: uccredentials.AzureServicePrincipal{
				ApplicationId: new("app"), DirectoryId: new("dir"), ClientSecret: new("from-api"),
			},
		},
	})
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(data), "client_secret") || strings.Contains(string(data), "from-api") {
		t.Errorf("state read from the API must not carry client_secret: %s", data)
	}

	state.AzureServicePrincipal.ClientSecret = "s3cr3t"
	data, err = json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(data), `"client_secret":{"secureString":"s3cr3t"}`) {
		t.Errorf("a secret in output must use the secure wrapper form: %s", data)
	}
}

func TestProjectStorageCredentialCreateDropsSecret(t *testing.T) {
	desired := StorageCredentialState{
		Name:                  "cred",
		Owner:                 "owner@example.com",
		AzureServicePrincipal: &AzureServicePrincipalState{ApplicationID: "app", DirectoryID: "dir", ClientSecret: "s3cr3t"},
	}

	projected := projectStorageCredentialCreate(&desired)

	if projected.AzureServicePrincipal == nil || projected.AzureServicePrincipal.ApplicationID != "app" {
		t.Fatalf("service principal block not projected: %+v", projected.AzureServicePrincipal)
	}
	if projected.AzureServicePrincipal.ClientSecret != "" {
		t.Error("a projected state must not carry client_secret, like the state Set returns from Get")
	}
	if desired.AzureServicePrincipal.ClientSecret.Value() != "s3cr3t" {
		t.Error("projection must not mutate the desired state")
	}
	if projected.ID != "" || projected.MetastoreID != "" {
		t.Errorf("server-computed fields must stay empty: %+v", projected)
	}
	assertExistTrue(t, projected.Exist)
}

func TestStorageCredentialStateExportName(t *testing.T) {
	if got := (StorageCredentialState{Name: "lake-cred"}).ExportName(); got != "lake-cred" {
		t.Errorf("ExportName() = %q, want lake-cred", got)
	}
	if got := (StorageCredentialState{}).ExportName(); got != "" {
		t.Errorf("ExportName() without a name = %q, want empty so the engine generates one", got)
	}
}

func TestStorageCredentialDeleteWhatIfRequiresName(t *testing.T) {
	messages, err := (&StorageCredentialHandler{}).DeleteWhatIf(t.Context(), StorageCredentialState{})
	assertUCInvalidInput(t, err)
	if messages != nil {
		t.Errorf("messages = %v, want none on invalid input", messages)
	}
}
