package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	uccredentials "github.com/databricks/sdk-go/uc/credentials/v1"
)

// AzureManagedIdentityState models an Azure managed identity credential block,
// shared by the StorageCredential and ServiceCredential resources.
type AzureManagedIdentityState struct {
	AccessConnectorID string `json:"access_connector_id" description:"Azure resource ID of the Azure Databricks Access Connector."`
	ManagedIdentityID string `json:"managed_identity_id,omitempty" description:"Azure resource ID of a user-assigned managed identity. Omit to use the connector's system-assigned identity."`
	CredentialID      string `json:"credential_id,omitempty" description:"Databricks internal ID of the managed identity credential. (read-only)" dsc:"readOnly"`
}

// AzureServicePrincipalState models an Azure service principal credential
// block. client_secret is a secret and write-only: it accepts a plain string
// or the engine's secureString wrapper, the API never returns it, and drift
// on the secret cannot be detected.
type AzureServicePrincipalState struct {
	ApplicationID string           `json:"application_id" description:"Application (client) ID of the Azure Active Directory application."`
	DirectoryID   string           `json:"directory_id" description:"Directory (tenant) ID of the Azure Active Directory application."`
	ClientSecret  dsc.SecureString `json:"client_secret,omitempty" description:"Client secret of the application. Accepts a secureString parameter or the secret() function directly. Write-only; never returned by the API."`
}

// StorageCredentialState represents the full state of a Unity Catalog storage
// credential. Renames are not modeled (rename = delete + create). Exactly one
// credential block (azure_managed_identity or azure_service_principal) must
// be provided when creating; AWS/GCP credential types are not modeled.
type StorageCredentialState struct {
	dsc.ExistProperty
	AzureManagedIdentity  *AzureManagedIdentityState  `json:"azure_managed_identity,omitempty" description:"Azure managed identity credential configuration."`
	AzureServicePrincipal *AzureServicePrincipalState `json:"azure_service_principal,omitempty" description:"Azure service principal credential configuration."`
	Name                  string                      `json:"name" description:"Name of the storage credential. Unique among storage and service credentials within the metastore."`
	Comment               string                      `json:"comment,omitempty" description:"User-provided free-form text description."`
	Owner                 string                      `json:"owner,omitempty" description:"Username of the current owner of the storage credential."`
	IsolationMode         string                      `json:"isolation_mode,omitempty" description:"Whether the credential is accessible from all workspaces or a specific set. Valid values: ISOLATION_MODE_ISOLATED, ISOLATION_MODE_OPEN." enum:"ISOLATION_MODE_ISOLATED,ISOLATION_MODE_OPEN" dsc:"openEnum"`
	ID                    string                      `json:"id,omitempty" description:"Unique identifier of the storage credential. (read-only)" dsc:"readOnly"`
	MetastoreID           string                      `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
	ReadOnly              bool                        `json:"read_only" dsc:"optional" description:"Whether the credential is usable only for read operations."`
	SkipValidation        bool                        `json:"skip_validation,omitempty" description:"Skip validation of the credential when creating or updating. Write-only behavior toggle."`
}

// ExportName names an exported storage credential after the credential.
func (s StorageCredentialState) ExportName() string {
	return s.Name
}

func storageCredentialConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/StorageCredential",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog storage credentials in a Databricks workspace.",
		Tags:         []string{"databricks", "storagecredential", "unitycatalog", "storage"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog storage credentials.",
			AllowAdditionalProperties: true,
		},
	}
}

// StorageCredentialHandler handles StorageCredential resource operations.
type StorageCredentialHandler struct{}

// amiStateToCreate converts the managed identity block for create requests.
// credential_id is server-assigned and never sent on create.
func amiStateToCreate(s *AzureManagedIdentityState) *uccredentials.AzureManagedIdentity {
	if s == nil {
		return nil
	}
	return &uccredentials.AzureManagedIdentity{
		AccessConnectorId: optional(s.AccessConnectorID),
		ManagedIdentityId: optional(s.ManagedIdentityID),
	}
}

// amiStateToUpdate converts the managed identity block for update requests.
// The read-only credential_id is carried over from the current state when the
// desired block omits it.
func amiStateToUpdate(desired, current *AzureManagedIdentityState) *uccredentials.AzureManagedIdentity {
	if desired == nil {
		return nil
	}
	ami := amiStateToCreate(desired)
	credentialID := desired.CredentialID
	if credentialID == "" && current != nil {
		credentialID = current.CredentialID
	}
	ami.CredentialId = optional(credentialID)
	return ami
}

func amiSdkToState(r *uccredentials.AzureManagedIdentity) *AzureManagedIdentityState {
	if r == nil {
		return nil
	}
	return &AzureManagedIdentityState{
		AccessConnectorID: deref(r.AccessConnectorId),
		ManagedIdentityID: deref(r.ManagedIdentityId),
		CredentialID:      deref(r.CredentialId),
	}
}

func aspStateToSdk(s *AzureServicePrincipalState) *uccredentials.AzureServicePrincipal {
	if s == nil {
		return nil
	}
	return &uccredentials.AzureServicePrincipal{
		ApplicationId: optional(s.ApplicationID),
		DirectoryId:   optional(s.DirectoryID),
		ClientSecret:  optional(s.ClientSecret.Value()),
	}
}

func aspSdkToState(s *uccredentials.AzureServicePrincipal) *AzureServicePrincipalState {
	if s == nil {
		return nil
	}
	// client_secret is write-only and never returned; leave it empty.
	return &AzureServicePrincipalState{
		ApplicationID: deref(s.ApplicationId),
		DirectoryID:   deref(s.DirectoryId),
	}
}

// buildStorageCredentialCreate maps the desired state onto a create request.
// read_only is always sent so false is enforced; the credential block is a
// oneof chosen from the managed identity or service principal block.
func buildStorageCredentialCreate(desired *StorageCredentialState) uccredentials.CreateStorageCredentialRequest {
	req := uccredentials.CreateStorageCredentialRequest{
		Name:           new(desired.Name),
		Comment:        optional(desired.Comment),
		ReadOnly:       new(desired.ReadOnly),
		SkipValidation: optional(desired.SkipValidation),
	}
	switch {
	case desired.AzureManagedIdentity != nil:
		req.Credential = &uccredentials.CreateStorageCredentialRequest_Credential_AzureManagedIdentity{
			AzureManagedIdentity: *amiStateToCreate(desired.AzureManagedIdentity),
		}
	case desired.AzureServicePrincipal != nil:
		req.Credential = &uccredentials.CreateStorageCredentialRequest_Credential_AzureServicePrincipal{
			AzureServicePrincipal: *aspStateToSdk(desired.AzureServicePrincipal),
		}
	}
	return req
}

// buildStorageCredentialUpdate maps the desired state onto an update request
// for an existing credential; the nested credential_id carries over from
// current when the desired managed identity block omits it.
func buildStorageCredentialUpdate(desired, current *StorageCredentialState) uccredentials.UpdateStorageCredentialRequest {
	req := uccredentials.UpdateStorageCredentialRequest{
		NameArg:        new(desired.Name),
		Comment:        optional(desired.Comment),
		Owner:          optional(desired.Owner),
		IsolationMode:  uccredentials.IsolationMode(desired.IsolationMode),
		ReadOnly:       new(desired.ReadOnly),
		SkipValidation: optional(desired.SkipValidation),
	}
	switch {
	case desired.AzureManagedIdentity != nil:
		req.Credential = &uccredentials.UpdateStorageCredentialRequest_Credential_AzureManagedIdentity{
			AzureManagedIdentity: *amiStateToUpdate(desired.AzureManagedIdentity, current.AzureManagedIdentity),
		}
	case desired.AzureServicePrincipal != nil:
		req.Credential = &uccredentials.UpdateStorageCredentialRequest_Credential_AzureServicePrincipal{
			AzureServicePrincipal: *aspStateToSdk(desired.AzureServicePrincipal),
		}
	}
	return req
}

func storageCredentialInfoToState(c *uccredentials.StorageCredentialInfo) StorageCredentialState {
	state := StorageCredentialState{
		Name:          deref(c.Name),
		Comment:       deref(c.Comment),
		Owner:         deref(c.Owner),
		IsolationMode: string(c.IsolationMode),
		ID:            deref(c.Id),
		MetastoreID:   deref(c.MetastoreId),
		ReadOnly:      deref(c.ReadOnly),
	}
	switch cred := c.Credential.(type) {
	case *uccredentials.StorageCredentialInfo_Credential_AzureManagedIdentity:
		state.AzureManagedIdentity = amiSdkToState(&cred.AzureManagedIdentity)
	case *uccredentials.StorageCredentialInfo_Credential_AzureServicePrincipal:
		state.AzureServicePrincipal = aspSdkToState(&cred.AzureServicePrincipal)
	}
	state.SetExist(true)
	return state
}

func (h *StorageCredentialHandler) Get(ctx context.Context, in StorageCredentialState) (StorageCredentialState, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "StorageCredential", "name="+in.Name)
	c, err := w.GetStorageCredential(ctx, uccredentials.GetStorageCredentialRequest{NameArg: new(in.Name)})
	if err != nil {
		if isNotFound(err) {
			logInfof(MsgNotFound, "StorageCredential", "name="+in.Name)
			return dsc.NotFound(StorageCredentialState{Name: in.Name}, "StorageCredential", "name="+in.Name)
		}
		return in, fmt.Errorf("failed to get storage credential: %w", err)
	}

	return storageCredentialInfoToState(c), nil
}

func (h *StorageCredentialHandler) Set(ctx context.Context, desired StorageCredentialState) (StorageCredentialState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "StorageCredential", "name="+desired.Name)
		updated, err := w.UpdateStorageCredential(ctx, buildStorageCredentialUpdate(&desired, &current))
		if err != nil {
			return desired, fmt.Errorf("failed to update storage credential: %w", err)
		}
		return storageCredentialInfoToState(updated), nil
	}

	if err := requireAtLeastOneCredentialBlock(desired.AzureManagedIdentity, desired.AzureServicePrincipal); err != nil {
		return desired, err
	}

	logInfof(MsgCreate, "StorageCredential", "name="+desired.Name)
	if _, err := w.CreateStorageCredential(ctx, buildStorageCredentialCreate(&desired)); err != nil {
		return desired, fmt.Errorf("failed to create storage credential: %w", err)
	}

	// Owner and isolation mode are not part of the create API; apply them
	// with a follow-up update when specified.
	if desired.Owner != "" || desired.IsolationMode != "" {
		if _, err := w.UpdateStorageCredential(ctx, uccredentials.UpdateStorageCredentialRequest{
			NameArg:       new(desired.Name),
			Owner:         optional(desired.Owner),
			IsolationMode: uccredentials.IsolationMode(desired.IsolationMode),
		}); err != nil {
			return desired, fmt.Errorf("failed to apply post-create storage credential settings: %w", err)
		}
	}

	return h.Get(ctx, desired)
}

// projectStorageCredentialCreate returns the state Set's create path would
// produce. id, metastore_id, and the nested credential_id are computed by the
// server and stay empty; client_secret is a write-only secret that never
// appears in Get output, so a projection never carries it. Owner and isolation_mode are
// applied by the chained post-create update.
func projectStorageCredentialCreate(desired *StorageCredentialState) StorageCredentialState {
	projected := StorageCredentialState{
		Name:                  desired.Name,
		Comment:               desired.Comment,
		Owner:                 desired.Owner,
		IsolationMode:         desired.IsolationMode,
		ReadOnly:              desired.ReadOnly,
		AzureManagedIdentity:  cloneAmiWithoutCredentialID(desired.AzureManagedIdentity),
		AzureServicePrincipal: cloneAspWithoutSecret(desired.AzureServicePrincipal),
	}
	projected.SetExist(true)
	return projected
}

// projectStorageCredentialUpdate mirrors buildStorageCredentialUpdate:
// read_only is always sent (desired always wins); other fields follow
// omit-empty semantics. The nested credential_id carries over from current.
func projectStorageCredentialUpdate(desired, current *StorageCredentialState) StorageCredentialState {
	projected := *current
	projected.ReadOnly = desired.ReadOnly
	if desired.Comment != "" {
		projected.Comment = desired.Comment
	}
	if desired.Owner != "" {
		projected.Owner = desired.Owner
	}
	if desired.IsolationMode != "" {
		projected.IsolationMode = desired.IsolationMode
	}
	if desired.AzureManagedIdentity != nil {
		ami := *desired.AzureManagedIdentity
		if ami.CredentialID == "" && current.AzureManagedIdentity != nil {
			ami.CredentialID = current.AzureManagedIdentity.CredentialID
		}
		projected.AzureManagedIdentity = &ami
		projected.AzureServicePrincipal = nil
	}
	if desired.AzureServicePrincipal != nil {
		projected.AzureServicePrincipal = cloneAspWithoutSecret(desired.AzureServicePrincipal)
		projected.AzureManagedIdentity = nil
	}
	projected.SetExist(true)
	return projected
}

func cloneAmiWithoutCredentialID(s *AzureManagedIdentityState) *AzureManagedIdentityState {
	if s == nil {
		return nil
	}
	return &AzureManagedIdentityState{
		AccessConnectorID: s.AccessConnectorID,
		ManagedIdentityID: s.ManagedIdentityID,
	}
}

func cloneAspWithoutSecret(s *AzureServicePrincipalState) *AzureServicePrincipalState {
	if s == nil {
		return nil
	}
	return &AzureServicePrincipalState{
		ApplicationID: s.ApplicationID,
		DirectoryID:   s.DirectoryID,
	}
}

// SetWhatIf predicts the state Set would produce without touching the
// storage credential.
func (h *StorageCredentialHandler) SetWhatIf(ctx context.Context, desired StorageCredentialState) (StorageCredentialState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "StorageCredential", "name="+desired.Name)
		return projectStorageCredentialUpdate(&desired, &current), nil
	}

	if err := requireAtLeastOneCredentialBlock(desired.AzureManagedIdentity, desired.AzureServicePrincipal); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "StorageCredential", "name="+desired.Name)
	return projectStorageCredentialCreate(&desired), nil
}

// normalizeStorageCredentialDesired prepares a desired credential-style state
// for comparison against the actual state: skip_validation is a write-only
// behavior toggle, client_secret is never returned by the API, and the
// nested credential_id is server-computed, so all three would otherwise
// report permanent drift.
func normalizeStorageCredentialDesired(desired, actual *StorageCredentialState) StorageCredentialState {
	norm := *desired
	norm.SkipValidation = false
	norm.AzureServicePrincipal = cloneAspWithoutSecret(norm.AzureServicePrincipal)
	if norm.AzureManagedIdentity != nil {
		ami := *norm.AzureManagedIdentity
		if actual.AzureManagedIdentity != nil {
			if ami.CredentialID == "" {
				ami.CredentialID = actual.AzureManagedIdentity.CredentialID
			}
			if ami.ManagedIdentityID == "" {
				ami.ManagedIdentityID = actual.AzureManagedIdentity.ManagedIdentityID
			}
		}
		norm.AzureManagedIdentity = &ami
	}
	return norm
}

// Test compares desired against actual with credential-specific
// normalization: server-computed nested fields (credential_id,
// system-assigned managed_identity_id) are derived from the actual state and
// write-only fields (client_secret, skip_validation) are excluded.
func (h *StorageCredentialHandler) Test(ctx context.Context, desired StorageCredentialState) (dsc.TestResult[StorageCredentialState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[StorageCredentialState]{}, err
	}

	result := dsc.TestResult[StorageCredentialState]{ActualState: actual}
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	normalized := normalizeStorageCredentialDesired(&desired, &actual)
	result.DifferingProperties = dsc.CompareStates(normalized, actual)
	return result, nil
}

func (h *StorageCredentialHandler) Delete(ctx context.Context, in StorageCredentialState) error {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "StorageCredential", "name="+in.Name)
	_, err = w.DeleteStorageCredential(ctx, uccredentials.DeleteStorageCredentialRequest{
		NameArg: new(in.Name),
		Force:   new(true),
	})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the storage
// credential.
func (h *StorageCredentialHandler) DeleteWhatIf(ctx context.Context, in StorageCredentialState) ([]string, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "StorageCredential", "name="+in.Name), nil
}

func (h *StorageCredentialHandler) Export(ctx context.Context, _ StorageCredentialState) ([]StorageCredentialState, error) {
	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "StorageCredential")
	list, err := collectAll(w.ListStorageCredentialsIter(ctx, uccredentials.ListStorageCredentialsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list storage credentials: %w", err)
	}

	var all []StorageCredentialState
	for _, c := range list {
		all = append(all, storageCredentialInfoToState(c))
	}

	return all, nil
}
