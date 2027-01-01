package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	uccredentials "github.com/databricks/sdk-go/uc/credentials/v1"
)

// ServiceCredentialState represents the full state of a Unity Catalog
// credential (the unified credentials API, used for service credentials).
type ServiceCredentialState struct {
	dsc.ExistProperty
	AzureManagedIdentity  *AzureManagedIdentityState  `json:"azure_managed_identity,omitempty" description:"Azure managed identity credential configuration."`
	AzureServicePrincipal *AzureServicePrincipalState `json:"azure_service_principal,omitempty" description:"Azure service principal credential configuration."`
	Name                  string                      `json:"name" description:"Name of the credential. Unique among storage and service credentials within the metastore."`
	Purpose               string                      `json:"purpose,omitempty" description:"Deprecated. The Credentials API no longer accepts or returns a purpose; the value is ignored and retained only for schema compatibility. Known values: SERVICE, STORAGE." enum:"SERVICE,STORAGE" dsc:"openEnum"`
	Comment               string                      `json:"comment,omitempty" description:"User-provided free-form text description."`
	Owner                 string                      `json:"owner,omitempty" description:"Username of the current owner of the credential."`
	IsolationMode         string                      `json:"isolation_mode,omitempty" description:"Whether the credential is accessible from all workspaces or a specific set. Valid values: ISOLATION_MODE_ISOLATED, ISOLATION_MODE_OPEN." enum:"ISOLATION_MODE_ISOLATED,ISOLATION_MODE_OPEN" dsc:"openEnum"`
	ID                    string                      `json:"id,omitempty" description:"Unique identifier of the credential. (read-only)" dsc:"readOnly"`
	MetastoreID           string                      `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
	ReadOnly              bool                        `json:"read_only" dsc:"optional" description:"Whether the credential is usable only for read operations."`
	SkipValidation        bool                        `json:"skip_validation,omitempty" description:"Skip validation of the credential when creating or updating. Write-only behavior toggle."`
}

// ExportName names an exported credential after the credential.
func (s ServiceCredentialState) ExportName() string {
	return s.Name
}

func serviceCredentialConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/ServiceCredential",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog service credentials in a Databricks workspace.",
		Tags:         []string{"databricks", "servicecredential", "unitycatalog"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog service credentials.",
			AllowAdditionalProperties: true,
		},
	}
}

// ServiceCredentialHandler handles ServiceCredential resource operations.
type ServiceCredentialHandler struct{}

// buildServiceCredentialCreate maps the desired state onto a create request.
// read_only is always sent so false is enforced; the credential block is a
// oneof chosen from the managed identity or service principal block.
func buildServiceCredentialCreate(desired *ServiceCredentialState) uccredentials.CreateCredentialRequest {
	req := uccredentials.CreateCredentialRequest{
		Name:           new(desired.Name),
		Comment:        optional(desired.Comment),
		ReadOnly:       new(desired.ReadOnly),
		SkipValidation: optional(desired.SkipValidation),
	}
	switch {
	case desired.AzureManagedIdentity != nil:
		req.Credential = &uccredentials.CreateCredentialRequest_Credential_AzureManagedIdentity{
			AzureManagedIdentity: *amiStateToCreate(desired.AzureManagedIdentity),
		}
	case desired.AzureServicePrincipal != nil:
		req.Credential = &uccredentials.CreateCredentialRequest_Credential_AzureServicePrincipal{
			AzureServicePrincipal: *aspStateToSdk(desired.AzureServicePrincipal),
		}
	}
	return req
}

// buildServiceCredentialUpdate maps the desired state onto an update request
// for an existing credential; the nested credential_id carries over from
// current when the desired managed identity block omits it.
func buildServiceCredentialUpdate(desired, current *ServiceCredentialState) uccredentials.UpdateCredentialRequest {
	req := uccredentials.UpdateCredentialRequest{
		NameArg:        new(desired.Name),
		Comment:        optional(desired.Comment),
		Owner:          optional(desired.Owner),
		IsolationMode:  uccredentials.IsolationMode(desired.IsolationMode),
		ReadOnly:       new(desired.ReadOnly),
		SkipValidation: optional(desired.SkipValidation),
	}
	switch {
	case desired.AzureManagedIdentity != nil:
		req.Credential = &uccredentials.UpdateCredentialRequest_Credential_AzureManagedIdentity{
			AzureManagedIdentity: *amiStateToUpdate(desired.AzureManagedIdentity, current.AzureManagedIdentity),
		}
	case desired.AzureServicePrincipal != nil:
		req.Credential = &uccredentials.UpdateCredentialRequest_Credential_AzureServicePrincipal{
			AzureServicePrincipal: *aspStateToSdk(desired.AzureServicePrincipal),
		}
	}
	return req
}

// serviceCredentialScalars builds the state from the scalar fields shared by
// the get/create/update response and the list entry types.
func serviceCredentialScalars(name, comment, owner *string, isolationMode uccredentials.IsolationMode, id, metastoreID *string, readOnly *bool) ServiceCredentialState {
	state := ServiceCredentialState{
		Name:          deref(name),
		Comment:       deref(comment),
		Owner:         deref(owner),
		IsolationMode: string(isolationMode),
		ID:            deref(id),
		MetastoreID:   deref(metastoreID),
		ReadOnly:      deref(readOnly),
	}
	state.SetExist(true)
	return state
}

// serviceCredentialFromStorageInfo converts the get/create/update response
// (which the credentials API shares with storage credentials) to state.
func serviceCredentialFromStorageInfo(c *uccredentials.StorageCredentialInfo) ServiceCredentialState {
	state := serviceCredentialScalars(c.Name, c.Comment, c.Owner, c.IsolationMode, c.Id, c.MetastoreId, c.ReadOnly)
	switch cred := c.Credential.(type) {
	case *uccredentials.StorageCredentialInfo_Credential_AzureManagedIdentity:
		state.AzureManagedIdentity = amiSdkToState(&cred.AzureManagedIdentity)
	case *uccredentials.StorageCredentialInfo_Credential_AzureServicePrincipal:
		state.AzureServicePrincipal = aspSdkToState(&cred.AzureServicePrincipal)
	}
	return state
}

// credentialInfoToState converts a list entry to state.
func credentialInfoToState(c *uccredentials.CredentialInfo) ServiceCredentialState {
	state := serviceCredentialScalars(c.Name, c.Comment, c.Owner, c.IsolationMode, c.Id, c.MetastoreId, c.ReadOnly)
	switch cred := c.Credential.(type) {
	case *uccredentials.CredentialInfo_Credential_AzureManagedIdentity:
		state.AzureManagedIdentity = amiSdkToState(&cred.AzureManagedIdentity)
	case *uccredentials.CredentialInfo_Credential_AzureServicePrincipal:
		state.AzureServicePrincipal = aspSdkToState(&cred.AzureServicePrincipal)
	}
	return state
}

func (h *ServiceCredentialHandler) Get(ctx context.Context, in ServiceCredentialState) (ServiceCredentialState, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "ServiceCredential", "name="+in.Name)
	c, err := w.GetCredential(ctx, uccredentials.GetCredentialRequest{NameArg: new(in.Name)})
	if err != nil {
		if isNotFound(err) {
			logInfof(MsgNotFound, "ServiceCredential", "name="+in.Name)
			return dsc.NotFound(ServiceCredentialState{Name: in.Name}, "ServiceCredential", "name="+in.Name)
		}
		return in, fmt.Errorf("failed to get service credential: %w", err)
	}

	return serviceCredentialFromStorageInfo(c), nil
}

func (h *ServiceCredentialHandler) Set(ctx context.Context, desired ServiceCredentialState) (ServiceCredentialState, error) {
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
		logInfof(MsgUpdate, "ServiceCredential", "name="+desired.Name)
		updated, err := w.UpdateCredential(ctx, buildServiceCredentialUpdate(&desired, &current))
		if err != nil {
			return desired, fmt.Errorf("failed to update service credential: %w", err)
		}
		return serviceCredentialFromStorageInfo(updated), nil
	}

	if err := requireAtLeastOneCredentialBlock(desired.AzureManagedIdentity, desired.AzureServicePrincipal); err != nil {
		return desired, err
	}

	logInfof(MsgCreate, "ServiceCredential", "name="+desired.Name)
	if _, err := w.CreateCredential(ctx, buildServiceCredentialCreate(&desired)); err != nil {
		return desired, fmt.Errorf("failed to create service credential: %w", err)
	}

	// Owner and isolation mode are not part of the create API; apply them
	// with a follow-up update when specified.
	if desired.Owner != "" || desired.IsolationMode != "" {
		if _, err := w.UpdateCredential(ctx, uccredentials.UpdateCredentialRequest{
			NameArg:       new(desired.Name),
			Owner:         optional(desired.Owner),
			IsolationMode: uccredentials.IsolationMode(desired.IsolationMode),
		}); err != nil {
			return desired, fmt.Errorf("failed to apply post-create service credential settings: %w", err)
		}
	}

	return h.Get(ctx, desired)
}

// projectServiceCredentialCreate returns the state Set's create path would
// produce. id, metastore_id, and the nested credential_id stay empty;
// client_secret is a write-only secret and is never carried; purpose is not
// returned by the API and stays empty. Owner and isolation_mode are applied
// by the chained post-create update.
func projectServiceCredentialCreate(desired *ServiceCredentialState) ServiceCredentialState {
	projected := ServiceCredentialState{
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

// projectServiceCredentialUpdate mirrors buildServiceCredentialUpdate:
// read_only is always sent (desired always wins); other fields follow
// omit-empty semantics.
func projectServiceCredentialUpdate(desired, current *ServiceCredentialState) ServiceCredentialState {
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

// SetWhatIf predicts the state Set would produce without touching the
// credential.
func (h *ServiceCredentialHandler) SetWhatIf(ctx context.Context, desired ServiceCredentialState) (ServiceCredentialState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "ServiceCredential", "name="+desired.Name)
		return projectServiceCredentialUpdate(&desired, &current), nil
	}

	if err := requireAtLeastOneCredentialBlock(desired.AzureManagedIdentity, desired.AzureServicePrincipal); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "ServiceCredential", "name="+desired.Name)
	return projectServiceCredentialCreate(&desired), nil
}

// normalizeServiceCredentialDesired mirrors the StorageCredential
// normalization: write-only fields are excluded, the deprecated purpose is
// ignored, and server-computed nested fields derive from the actual state.
func normalizeServiceCredentialDesired(desired, actual *ServiceCredentialState) ServiceCredentialState {
	norm := *desired
	norm.SkipValidation = false
	norm.Purpose = ""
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
// normalization (see normalizeServiceCredentialDesired).
func (h *ServiceCredentialHandler) Test(ctx context.Context, desired ServiceCredentialState) (dsc.TestResult[ServiceCredentialState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[ServiceCredentialState]{}, err
	}

	result := dsc.TestResult[ServiceCredentialState]{ActualState: actual}
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	normalized := normalizeServiceCredentialDesired(&desired, &actual)
	result.DifferingProperties = dsc.CompareStates(normalized, actual)
	return result, nil
}

func (h *ServiceCredentialHandler) Delete(ctx context.Context, in ServiceCredentialState) error {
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

	logDebugf(MsgDelete, "ServiceCredential", "name="+in.Name)
	_, err = w.DeleteCredential(ctx, uccredentials.DeleteCredentialRequest{
		NameArg: new(in.Name),
		Force:   new(true),
	})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the credential.
func (h *ServiceCredentialHandler) DeleteWhatIf(ctx context.Context, in ServiceCredentialState) ([]string, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "ServiceCredential", "name="+in.Name), nil
}

func (h *ServiceCredentialHandler) Export(ctx context.Context, _ ServiceCredentialState) ([]ServiceCredentialState, error) {
	w, err := workspaceClient(ctx, uccredentials.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "ServiceCredential")
	list, err := collectAll(w.ListCredentialsIter(ctx, uccredentials.ListCredentialsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list service credentials: %w", err)
	}

	var all []ServiceCredentialState
	for _, c := range list {
		all = append(all, credentialInfoToState(c))
	}

	return all, nil
}
