package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/externallocations/v1"
)

// ExternalLocationState represents the full state of a Unity Catalog external
// location. Renames are not modeled (rename = delete + create). File event
// and encryption settings are out of scope for this resource version.
type ExternalLocationState struct {
	dsc.ExistProperty
	Name           string `json:"name" description:"Name of the external location."`
	URL            string `json:"url,omitempty" description:"Storage URL of the external location (e.g. abfss://container@account.dfs.core.windows.net/path). Required when creating."`
	CredentialName string `json:"credential_name,omitempty" description:"Name of the storage credential used with this location. Required when creating."`
	Comment        string `json:"comment,omitempty" description:"User-provided free-form text description."`
	Owner          string `json:"owner,omitempty" description:"Username of the current owner of the external location."`
	IsolationMode  string `json:"isolation_mode,omitempty" description:"Whether the location is accessible from all workspaces or a specific set. Valid values: ISOLATION_MODE_ISOLATED, ISOLATION_MODE_OPEN." enum:"ISOLATION_MODE_ISOLATED,ISOLATION_MODE_OPEN" dsc:"openEnum"`
	CredentialID   string `json:"credential_id,omitempty" description:"Unique identifier of the storage credential used with this location. (read-only)" dsc:"readOnly"`
	MetastoreID    string `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
	ReadOnly       bool   `json:"read_only" dsc:"optional" description:"Whether the external location is read-only."`
	Fallback       bool   `json:"fallback" dsc:"optional" description:"Whether to enable fallback mode, serving requests through cluster/warehouse credentials when access fails."`
	SkipValidation bool   `json:"skip_validation,omitempty" description:"Skip validation of the location's storage credential when creating or updating. Write-only behavior toggle: specifying it causes reported drift in test."`
}

// ExportName names an exported external location after the location.
func (s ExternalLocationState) ExportName() string {
	return s.Name
}

func externalLocationConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/ExternalLocation",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog external locations in a Databricks workspace.",
		Tags:         []string{"databricks", "externallocation", "unitycatalog", "storage"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog external locations.",
			AllowAdditionalProperties: true,
		},
	}
}

// ExternalLocationHandler handles ExternalLocation resource operations.
type ExternalLocationHandler struct{}

func externalLocationInfoToState(e *externallocations.ExternalLocationInfo) ExternalLocationState {
	state := ExternalLocationState{
		Name:           deref(e.Name),
		URL:            deref(e.Url),
		CredentialName: deref(e.CredentialName),
		Comment:        deref(e.Comment),
		Owner:          deref(e.Owner),
		IsolationMode:  string(e.IsolationMode),
		CredentialID:   deref(e.CredentialId),
		MetastoreID:    deref(e.MetastoreId),
		ReadOnly:       deref(e.ReadOnly),
		Fallback:       deref(e.Fallback),
	}
	state.SetExist(true)
	return state
}

func (h *ExternalLocationHandler) Get(ctx context.Context, in ExternalLocationState) (ExternalLocationState, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, externallocations.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "ExternalLocation", "name="+in.Name)
	e, err := w.GetExternalLocation(ctx, externallocations.GetExternalLocationRequest{NameArg: new(in.Name)})
	if err != nil {
		if isNotFound(err) {
			logInfof(MsgNotFound, "ExternalLocation", "name="+in.Name)
			return dsc.NotFound(ExternalLocationState{Name: in.Name}, "ExternalLocation", "name="+in.Name)
		}
		return in, fmt.Errorf("failed to get external location: %w", err)
	}

	return externalLocationInfoToState(e), nil
}

func (h *ExternalLocationHandler) Set(ctx context.Context, desired ExternalLocationState) (ExternalLocationState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, externallocations.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "ExternalLocation", "name="+desired.Name)
		updated, err := w.UpdateExternalLocation(ctx, externallocations.UpdateExternalLocationRequest{
			NameArg:        new(desired.Name),
			Url:            optional(desired.URL),
			CredentialName: optional(desired.CredentialName),
			Comment:        optional(desired.Comment),
			Owner:          optional(desired.Owner),
			IsolationMode:  externallocations.IsolationMode(desired.IsolationMode),
			// read_only and fallback are always sent so false is enforced.
			ReadOnly:       new(desired.ReadOnly),
			Fallback:       new(desired.Fallback),
			SkipValidation: optional(desired.SkipValidation),
		})
		if err != nil {
			return desired, fmt.Errorf("failed to update external location: %w", err)
		}
		return externalLocationInfoToState(updated), nil
	}

	if err := requireFields(
		field{"url", desired.URL},
		field{"credential_name", desired.CredentialName},
	); err != nil {
		return desired, err
	}

	logInfof(MsgCreate, "ExternalLocation", "name="+desired.Name)
	if _, err := w.CreateExternalLocation(ctx, externallocations.CreateExternalLocationRequest{
		Name:           new(desired.Name),
		Url:            new(desired.URL),
		CredentialName: new(desired.CredentialName),
		Comment:        optional(desired.Comment),
		ReadOnly:       new(desired.ReadOnly),
		Fallback:       new(desired.Fallback),
		SkipValidation: optional(desired.SkipValidation),
	}); err != nil {
		return desired, fmt.Errorf("failed to create external location: %w", err)
	}

	// Owner and isolation mode are not part of the create API; apply them
	// with a follow-up update when specified.
	if desired.Owner != "" || desired.IsolationMode != "" {
		if _, err := w.UpdateExternalLocation(ctx, externallocations.UpdateExternalLocationRequest{
			NameArg:       new(desired.Name),
			Owner:         optional(desired.Owner),
			IsolationMode: externallocations.IsolationMode(desired.IsolationMode),
		}); err != nil {
			return desired, fmt.Errorf("failed to apply post-create external location settings: %w", err)
		}
	}

	return h.Get(ctx, desired)
}

// projectExternalLocationCreate returns the state Set's create path would
// produce. credential_id and metastore_id are computed by the server and stay
// empty. Owner and isolation_mode are applied by the chained post-create
// update; skip_validation is a write-only toggle and never appears in Get
// output, so it is omitted.
func projectExternalLocationCreate(desired *ExternalLocationState) ExternalLocationState {
	projected := ExternalLocationState{
		Name:           desired.Name,
		URL:            desired.URL,
		CredentialName: desired.CredentialName,
		Comment:        desired.Comment,
		Owner:          desired.Owner,
		IsolationMode:  desired.IsolationMode,
		ReadOnly:       desired.ReadOnly,
		Fallback:       desired.Fallback,
	}
	projected.SetExist(true)
	return projected
}

// projectExternalLocationUpdate mirrors the update request: read_only and
// fallback are always sent (desired always wins); other fields follow
// omit-empty semantics.
func projectExternalLocationUpdate(desired, current *ExternalLocationState) ExternalLocationState {
	projected := *current
	projected.ReadOnly = desired.ReadOnly
	projected.Fallback = desired.Fallback
	if desired.URL != "" {
		projected.URL = desired.URL
	}
	if desired.CredentialName != "" {
		projected.CredentialName = desired.CredentialName
		// The linked credential changes; its id is unknown until re-read.
		if current.CredentialName != desired.CredentialName {
			projected.CredentialID = ""
		}
	}
	if desired.Comment != "" {
		projected.Comment = desired.Comment
	}
	if desired.Owner != "" {
		projected.Owner = desired.Owner
	}
	if desired.IsolationMode != "" {
		projected.IsolationMode = desired.IsolationMode
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the
// external location.
func (h *ExternalLocationHandler) SetWhatIf(ctx context.Context, desired ExternalLocationState) (ExternalLocationState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "ExternalLocation", "name="+desired.Name)
		return projectExternalLocationUpdate(&desired, &current), nil
	}

	if err := requireFields(
		field{"url", desired.URL},
		field{"credential_name", desired.CredentialName},
	); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "ExternalLocation", "name="+desired.Name)
	return projectExternalLocationCreate(&desired), nil
}

func (h *ExternalLocationHandler) Delete(ctx context.Context, in ExternalLocationState) error {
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

	w, err := workspaceClient(ctx, externallocations.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "ExternalLocation", "name="+in.Name)
	_, err = w.DeleteExternalLocation(ctx, externallocations.DeleteExternalLocationRequest{
		NameArg: new(in.Name),
		Force:   new(true),
	})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the external
// location.
func (h *ExternalLocationHandler) DeleteWhatIf(ctx context.Context, in ExternalLocationState) ([]string, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "ExternalLocation", "name="+in.Name), nil
}

func (h *ExternalLocationHandler) Export(ctx context.Context, _ ExternalLocationState) ([]ExternalLocationState, error) {
	w, err := workspaceClient(ctx, externallocations.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "ExternalLocation")
	locations, err := collectAll(w.ListExternalLocationsIter(ctx, externallocations.ListExternalLocationsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list external locations: %w", err)
	}

	var all []ExternalLocationState
	for _, e := range locations {
		all = append(all, externalLocationInfoToState(e))
	}

	return all, nil
}
