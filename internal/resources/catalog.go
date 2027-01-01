package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/catalogs/v1"
)

// CatalogState represents the full state of a Unity Catalog catalog.
type CatalogState struct {
	dsc.ExistProperty
	Properties                   map[string]string `json:"properties,omitempty" description:"A map of key-value properties attached to the catalog."`
	Options                      map[string]string `json:"options,omitempty" description:"A map of key-value options attached to the catalog."`
	Name                         string            `json:"name" description:"Name of the catalog. This is the unique identifier used for lookup."`
	Comment                      string            `json:"comment,omitempty" description:"User-provided free-form text description."`
	Owner                        string            `json:"owner,omitempty" description:"Username of the current owner of the catalog."`
	IsolationMode                string            `json:"isolation_mode,omitempty" description:"Whether the catalog is accessible from all workspaces or a specific set. Valid values: ISOLATED, OPEN." enum:"ISOLATED,OPEN" dsc:"openEnum"`
	StorageRoot                  string            `json:"storage_root,omitempty" description:"Storage root URL for managed tables within the catalog."`
	StorageLocation              string            `json:"storage_location,omitempty" description:"Storage location URL (full path) for managed tables within the catalog. (read-only)" dsc:"readOnly"`
	ConnectionName               string            `json:"connection_name,omitempty" description:"The name of the connection to an external data source."`
	ProviderName                 string            `json:"provider_name,omitempty" description:"The name of the delta sharing provider."`
	ShareName                    string            `json:"share_name,omitempty" description:"The name of the share under the share provider."`
	EnablePredictiveOptimization string            `json:"enable_predictive_optimization,omitempty" description:"Whether predictive optimization should be enabled. Valid values: DISABLE, ENABLE, INHERIT." enum:"DISABLE,ENABLE,INHERIT" dsc:"openEnum"`
	CatalogType                  string            `json:"catalog_type,omitempty" description:"Type of the catalog. (read-only)" dsc:"readOnly"`
	MetastoreID                  string            `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
}

// ExportName names an exported catalog after the catalog itself.
func (s CatalogState) ExportName() string {
	return s.Name
}

func catalogConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/Catalog",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog catalogs in a Databricks workspace.",
		Tags:         []string{"databricks", "catalog", "unitycatalog"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog catalogs.",
			AllowAdditionalProperties: true,
		},
	}
}

// CatalogHandler handles Catalog resource operations.
type CatalogHandler struct{}

func catalogInfoToState(c *catalogs.CatalogInfo) CatalogState {
	state := CatalogState{
		Name:                         deref(c.Name),
		Comment:                      deref(c.Comment),
		Owner:                        deref(c.Owner),
		IsolationMode:                string(c.IsolationMode),
		StorageRoot:                  deref(c.StorageRoot),
		StorageLocation:              deref(c.StorageLocation),
		ConnectionName:               deref(c.ConnectionName),
		ProviderName:                 deref(c.ProviderName),
		ShareName:                    deref(c.ShareName),
		EnablePredictiveOptimization: deref(c.EnablePredictiveOptimization),
		CatalogType:                  string(c.CatalogType),
		MetastoreID:                  deref(c.MetastoreId),
		Properties:                   c.Properties,
		Options:                      c.Options,
	}
	state.SetExist(true)
	return state
}

func (h *CatalogHandler) Get(ctx context.Context, in CatalogState) (CatalogState, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, catalogs.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "Catalog", "name="+in.Name)
	c, err := w.GetCatalog(ctx, catalogs.GetCatalogRequest{NameArg: new(in.Name)})
	if err != nil {
		if isNotFound(err) {
			logInfof(MsgNotFound, "Catalog", "name="+in.Name)
			return dsc.NotFound(CatalogState{Name: in.Name}, "Catalog", "name="+in.Name)
		}
		return in, fmt.Errorf("failed to get catalog: %w", err)
	}

	return catalogInfoToState(c), nil
}

func (h *CatalogHandler) Set(ctx context.Context, desired CatalogState) (CatalogState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, catalogs.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "Catalog", "name="+desired.Name)
		updated, err := w.UpdateCatalog(ctx, catalogs.UpdateCatalogRequest{
			NameArg:                      new(desired.Name),
			Comment:                      optional(desired.Comment),
			Owner:                        optional(desired.Owner),
			IsolationMode:                catalogs.CatalogIsolationMode(desired.IsolationMode),
			EnablePredictiveOptimization: optional(desired.EnablePredictiveOptimization),
			Properties:                   desired.Properties,
			Options:                      desired.Options,
		})
		if err != nil {
			return desired, fmt.Errorf("failed to update catalog: %w", err)
		}
		return catalogInfoToState(updated), nil
	}

	logInfof(MsgCreate, "Catalog", "name="+desired.Name)
	created, err := w.CreateCatalog(ctx, catalogs.CreateCatalogRequest{
		Name:           new(desired.Name),
		Comment:        optional(desired.Comment),
		StorageRoot:    optional(desired.StorageRoot),
		ConnectionName: optional(desired.ConnectionName),
		ProviderName:   optional(desired.ProviderName),
		ShareName:      optional(desired.ShareName),
		Properties:     desired.Properties,
		Options:        desired.Options,
	})
	if err != nil {
		return desired, fmt.Errorf("failed to create catalog: %w", err)
	}
	return catalogInfoToState(created), nil
}

// projectCatalogCreate returns the state Set's create path would produce.
// Owner, catalog_type, metastore_id, and storage_location are computed by the
// server and stay empty.
func projectCatalogCreate(desired *CatalogState) CatalogState {
	projected := CatalogState{
		Name:           desired.Name,
		Comment:        desired.Comment,
		StorageRoot:    desired.StorageRoot,
		ConnectionName: desired.ConnectionName,
		ProviderName:   desired.ProviderName,
		ShareName:      desired.ShareName,
		Properties:     desired.Properties,
		Options:        desired.Options,
	}
	projected.SetExist(true)
	return projected
}

// projectCatalogUpdate mirrors the update request: empty values are omitted,
// so non-empty desired fields win; immutable and computed fields carry over
// from the current state.
func projectCatalogUpdate(desired, current *CatalogState) CatalogState {
	projected := *current
	if desired.Comment != "" {
		projected.Comment = desired.Comment
	}
	if desired.Owner != "" {
		projected.Owner = desired.Owner
	}
	if desired.IsolationMode != "" {
		projected.IsolationMode = desired.IsolationMode
	}
	if desired.EnablePredictiveOptimization != "" {
		projected.EnablePredictiveOptimization = desired.EnablePredictiveOptimization
	}
	if len(desired.Properties) > 0 {
		projected.Properties = desired.Properties
	}
	if len(desired.Options) > 0 {
		projected.Options = desired.Options
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the catalog.
func (h *CatalogHandler) SetWhatIf(ctx context.Context, desired CatalogState) (CatalogState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "Catalog", "name="+desired.Name)
		return projectCatalogUpdate(&desired, &current), nil
	}

	logInfof(MsgWhatIfCreate, "Catalog", "name="+desired.Name)
	return projectCatalogCreate(&desired), nil
}

func (h *CatalogHandler) Test(ctx context.Context, desired CatalogState) (dsc.TestResult[CatalogState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[CatalogState]{}, err
	}

	result := dsc.TestResult[CatalogState]{ActualState: actual}
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *CatalogHandler) Delete(ctx context.Context, in CatalogState) error {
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

	w, err := workspaceClient(ctx, catalogs.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "Catalog", "name="+in.Name)
	_, err = w.DeleteCatalog(ctx, catalogs.DeleteCatalogRequest{
		NameArg: new(in.Name),
		Force:   new(true),
	})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the catalog.
func (h *CatalogHandler) DeleteWhatIf(ctx context.Context, in CatalogState) ([]string, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Catalog", "name="+in.Name), nil
}

func (h *CatalogHandler) Export(ctx context.Context, _ CatalogState) ([]CatalogState, error) {
	w, err := workspaceClient(ctx, catalogs.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Catalog")
	all, err := collectAll(w.ListCatalogsIter(ctx, catalogs.ListCatalogsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list catalogs: %w", err)
	}

	var states []CatalogState
	for _, c := range all {
		states = append(states, catalogInfoToState(c))
	}

	return states, nil
}
