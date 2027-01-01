package resources

import (
	"context"
	"fmt"
	"strconv"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/workspacebindings/v1"
)

// workspaceBindingDefaultType is the binding type the API applies when a
// binding is added without one.
const workspaceBindingDefaultType = string(workspacebindings.BindingType_BindingTypeReadWrite)

// WorkspaceBindingState represents one workspace bound to one Unity Catalog
// securable. A securable whose isolation mode is ISOLATED is reachable from
// its bound workspaces only.
type WorkspaceBindingState struct {
	dsc.ExistProperty
	SecurableType string `json:"securable_type" description:"The type of the securable bound to the workspace. Known values: catalog, external_location, storage_credential, credential." enum:"catalog,external_location,storage_credential,credential" dsc:"openEnum"`
	SecurableName string `json:"securable_name" description:"The name of the securable bound to the workspace."`
	BindingType   string `json:"binding_type,omitempty" description:"The access the workspace gets to the securable: BINDING_TYPE_READ_WRITE or BINDING_TYPE_READ_ONLY. Defaults to BINDING_TYPE_READ_WRITE when the binding is created." enum:"BINDING_TYPE_READ_WRITE,BINDING_TYPE_READ_ONLY" dsc:"openEnum"`
	WorkspaceID   int64  `json:"workspace_id" description:"The ID of the workspace bound to the securable."`
}

// ExportName names an exported binding by the securable and the workspace
// bound to it.
func (s WorkspaceBindingState) ExportName() string {
	workspace := ""
	if s.WorkspaceID != 0 {
		workspace = "workspace " + strconv.FormatInt(s.WorkspaceID, 10)
	}
	return joinNonEmpty(" ", s.SecurableType, s.SecurableName, workspace)
}

func workspaceBindingConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/WorkspaceBinding",
		Version:      resourceVersion(),
		Description:  "Manage Databricks Unity Catalog workspace bindings.",
		Tags:         []string{"databricks", "unitycatalog", "workspacebinding", "isolation"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing the workspaces bound to a Databricks Unity Catalog securable.",
			AllowAdditionalProperties: true,
		},
	}
}

// WorkspaceBindingHandler handles WorkspaceBinding resource operations. The
// state is the securable, one workspace and its binding type, all compared
// literally, so the DSC synthetic test is sufficient — no Testable is
// implemented.
type WorkspaceBindingHandler struct{}

// validateWorkspaceBinding checks the three identifying fields.
func validateWorkspaceBinding(in *WorkspaceBindingState) error {
	if err := requireFields(field{"securable_type", in.SecurableType}, field{"securable_name", in.SecurableName}); err != nil {
		return err
	}
	if in.WorkspaceID == 0 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): workspace_id")
	}
	return nil
}

// workspaceBindingKey renders the identity of a binding for log messages.
func workspaceBindingKey(in *WorkspaceBindingState) string {
	return "securable_type=" + in.SecurableType + " securable_name=" + in.SecurableName +
		" workspace_id=" + strconv.FormatInt(in.WorkspaceID, 10)
}

// workspaceBindingEffectiveType returns the binding type Set applies: the
// desired one, else the one the binding already has, else the API default.
func workspaceBindingEffectiveType(desired, current *WorkspaceBindingState) string {
	if desired.BindingType != "" {
		return desired.BindingType
	}
	if current.ShouldExist() && current.BindingType != "" {
		return current.BindingType
	}
	return workspaceBindingDefaultType
}

// buildWorkspaceBindingAddRequest builds the PATCH that binds the workspace.
// Adding a workspace that is already bound with another binding type updates
// the existing binding; the other bindings of the securable are left alone.
func buildWorkspaceBindingAddRequest(desired *WorkspaceBindingState, bindingType string) workspacebindings.UpdateWorkspaceBindingsRequest {
	return workspacebindings.UpdateWorkspaceBindingsRequest{
		SecurableType:     new(desired.SecurableType),
		SecurableFullName: new(desired.SecurableName),
		Add: []workspacebindings.WorkspaceBindingInfo{{
			WorkspaceId: new(desired.WorkspaceID),
			BindingType: workspacebindings.BindingType(bindingType),
		}},
	}
}

// buildWorkspaceBindingRemoveRequest builds the PATCH that unbinds the
// workspace. The binding type is sent as it currently is.
func buildWorkspaceBindingRemoveRequest(current *WorkspaceBindingState) workspacebindings.UpdateWorkspaceBindingsRequest {
	return workspacebindings.UpdateWorkspaceBindingsRequest{
		SecurableType:     new(current.SecurableType),
		SecurableFullName: new(current.SecurableName),
		Remove: []workspacebindings.WorkspaceBindingInfo{{
			WorkspaceId: new(current.WorkspaceID),
			BindingType: workspacebindings.BindingType(current.BindingType),
		}},
	}
}

// workspaceBindingToState converts one binding of a securable into a state.
func workspaceBindingToState(securableType, securableName string, info *workspacebindings.WorkspaceBindingInfo) WorkspaceBindingState {
	state := WorkspaceBindingState{
		SecurableType: securableType,
		SecurableName: securableName,
		WorkspaceID:   deref(info.WorkspaceId),
		BindingType:   string(info.BindingType),
	}
	state.SetExist(true)
	return state
}

// findWorkspaceBinding returns the binding of the workspace among the bindings
// of a securable, or false when the workspace is not bound.
func findWorkspaceBinding(securableType, securableName string, workspaceID int64, bindings []*workspacebindings.WorkspaceBindingInfo) (WorkspaceBindingState, bool) {
	for _, info := range bindings {
		if deref(info.WorkspaceId) == workspaceID {
			return workspaceBindingToState(securableType, securableName, info), true
		}
	}
	return WorkspaceBindingState{}, false
}

// projectWorkspaceBinding returns the state Set would produce: the workspace
// bound to the securable with the effective binding type.
func projectWorkspaceBinding(desired, current *WorkspaceBindingState) WorkspaceBindingState {
	projected := WorkspaceBindingState{
		SecurableType: desired.SecurableType,
		SecurableName: desired.SecurableName,
		WorkspaceID:   desired.WorkspaceID,
		BindingType:   workspaceBindingEffectiveType(desired, current),
	}
	projected.SetExist(true)
	return projected
}

// listWorkspaceBindings reads every binding of one securable.
func listWorkspaceBindings(ctx context.Context, w *workspacebindings.Client, securableType, securableName string) ([]*workspacebindings.WorkspaceBindingInfo, error) {
	return collectAll(w.GetWorkspaceBindingsIter(ctx, workspacebindings.GetWorkspaceBindingsRequest{
		SecurableType:     new(securableType),
		SecurableFullName: new(securableName),
	}))
}

func (h *WorkspaceBindingHandler) Get(ctx context.Context, in WorkspaceBindingState) (WorkspaceBindingState, error) {
	if err := validateWorkspaceBinding(&in); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, workspacebindings.NewClient)
	if err != nil {
		return in, err
	}

	key := workspaceBindingKey(&in)
	notFound := WorkspaceBindingState{SecurableType: in.SecurableType, SecurableName: in.SecurableName, WorkspaceID: in.WorkspaceID}

	logDebugf(MsgLookup, "WorkspaceBinding", key)
	bindings, err := listWorkspaceBindings(ctx, w, in.SecurableType, in.SecurableName)
	if err != nil {
		if isNotFound(err) {
			// The securable itself does not exist, so nothing is bound to it.
			logInfof(MsgNotFound, "WorkspaceBinding", key)
			return dsc.NotFound(notFound, "WorkspaceBinding", key)
		}
		return in, fmt.Errorf("failed to read workspace bindings: %w", err)
	}

	if state, ok := findWorkspaceBinding(in.SecurableType, in.SecurableName, in.WorkspaceID, bindings); ok {
		return state, nil
	}

	logInfof(MsgNotFound, "WorkspaceBinding", key)
	return dsc.NotFound(notFound, "WorkspaceBinding", key)
}

func (h *WorkspaceBindingHandler) Set(ctx context.Context, desired WorkspaceBindingState) (WorkspaceBindingState, error) {
	if err := validateWorkspaceBinding(&desired); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	bindingType := workspaceBindingEffectiveType(&desired, &current)
	key := workspaceBindingKey(&desired)
	if current.ShouldExist() && current.BindingType == bindingType {
		logDebugf(MsgAlreadyExists, "WorkspaceBinding", key)
		return current, nil
	}

	w, err := workspaceClient(ctx, workspacebindings.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "WorkspaceBinding", key+" binding_type="+bindingType)
	} else {
		logInfof(MsgCreate, "WorkspaceBinding", key+" binding_type="+bindingType)
	}
	if _, err := w.UpdateWorkspaceBindings(ctx, buildWorkspaceBindingAddRequest(&desired, bindingType)); err != nil {
		return desired, fmt.Errorf("failed to update workspace bindings: %w", err)
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without binding the
// workspace. A securable that does not exist yet is not an error: the
// configuration document that binds it usually creates it first.
func (h *WorkspaceBindingHandler) SetWhatIf(ctx context.Context, desired WorkspaceBindingState) (WorkspaceBindingState, error) {
	if err := validateWorkspaceBinding(&desired); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	projected := projectWorkspaceBinding(&desired, &current)
	key := workspaceBindingKey(&desired)
	switch {
	case !current.ShouldExist():
		logInfof(MsgWhatIfCreate, "WorkspaceBinding", key+" binding_type="+projected.BindingType)
	case current.BindingType != projected.BindingType:
		logInfof(MsgWhatIfUpdate, "WorkspaceBinding", key+" binding_type="+projected.BindingType)
	default:
		logDebugf(MsgAlreadyExists, "WorkspaceBinding", key)
	}
	return projected, nil
}

func (h *WorkspaceBindingHandler) Delete(ctx context.Context, in WorkspaceBindingState) error {
	if err := validateWorkspaceBinding(&in); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil // deleting an absent binding succeeds
	}

	w, err := workspaceClient(ctx, workspacebindings.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "WorkspaceBinding", workspaceBindingKey(&in))
	if _, err := w.UpdateWorkspaceBindings(ctx, buildWorkspaceBindingRemoveRequest(&current)); err != nil {
		if isNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to remove workspace binding: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without unbinding the workspace.
func (h *WorkspaceBindingHandler) DeleteWhatIf(ctx context.Context, in WorkspaceBindingState) ([]string, error) {
	if err := validateWorkspaceBinding(&in); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "WorkspaceBinding", workspaceBindingKey(&in)), nil
}

// workspaceBindingListers builds the listers for the securable kinds that
// can carry workspace bindings from one name source per kind: catalogs,
// external locations, storage credentials, and service credentials. The
// unified credentials list can repeat storage credentials; a name is exported
// once, as a storage credential when it is one.
func workspaceBindingListers(catalogNames, locationNames, storageCredentialNames, credentialNames func() ([]string, error)) []ucSecurableLister {
	storage := map[string]bool{}
	return []ucSecurableLister{
		{secType: "catalog", list: catalogNames},
		{secType: "external_location", list: locationNames},
		{secType: "storage_credential", list: func() ([]string, error) {
			names, err := storageCredentialNames()
			for _, name := range names {
				storage[name] = true
			}
			return names, err
		}},
		{secType: "credential", list: func() ([]string, error) {
			names, err := credentialNames()
			if err != nil {
				return nil, err
			}
			unique := make([]string, 0, len(names))
			for _, name := range names {
				if !storage[name] {
					unique = append(unique, name)
				}
			}
			return unique, nil
		}},
	}
}

// workspaceBindingSecurableListers returns the listers Export walks, backed
// by the workspace APIs.
func workspaceBindingSecurableListers(ctx context.Context) []ucSecurableLister {
	return workspaceBindingListers(
		func() ([]string, error) { return listCatalogNames(ctx) },
		func() ([]string, error) { return listExternalLocationNames(ctx) },
		func() ([]string, error) { return listStorageCredentialNames(ctx) },
		func() ([]string, error) { return listCredentialNames(ctx) },
	)
}

// Export enumerates the bindings of every catalog, external location, storage
// credential, and service credential in the metastore.
//
// A kind that cannot be listed, or a securable whose bindings cannot be read,
// is left out with a warning instead of failing the export; the export fails
// only when no kind can be listed at all.
func (h *WorkspaceBindingHandler) Export(ctx context.Context, _ WorkspaceBindingState) ([]WorkspaceBindingState, error) {
	w, err := workspaceClient(ctx, workspacebindings.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "WorkspaceBinding")
	securables, err := collectUCSecurables("WorkspaceBinding", workspaceBindingSecurableListers(ctx))
	if err != nil {
		return nil, err
	}

	var all []WorkspaceBindingState
	for _, s := range securables {
		bindings, err := listWorkspaceBindings(ctx, w, s.secType, s.name)
		if err != nil {
			// A securable deleted since it was listed is skipped silently.
			if !isNotFound(err) {
				logWarnf(MsgExportSkipped, "WorkspaceBinding", "securable_type="+s.secType+" securable_name="+s.name, err.Error())
			}
			continue
		}
		for _, info := range bindings {
			all = append(all, workspaceBindingToState(s.secType, s.name, info))
		}
	}
	return all, nil
}
