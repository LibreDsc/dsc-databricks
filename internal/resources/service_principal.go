package resources

import (
	"cmp"
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/scim/v1"
)

// ServicePrincipalState represents the full state of a Databricks service principal.
type ServicePrincipalState struct {
	dsc.ExistProperty
	DisplayName   string             `json:"display_name" description:"Display name of the service principal."`
	ApplicationID string             `json:"application_id,omitempty" description:"UUID of the Azure app registration or identity relating to the service principal."`
	ExternalID    string             `json:"external_id,omitempty" description:"External ID reserved for future use."`
	ID            string             `json:"id,omitempty" description:"Databricks service principal ID."`
	Entitlements  []UserComplexValue `json:"entitlements,omitempty" description:"Entitlements assigned to the service principal."`
	Roles         []UserComplexValue `json:"roles,omitempty" description:"Corresponds to AWS instance profile/ARN role."`
	Active        bool               `json:"active" dsc:"optional" description:"If this service principal is active."`
}

// ExportName names an exported service principal after its display name.
// Display names are not unique; the application ID and the ID are the
// fallbacks for a service principal without one.
func (s ServicePrincipalState) ExportName() string {
	return cmp.Or(s.DisplayName, s.ApplicationID, s.ID)
}

func servicePrincipalConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/ServicePrincipal",
		Version:      resourceVersion(),
		Description:  "Manage Databricks service principals",
		Tags:         []string{"databricks", "serviceprincipal", "iam", "workspace"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks service principals.",
			AllowAdditionalProperties: true,
		},
	}
}

// ServicePrincipalHandler handles ServicePrincipal resource operations.
type ServicePrincipalHandler struct{}

func spToState(sp *scim.ServicePrincipal) ServicePrincipalState {
	state := ServicePrincipalState{
		DisplayName:   deref(sp.DisplayName),
		ApplicationID: deref(sp.ApplicationId),
		ExternalID:    deref(sp.ExternalId),
		Entitlements:  fromScimComplexValues(sp.Entitlements),
		Roles:         fromScimComplexValues(sp.Roles),
		ID:            deref(sp.Id),
		Active:        deref(sp.Active),
	}
	state.SetExist(true)
	return state
}

func (h *ServicePrincipalHandler) Get(ctx context.Context, in ServicePrincipalState) (ServicePrincipalState, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "ServicePrincipal", "id="+in.ID)
		sp, err := w.GetServicePrincipal(ctx, scim.GetServicePrincipalRequest{Id: new(in.ID)})
		if err != nil {
			if isNotFound(err) {
				logInfof(MsgNotFound, "ServicePrincipal", "id="+in.ID)
				return dsc.NotFound(ServicePrincipalState{ID: in.ID, DisplayName: in.DisplayName}, "ServicePrincipal", "id="+in.ID)
			}
			return in, fmt.Errorf("failed to get service principal: %w", err)
		}
		return spToState(sp), nil
	}

	logDebugf(MsgLookup, "ServicePrincipal", "display_name="+in.DisplayName)
	sp, err := firstOf(w.ListServicePrincipalsIter(ctx, scim.ListServicePrincipalsRequest{
		Filter: scimFilterEq("displayName", in.DisplayName),
	}))
	if err != nil {
		// A failed lookup says nothing about whether the service principal exists.
		return in, fmt.Errorf("failed to list service principals: %w", err)
	}
	if sp == nil {
		logInfof(MsgNotFound, "ServicePrincipal", "display_name="+in.DisplayName)
		return dsc.NotFound(ServicePrincipalState{DisplayName: in.DisplayName}, "ServicePrincipal", "display_name="+in.DisplayName)
	}
	return spToState(sp), nil
}

func (h *ServicePrincipalHandler) Set(ctx context.Context, desired ServicePrincipalState) (ServicePrincipalState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "ServicePrincipal", "id="+current.ID)
		// Service principal already exists — GET the full object, overlay desired
		// fields, then PUT back via Update (SCIM PUT requires the complete representation).
		full, err := w.GetServicePrincipal(ctx, scim.GetServicePrincipalRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to get service principal for update: %w", err)
		}
		if desired.DisplayName != "" {
			full.DisplayName = new(desired.DisplayName)
		}
		full.Active = new(desired.Active)
		if desired.ApplicationID != "" {
			full.ApplicationId = new(desired.ApplicationID)
		}
		if desired.ExternalID != "" {
			full.ExternalId = new(desired.ExternalID)
		}
		if len(desired.Entitlements) > 0 {
			full.Entitlements = toScimComplexValues(desired.Entitlements)
		}
		if len(desired.Roles) > 0 {
			full.Roles = toScimComplexValues(desired.Roles)
		}
		if err := w.UpdateServicePrincipal(ctx, scim.UpdateServicePrincipalRequest{
			Id:            full.Id,
			DisplayName:   full.DisplayName,
			Active:        full.Active,
			ApplicationId: full.ApplicationId,
			ExternalId:    full.ExternalId,
			Entitlements:  full.Entitlements,
			Groups:        full.Groups,
			Roles:         full.Roles,
			Schemas:       full.Schemas,
		}); err != nil {
			return desired, fmt.Errorf("failed to update service principal: %w", err)
		}
		desired.ID = current.ID
	} else {
		logInfof(MsgCreate, "ServicePrincipal", "display_name="+desired.DisplayName)
		// Service principal does not exist — create it.
		if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
			return desired, err
		}
		created, err := w.CreateServicePrincipal(ctx, scim.CreateServicePrincipalRequest{
			DisplayName:   optional(desired.DisplayName),
			Active:        optional(desired.Active),
			ApplicationId: optional(desired.ApplicationID),
			ExternalId:    optional(desired.ExternalID),
			Entitlements:  toScimComplexValues(desired.Entitlements),
			Roles:         toScimComplexValues(desired.Roles),
		})
		if err != nil {
			return desired, fmt.Errorf("failed to create service principal: %w", err)
		}
		desired.ID = deref(created.Id)
	}

	return h.Get(ctx, desired)
}

// projectServicePrincipalUpdate mirrors Set's SCIM overlay: non-empty desired
// strings and non-empty slices win, active is always taken from desired (Set
// always sends it), and the id carries over from the current state.
func projectServicePrincipalUpdate(desired, current *ServicePrincipalState) ServicePrincipalState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	projected.Active = desired.Active
	if desired.ApplicationID != "" {
		projected.ApplicationID = desired.ApplicationID
	}
	if desired.ExternalID != "" {
		projected.ExternalID = desired.ExternalID
	}
	if len(desired.Entitlements) > 0 {
		projected.Entitlements = desired.Entitlements
	}
	if len(desired.Roles) > 0 {
		projected.Roles = desired.Roles
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the
// service principal.
func (h *ServicePrincipalHandler) SetWhatIf(ctx context.Context, desired ServicePrincipalState) (ServicePrincipalState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "ServicePrincipal", "id="+current.ID)
		return projectServicePrincipalUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "ServicePrincipal", "display_name="+desired.DisplayName)
	// The server-assigned id is unknown before creation.
	projected := desired
	projected.ID = ""
	projected.SetExist(true)
	return projected, nil
}

func (h *ServicePrincipalHandler) Test(ctx context.Context, desired ServicePrincipalState) (dsc.TestResult[ServicePrincipalState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[ServicePrincipalState]{}, err
	}

	result := dsc.TestResult[ServicePrincipalState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *ServicePrincipalHandler) Delete(ctx context.Context, in ServicePrincipalState) error {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return err
	}

	id, key := in.ID, "id="+in.ID
	if id == "" {
		key = "display_name=" + in.DisplayName
		sp, err := firstOf(w.ListServicePrincipalsIter(ctx, scim.ListServicePrincipalsRequest{
			Filter: scimFilterEq("displayName", in.DisplayName),
		}))
		if err != nil {
			return fmt.Errorf("failed to list service principals: %w", err)
		}
		if sp == nil {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "ServicePrincipal", key)
			return nil
		}
		id = deref(sp.Id)
	}

	logDebugf(MsgDelete, "ServicePrincipal", key)
	if err := w.DeleteServicePrincipal(ctx, scim.DeleteServicePrincipalRequest{Id: new(id)}); err != nil {
		if isNotFound(err) {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "ServicePrincipal", key)
			return nil
		}
		return fmt.Errorf("failed to delete service principal: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without touching the service
// principal.
func (h *ServicePrincipalHandler) DeleteWhatIf(ctx context.Context, in ServicePrincipalState) ([]string, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "ServicePrincipal", identityKey("display_name", current.DisplayName, current.ID)), nil
}

func (h *ServicePrincipalHandler) Export(ctx context.Context, _ ServicePrincipalState) ([]ServicePrincipalState, error) {
	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "ServicePrincipal")
	sps, err := collectAll(w.ListServicePrincipalsIter(ctx, scim.ListServicePrincipalsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list service principals: %w", err)
	}

	var allSPs []ServicePrincipalState
	for _, sp := range sps {
		allSPs = append(allSPs, spToState(sp))
	}

	return allSPs, nil
}
