package resources

import (
	"cmp"
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/scim/v1"
)

// GroupState represents the full state of a Databricks group.
type GroupState struct {
	dsc.ExistProperty
	DisplayName  string             `json:"display_name" dsc:"optional" description:"String that represents a human-readable group name. Required when creating a group; either id or display_name identifies an existing one."`
	ExternalID   string             `json:"external_id,omitempty" description:"External ID used to identify the group in an external system."`
	ID           string             `json:"id,omitempty" description:"Databricks group ID."`
	Entitlements []UserComplexValue `json:"entitlements,omitempty" description:"Entitlements assigned to the group."`
	Members      []UserComplexValue `json:"members,omitempty" description:"Members belonging to the group."`
	Roles        []UserComplexValue `json:"roles,omitempty" description:"Corresponds to AWS instance profile/ARN role."`
}

// ExportName names an exported group after its display name.
func (g GroupState) ExportName() string {
	return cmp.Or(g.DisplayName, g.ID)
}

func groupConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/Group",
		Version:      resourceVersion(),
		Description:  "Manage Databricks groups",
		Tags:         []string{"databricks", "group", "iam", "workspace"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks groups.",
			AllowAdditionalProperties: true,
		},
	}
}

// GroupHandler handles Group resource operations.
type GroupHandler struct{}

func groupToState(g *scim.Group) GroupState {
	state := GroupState{
		DisplayName:  deref(g.DisplayName),
		ExternalID:   deref(g.ExternalId),
		ID:           deref(g.Id),
		Entitlements: fromScimComplexValues(g.Entitlements),
		Members:      fromScimComplexValues(g.Members),
		Roles:        fromScimComplexValues(g.Roles),
	}
	state.SetExist(true)
	return state
}

// findGroupByDisplayName returns the first group with the given display name,
// or nil when none exists. A failed listing is returned as an error: it says
// nothing about whether the group exists.
func findGroupByDisplayName(ctx context.Context, w *scim.Client, displayName string) (*scim.Group, error) {
	for g, err := range w.ListGroupsIter(ctx, scim.ListGroupsRequest{}) {
		if err != nil {
			return nil, err
		}
		if deref(g.DisplayName) == displayName {
			return g, nil
		}
	}
	return nil, nil
}

func (h *GroupHandler) Get(ctx context.Context, in GroupState) (GroupState, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "Group", "id="+in.ID)
		g, err := w.GetGroup(ctx, scim.GetGroupRequest{Id: new(in.ID)})
		if err != nil {
			if isNotFound(err) {
				logInfof(MsgNotFound, "Group", "id="+in.ID)
				return dsc.NotFound(GroupState{ID: in.ID, DisplayName: in.DisplayName}, "Group", "id="+in.ID)
			}
			return in, fmt.Errorf("failed to get group: %w", err)
		}
		return groupToState(g), nil
	}

	logDebugf(MsgLookup, "Group", "display_name="+in.DisplayName)
	g, err := findGroupByDisplayName(ctx, w, in.DisplayName)
	if err != nil {
		return in, fmt.Errorf("failed to list groups: %w", err)
	}
	if g != nil {
		// The list response omits members; fetch the full representation.
		full, err := w.GetGroup(ctx, scim.GetGroupRequest{Id: g.Id})
		if err == nil {
			return groupToState(full), nil
		}
		if !isNotFound(err) {
			return in, fmt.Errorf("failed to get group: %w", err)
		}
		// Deleted between the listing and the read: report it as missing.
	}
	logInfof(MsgNotFound, "Group", "display_name="+in.DisplayName)
	return dsc.NotFound(GroupState{DisplayName: in.DisplayName}, "Group", "display_name="+in.DisplayName)
}

func (h *GroupHandler) Set(ctx context.Context, desired GroupState) (GroupState, error) {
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
		logInfof(MsgUpdate, "Group", "id="+current.ID)
		// Group exists — build an UpdateGroupRequest from desired state, overlaying
		// onto the current full state so the SCIM PUT is complete.
		full, err := w.GetGroup(ctx, scim.GetGroupRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to get group for update: %w", err)
		}
		update := scim.UpdateGroupRequest{
			Id: full.Id,
			// display_name is always sent; the PUT needs the full representation.
			DisplayName:  new(deref(full.DisplayName)),
			ExternalId:   full.ExternalId,
			Entitlements: full.Entitlements,
			Groups:       full.Groups,
			Members:      full.Members,
			Roles:        full.Roles,
			Schemas:      full.Schemas,
		}
		if desired.DisplayName != "" {
			update.DisplayName = new(desired.DisplayName)
		}
		if desired.ExternalID != "" {
			update.ExternalId = new(desired.ExternalID)
		}
		if len(desired.Entitlements) > 0 {
			update.Entitlements = toScimComplexValues(desired.Entitlements)
		}
		if len(desired.Members) > 0 {
			update.Members = toScimComplexValues(desired.Members)
		}
		if len(desired.Roles) > 0 {
			update.Roles = toScimComplexValues(desired.Roles)
		}
		if err := w.UpdateGroup(ctx, update); err != nil {
			return desired, fmt.Errorf("failed to update group: %w", err)
		}
		// Build the after state directly from the applied update values to avoid
		// eventual-consistency issues where an immediate re-GET may return stale data.
		afterFull := *full
		afterFull.DisplayName = update.DisplayName
		afterFull.ExternalId = update.ExternalId
		afterFull.Entitlements = update.Entitlements
		afterFull.Members = update.Members
		afterFull.Roles = update.Roles
		return groupToState(&afterFull), nil
	}

	logInfof(MsgCreate, "Group", "display_name="+desired.DisplayName)
	// Group does not exist — create it.
	if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
		return desired, err
	}
	created, err := w.CreateGroup(ctx, scim.CreateGroupRequest{
		DisplayName:  optional(desired.DisplayName),
		ExternalId:   optional(desired.ExternalID),
		Entitlements: toScimComplexValues(desired.Entitlements),
		Members:      toScimComplexValues(desired.Members),
		Roles:        toScimComplexValues(desired.Roles),
	})
	if err != nil {
		return desired, fmt.Errorf("failed to create group: %w", err)
	}
	// Use the server response directly for the after state — it contains the assigned ID.
	return groupToState(created), nil
}

// projectGroupUpdate mirrors Set's SCIM overlay: non-empty desired strings
// and non-empty slices win; the id carries over from the current state.
func projectGroupUpdate(desired, current *GroupState) GroupState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	if desired.ExternalID != "" {
		projected.ExternalID = desired.ExternalID
	}
	if len(desired.Entitlements) > 0 {
		projected.Entitlements = desired.Entitlements
	}
	if len(desired.Members) > 0 {
		projected.Members = desired.Members
	}
	if len(desired.Roles) > 0 {
		projected.Roles = desired.Roles
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the group.
func (h *GroupHandler) SetWhatIf(ctx context.Context, desired GroupState) (GroupState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "Group", "id="+current.ID)
		return projectGroupUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "Group", "display_name="+desired.DisplayName)
	// The server-assigned id is unknown before creation.
	projected := desired
	projected.ID = ""
	projected.SetExist(true)
	return projected, nil
}

func (h *GroupHandler) Test(ctx context.Context, desired GroupState) (dsc.TestResult[GroupState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[GroupState]{}, err
	}

	result := dsc.TestResult[GroupState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *GroupHandler) Delete(ctx context.Context, in GroupState) error {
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
		g, err := findGroupByDisplayName(ctx, w, in.DisplayName)
		if err != nil {
			return fmt.Errorf("failed to list groups: %w", err)
		}
		if g == nil {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "Group", key)
			return nil
		}
		id = deref(g.Id)
	}

	logDebugf(MsgDelete, "Group", key)
	if err := w.DeleteGroup(ctx, scim.DeleteGroupRequest{Id: new(id)}); err != nil {
		if isNotFound(err) {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "Group", key)
			return nil
		}
		return fmt.Errorf("failed to delete group: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without touching the group.
func (h *GroupHandler) DeleteWhatIf(ctx context.Context, in GroupState) ([]string, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Group", identityKey("display_name", current.DisplayName, current.ID)), nil
}

func (h *GroupHandler) Export(ctx context.Context, _ GroupState) ([]GroupState, error) {
	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Group")
	groups, err := collectAll(w.ListGroupsIter(ctx, scim.ListGroupsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list groups: %w", err)
	}

	var allGroups []GroupState
	for _, g := range groups {
		allGroups = append(allGroups, groupToState(g))
	}

	return allGroups, nil
}
