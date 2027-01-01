package resources

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/scim/v1"
)

// AccountGroupState represents the full state of a Databricks account-level
// group. Account groups carry no entitlements; those are assigned per
// workspace.
type AccountGroupState struct {
	dsc.ExistProperty
	DisplayName string             `json:"display_name" dsc:"optional" description:"String that represents a human-readable group name, unique within the account. Required when creating a group; either id or display_name identifies an existing one."`
	ExternalID  string             `json:"external_id,omitempty" description:"External ID used to identify the group in an external identity provider."`
	ID          string             `json:"id,omitempty" description:"Databricks account group ID."`
	Members     []UserComplexValue `json:"members,omitempty" description:"Members belonging to the group. The value of each entry is the account-level ID of a user, service principal, or group."`
	Roles       []UserComplexValue `json:"roles,omitempty" description:"Account roles assigned to the group."`
}

// ExportName names an exported account group after its display name.
func (g AccountGroupState) ExportName() string {
	return cmp.Or(g.DisplayName, g.ID)
}

func accountGroupConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/AccountGroup",
		Version:      resourceVersion(),
		Description:  "Manage Databricks account-level groups",
		Tags:         []string{"databricks", "group", "iam", "account"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks account-level groups.",
			AllowAdditionalProperties: true,
		},
	}
}

// AccountGroupHandler handles AccountGroup resource operations.
type AccountGroupHandler struct{}

func accountGroupToState(g *scim.AccountGroup) AccountGroupState {
	state := AccountGroupState{
		DisplayName: deref(g.DisplayName),
		ExternalID:  deref(g.ExternalId),
		ID:          deref(g.Id),
		Members:     fromScimAccountComplexValues(g.Members),
		Roles:       fromScimAccountComplexValues(g.Roles),
	}
	state.SetExist(true)
	return state
}

// accountGroupListRequest builds the list request that narrows the lookup to
// one display name. A SCIM filter string has no escape the API is known to
// honor for a double quote or a backslash, so names containing either are
// looked up without a filter and matched client-side instead.
func accountGroupListRequest(displayName string) scim.ListAccountGroupsRequest {
	if strings.ContainsAny(displayName, `"\`) {
		return scim.ListAccountGroupsRequest{}
	}
	return scim.ListAccountGroupsRequest{Filter: scimFilterEq("displayName", displayName)}
}

// findAccountGroupByDisplayName returns the first account group whose display
// name matches exactly, or nil when none exists. The filter only narrows the
// listing; the exact comparison decides.
func findAccountGroupByDisplayName(ctx context.Context, a *scim.Client, displayName string) (*scim.AccountGroup, error) {
	for g, err := range a.ListAccountGroupsIter(ctx, accountGroupListRequest(displayName)) {
		if err != nil {
			return nil, err
		}
		if deref(g.DisplayName) == displayName {
			return g, nil
		}
	}
	return nil, nil
}

// buildAccountGroupCreateRequest maps the desired state onto the create
// request. Empty strings and empty slices are omitted.
func buildAccountGroupCreateRequest(desired *AccountGroupState) scim.CreateAccountGroupRequest {
	return scim.CreateAccountGroupRequest{
		DisplayName: optional(desired.DisplayName),
		ExternalId:  optional(desired.ExternalID),
		Members:     toScimAccountComplexValues(desired.Members),
		Roles:       toScimAccountComplexValues(desired.Roles),
	}
}

// buildAccountGroupUpdateRequest overlays the desired state onto the full
// current group so the SCIM PUT, which replaces the whole entity, is
// complete. Non-empty desired strings and non-empty slices win; everything
// else is carried over. The server-managed meta attribute is not sent back.
func buildAccountGroupUpdateRequest(desired *AccountGroupState, full *scim.AccountGroup) scim.UpdateAccountGroupRequest {
	update := scim.UpdateAccountGroupRequest{
		Id: full.Id,
		// display_name is always sent; the PUT needs the full representation.
		DisplayName: new(deref(full.DisplayName)),
		ExternalId:  full.ExternalId,
		Members:     full.Members,
		Roles:       full.Roles,
	}
	if desired.DisplayName != "" {
		update.DisplayName = new(desired.DisplayName)
	}
	if desired.ExternalID != "" {
		update.ExternalId = new(desired.ExternalID)
	}
	if len(desired.Members) > 0 {
		update.Members = toScimAccountComplexValues(desired.Members)
	}
	if len(desired.Roles) > 0 {
		update.Roles = toScimAccountComplexValues(desired.Roles)
	}
	return update
}

func (h *AccountGroupHandler) Get(ctx context.Context, in AccountGroupState) (AccountGroupState, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return in, err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "AccountGroup", "id="+in.ID)
		g, err := a.GetAccountGroup(ctx, scim.GetAccountGroupRequest{Id: new(in.ID)})
		if err != nil {
			if !isNotFound(err) {
				return in, fmt.Errorf("failed to get account group: %w", err)
			}
			logInfof(MsgNotFound, "AccountGroup", "id="+in.ID)
			return dsc.NotFound(AccountGroupState{ID: in.ID, DisplayName: in.DisplayName}, "AccountGroup", "id="+in.ID)
		}
		return accountGroupToState(g), nil
	}

	logDebugf(MsgLookup, "AccountGroup", "display_name="+in.DisplayName)
	g, err := findAccountGroupByDisplayName(ctx, a, in.DisplayName)
	if err != nil {
		return in, fmt.Errorf("failed to list account groups: %w", err)
	}
	if g != nil {
		// The list response may omit members; fetch the full representation.
		full, err := a.GetAccountGroup(ctx, scim.GetAccountGroupRequest{Id: g.Id})
		if err == nil {
			return accountGroupToState(full), nil
		}
		if !isNotFound(err) {
			return in, fmt.Errorf("failed to get account group: %w", err)
		}
		// Deleted between the listing and the read: report it as missing.
	}
	logInfof(MsgNotFound, "AccountGroup", "display_name="+in.DisplayName)
	return dsc.NotFound(AccountGroupState{DisplayName: in.DisplayName}, "AccountGroup", "display_name="+in.DisplayName)
}

func (h *AccountGroupHandler) Set(ctx context.Context, desired AccountGroupState) (AccountGroupState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "AccountGroup", "id="+current.ID)
		// Group exists: read the full entity and overlay the desired state,
		// because the SCIM PUT replaces everything it is given.
		full, err := a.GetAccountGroup(ctx, scim.GetAccountGroupRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to get account group for update: %w", err)
		}
		if err := a.UpdateAccountGroup(ctx, buildAccountGroupUpdateRequest(&desired, full)); err != nil {
			return desired, fmt.Errorf("failed to update account group: %w", err)
		}
		desired.ID = current.ID
	} else {
		// Group does not exist: create it.
		if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
			return desired, err
		}
		logInfof(MsgCreate, "AccountGroup", "display_name="+desired.DisplayName)
		created, err := a.CreateAccountGroup(ctx, buildAccountGroupCreateRequest(&desired))
		if err != nil {
			return desired, fmt.Errorf("failed to create account group: %w", err)
		}
		// Read back by the server-assigned id. An id from the input named a
		// group that does not exist, so it never survives a create.
		desired.ID = deref(created.Id)
	}

	return h.Get(ctx, desired)
}

// projectAccountGroupCreate predicts the state a create would produce:
// everything comes from desired, except the server-assigned id, which is
// unknown before creation.
func projectAccountGroupCreate(desired *AccountGroupState) AccountGroupState {
	projected := *desired
	projected.ID = ""
	projected.SetExist(true)
	return projected
}

// projectAccountGroupUpdate mirrors buildAccountGroupUpdateRequest: non-empty
// desired strings and non-empty slices win; the id carries over from the
// current state.
func projectAccountGroupUpdate(desired, current *AccountGroupState) AccountGroupState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	if desired.ExternalID != "" {
		projected.ExternalID = desired.ExternalID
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
func (h *AccountGroupHandler) SetWhatIf(ctx context.Context, desired AccountGroupState) (AccountGroupState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "AccountGroup", "id="+current.ID)
		return projectAccountGroupUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "AccountGroup", "display_name="+desired.DisplayName)
	return projectAccountGroupCreate(&desired), nil
}

// complexValueSet reduces SCIM complex values to their distinct value
// sub-attributes in sorted order. SCIM answers with server-populated display
// and $ref fields and in no guaranteed order, so membership is compared on
// the referenced IDs alone.
func complexValueSet(vals []UserComplexValue) []UserComplexValue {
	if len(vals) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(vals))
	out := make([]UserComplexValue, 0, len(vals))
	for _, v := range vals {
		if seen[v.Value] {
			continue
		}
		seen[v.Value] = true
		out = append(out, UserComplexValue{Value: v.Value})
	}
	slices.SortFunc(out, func(x, y UserComplexValue) int { return cmp.Compare(x.Value, y.Value) })
	return out
}

// accountGroupDiff returns the properties of desired that differ from actual.
// Scalars compare literally; members and roles compare as sets of values.
// Properties the desired state leaves empty are not compared, matching Set,
// which leaves them as they are.
func accountGroupDiff(desired, actual AccountGroupState) []string {
	desired.Members = complexValueSet(desired.Members)
	desired.Roles = complexValueSet(desired.Roles)
	actual.Members = complexValueSet(actual.Members)
	actual.Roles = complexValueSet(actual.Roles)
	return dsc.CompareStates(desired, actual)
}

func (h *AccountGroupHandler) Test(ctx context.Context, desired AccountGroupState) (dsc.TestResult[AccountGroupState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[AccountGroupState]{}, err
	}

	result := dsc.TestResult[AccountGroupState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = accountGroupDiff(desired, actual)
	return result, nil
}

func (h *AccountGroupHandler) Delete(ctx context.Context, in AccountGroupState) error {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return err
	}

	id, key := in.ID, "id="+in.ID
	if id == "" {
		key = "display_name=" + in.DisplayName
		g, err := findAccountGroupByDisplayName(ctx, a, in.DisplayName)
		if err != nil {
			return fmt.Errorf("failed to list account groups: %w", err)
		}
		if g == nil {
			// Already absent: deleting a missing instance succeeds.
			logInfof(MsgNotFound, "AccountGroup", key)
			return nil
		}
		id = deref(g.Id)
	}

	logDebugf(MsgDelete, "AccountGroup", key)
	if err := a.DeleteAccountGroup(ctx, scim.DeleteAccountGroupRequest{Id: new(id)}); err != nil {
		if isNotFound(err) {
			// Already absent: deleting a missing instance succeeds.
			logInfof(MsgNotFound, "AccountGroup", key)
			return nil
		}
		return fmt.Errorf("failed to delete account group: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without touching the group.
func (h *AccountGroupHandler) DeleteWhatIf(ctx context.Context, in AccountGroupState) ([]string, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "AccountGroup", identityKey("display_name", current.DisplayName, current.ID)), nil
}

func (h *AccountGroupHandler) Export(ctx context.Context, _ AccountGroupState) ([]AccountGroupState, error) {
	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "AccountGroup")
	groups, err := collectAll(a.ListAccountGroupsIter(ctx, scim.ListAccountGroupsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list account groups: %w", err)
	}

	var allGroups []AccountGroupState
	for _, g := range groups {
		allGroups = append(allGroups, accountGroupToState(g))
	}

	return allGroups, nil
}
