package resources

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
	"github.com/databricks/sdk-go/scim/v1"
)

// workspaceAssignmentPermissions are the workspace permission levels the
// account-level workspace assignment API accepts. The API silently treats any
// other value like an empty list, which removes the assignment, so Set
// rejects everything else up front.
var workspaceAssignmentPermissions = []string{
	string(accessmanagement.WorkspacePermission_User),
	string(accessmanagement.WorkspacePermission_Admin),
}

// WorkspaceAssignmentState represents one account-level principal's
// assignment to one Databricks workspace.
type WorkspaceAssignmentState struct {
	dsc.ExistProperty
	UserName             string   `json:"user_name,omitempty" description:"The user name (email) of the account user to assign."`
	GroupName            string   `json:"group_name,omitempty" description:"The display name of the account group to assign."`
	ServicePrincipalName string   `json:"service_principal_name,omitempty" description:"The application ID of the account service principal to assign."`
	Permissions          []string `json:"permissions,omitempty" description:"The workspace permission levels of the principal: USER or ADMIN. Order-insensitive. Required for set. This is the permission level only; entitlements are not set by this resource."`
	WorkspaceID          int64    `json:"workspace_id" description:"The numeric ID of the workspace the principal is assigned to."`
	PrincipalID          int64    `json:"principal_id,omitempty" description:"The account-level numeric ID of the user, group, or service principal. Can be used instead of a name; when given together with a name, both must identify the same principal."`
}

// principalName returns the name form of the principal the caller used
// (property name and value), or two empty strings when only principal_id was
// given.
func (s *WorkspaceAssignmentState) principalName() (string, string) {
	if s.UserName != "" {
		return "user_name", s.UserName
	}
	if s.GroupName != "" {
		return "group_name", s.GroupName
	}
	if s.ServicePrincipalName != "" {
		return "service_principal_name", s.ServicePrincipalName
	}
	return "", ""
}

// workspaceAssignmentKey renders the identifying pair for log messages,
// preferring the name form of the principal over its numeric ID.
func workspaceAssignmentKey(s *WorkspaceAssignmentState) string {
	key := "workspace_id=" + strconv.FormatInt(s.WorkspaceID, 10)
	if kind, name := s.principalName(); kind != "" {
		return key + " " + kind + "=" + name
	}
	return key + " principal_id=" + strconv.FormatInt(s.PrincipalID, 10)
}

// ExportName names an exported assignment after its workspace and principal,
// as "<workspace_id>/<principal>", preferring the principal's name over its
// numeric ID.
func (s WorkspaceAssignmentState) ExportName() string {
	principal := positiveID(s.PrincipalID)
	if _, name := s.principalName(); name != "" {
		principal = name
	}
	return joinNonEmpty("/", positiveID(s.WorkspaceID), principal)
}

// workspaceAssignmentIdentity returns a state holding only the identifying
// fields in the form the caller supplied them, so output echoes the input and
// no spurious differences appear.
func workspaceAssignmentIdentity(s *WorkspaceAssignmentState) WorkspaceAssignmentState {
	return WorkspaceAssignmentState{
		WorkspaceID:          s.WorkspaceID,
		PrincipalID:          s.PrincipalID,
		UserName:             s.UserName,
		GroupName:            s.GroupName,
		ServicePrincipalName: s.ServicePrincipalName,
	}
}

func workspaceAssignmentConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/WorkspaceAssignment",
		Version:     resourceVersion(),
		Description: "Manage the assignment of account-level principals to a Databricks workspace",
		Tags:        []string{"databricks", "workspace", "assignment", "permissions", "iam", "account"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		// Export needs workspace_id from the filter to know which workspace
		// to list, so the resource filters itself. workspace_id is the only
		// required property, so a filter is a valid instance and needs no
		// schema of its own.
		ExportFilter: dsc.ExportFilterNative,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing the assignment of account-level principals to a Databricks workspace.",
			AllowAdditionalProperties: true,
			Overrides:                 workspaceAssignmentSchemaOverrides,
		},
	}
}

// workspaceAssignmentSchemaOverrides documents the permission levels the API
// accepts on the items of the permissions array, as an open enumeration (see
// openEnum): the schema also validates the permissions the API returns, and
// Set rejects any other value itself. The enum struct tag only covers string
// properties, not the items of a string array.
func workspaceAssignmentSchemaOverrides(schema map[string]any) {
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		return
	}
	permissions, ok := props["permissions"].(map[string]any)
	if !ok {
		return
	}
	items, ok := permissions["items"].(map[string]any)
	if !ok {
		return
	}
	delete(items, "enum")
	items["anyOf"] = openEnum(workspaceAssignmentPermissions)
}

// WorkspaceAssignmentHandler handles WorkspaceAssignment resource operations.
type WorkspaceAssignmentHandler struct{}

// positiveID renders a numeric ID for the string-based validation helpers:
// zero and negative values count as not provided.
func positiveID(id int64) string {
	if id <= 0 {
		return ""
	}
	return strconv.FormatInt(id, 10)
}

// validateWorkspaceAssignmentIdentity checks that the instance names a
// workspace and exactly one principal: principal_id, one name, or
// principal_id together with one name.
func validateWorkspaceAssignmentIdentity(in *WorkspaceAssignmentState) error {
	if err := requireFields(field{"workspace_id", positiveID(in.WorkspaceID)}); err != nil {
		return err
	}
	if in.PrincipalID < 0 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "principal_id must be a positive integer")
	}
	if err := requireAtLeastOne("principal_id, user_name, group_name, or service_principal_name",
		positiveID(in.PrincipalID), in.UserName, in.GroupName, in.ServicePrincipalName); err != nil {
		return err
	}
	names := 0
	for _, name := range []string{in.UserName, in.GroupName, in.ServicePrincipalName} {
		if name != "" {
			names++
		}
	}
	if names > 1 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
			"only one of user_name, group_name, or service_principal_name can be provided")
	}
	return nil
}

// validateWorkspaceAssignmentPermissions checks the permissions Set would
// send. An empty list or an unknown value would make the API remove the
// assignment instead of updating it.
func validateWorkspaceAssignmentPermissions(permissions []string) error {
	if len(permissions) == 0 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): permissions")
	}
	for _, p := range permissions {
		if !slices.Contains(workspaceAssignmentPermissions, p) {
			return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
				"invalid permissions value %q: must be one of %s", p, strings.Join(workspaceAssignmentPermissions, ", "))
		}
	}
	return nil
}

// normalizeWorkspacePermissions returns the permission list as a sorted set
// without duplicates, the canonical form used in every returned state so
// comparisons are order-insensitive. An empty list becomes nil.
func normalizeWorkspacePermissions[T ~string](permissions []T) []string {
	if len(permissions) == 0 {
		return nil
	}
	out := make([]string, 0, len(permissions))
	for _, p := range permissions {
		out = append(out, string(p))
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// toWorkspacePermissions converts a permission list into the SDK enum type
// in canonical order.
func toWorkspacePermissions(permissions []string) []accessmanagement.WorkspacePermission {
	normalized := normalizeWorkspacePermissions(permissions)
	out := make([]accessmanagement.WorkspacePermission, 0, len(normalized))
	for _, p := range normalized {
		out = append(out, accessmanagement.WorkspacePermission(p))
	}
	return out
}

// workspaceAssignmentPrincipalNames unpacks the principal oneof of an
// assignment into the three principal kinds; at most one is non-empty.
func workspaceAssignmentPrincipalNames(principal *accessmanagement.PrincipalOutput) (userName, groupName, servicePrincipalName string) {
	if principal == nil {
		return "", "", ""
	}
	switch p := principal.PrincipalName.(type) {
	case *accessmanagement.PrincipalOutput_PrincipalName_UserName:
		userName = p.UserName
	case *accessmanagement.PrincipalOutput_PrincipalName_GroupName:
		groupName = p.GroupName
	case *accessmanagement.PrincipalOutput_PrincipalName_ServicePrincipalName:
		servicePrincipalName = p.ServicePrincipalName
	}
	return userName, groupName, servicePrincipalName
}

// findWorkspaceAssignment returns the assignment of the principal with the
// given account-level ID, or nil when the principal holds no permission on
// the workspace. Entries without permissions are not assignments.
func findWorkspaceAssignment(assignments []accessmanagement.WorkspacePermissionAssignmentOutput, principalID int64) *accessmanagement.WorkspacePermissionAssignmentOutput {
	for i := range assignments {
		entry := &assignments[i]
		if entry.Principal == nil || entry.Principal.PrincipalId == nil {
			continue
		}
		if *entry.Principal.PrincipalId == principalID && len(entry.Permissions) > 0 {
			return entry
		}
	}
	return nil
}

// checkResolvedPrincipal verifies that a principal_id the caller supplied
// next to a name identifies the same principal the name resolved to.
func checkResolvedPrincipal(in *WorkspaceAssignmentState, resolvedID int64) error {
	if in.PrincipalID == 0 || in.PrincipalID == resolvedID {
		return nil
	}
	kind, name := in.principalName()
	return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
		"principal_id=%d does not match %s=%s, which resolves to principal_id=%d",
		in.PrincipalID, kind, name, resolvedID)
}

// lookupAccountPrincipalID resolves the name form of the principal to its
// account-level SCIM ID. An empty string means the account has no such
// principal.
func lookupAccountPrincipalID(ctx context.Context, s *scim.Client, kind, name string) (string, error) {
	switch kind {
	case "user_name":
		user, err := firstOf(s.ListAccountUsersIter(ctx, scim.ListAccountUsersRequest{
			Filter: scimFilterEq("userName", name),
		}))
		if err != nil || user == nil {
			return "", err
		}
		return deref(user.Id), nil
	case "group_name":
		group, err := firstOf(s.ListAccountGroupsIter(ctx, scim.ListAccountGroupsRequest{
			Filter: scimFilterEq("displayName", name),
		}))
		if err != nil || group == nil {
			return "", err
		}
		return deref(group.Id), nil
	default:
		sp, err := firstOf(s.ListAccountServicePrincipalsIter(ctx, scim.ListAccountServicePrincipalsRequest{
			Filter: scimFilterEq("applicationId", name),
		}))
		if err != nil || sp == nil {
			return "", err
		}
		return deref(sp.Id), nil
	}
}

// resolveWorkspaceAssignmentPrincipal returns the account-level numeric ID of
// the principal an instance names. With only principal_id the ID is returned
// as given; a name is resolved read-only through the account SCIM API. found
// is false when the name does not resolve to an account principal.
func resolveWorkspaceAssignmentPrincipal(ctx context.Context, in *WorkspaceAssignmentState) (id int64, found bool, err error) {
	kind, name := in.principalName()
	if kind == "" {
		return in.PrincipalID, true, nil
	}

	s, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return 0, false, err
	}

	logDebugf(MsgLookup, "WorkspaceAssignment", kind+"="+name)
	scimID, err := lookupAccountPrincipalID(ctx, s, kind, name)
	if err != nil {
		return 0, false, fmt.Errorf("failed to look up account principal %s=%s: %w", kind, name, err)
	}
	if scimID == "" {
		return 0, false, nil
	}
	id, err = strconv.ParseInt(scimID, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("account principal %s=%s has a non-numeric id %q: %w", kind, name, scimID, err)
	}
	if err := checkResolvedPrincipal(in, id); err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// principalNotFoundError is the invalid-input error Set returns when a name
// does not resolve: an assignment cannot be created for a principal the
// account does not have. SetWhatIf predicts instead, so a document that
// creates the principal and assigns it can be previewed as a whole.
func principalNotFoundError(in *WorkspaceAssignmentState) error {
	kind, name := in.principalName()
	return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
		"account principal not found by %s=%s: create it in the account before assigning it to a workspace", kind, name)
}

// listWorkspaceAssignments lists the permission assignments of a workspace.
// The account ID is not part of the request: the SDK client resolves it from
// DATABRICKS_ACCOUNT_ID or the profile, like every account-level resource.
func listWorkspaceAssignments(ctx context.Context, a *accessmanagement.Client, workspaceID int64) ([]accessmanagement.WorkspacePermissionAssignmentOutput, error) {
	resp, err := a.ListWorkspacePermissionAssignments(ctx, accessmanagement.ListWorkspacePermissionAssignmentsRequest{
		WorkspaceId: new(workspaceID),
	})
	if err != nil {
		return nil, err
	}
	return resp.PermissionAssignments, nil
}

// lookup is the read path shared by Get and SetWhatIf. Next to the state it
// reports the resolved principal ID and whether the principal resolved at
// all: Get folds an unresolved name into "not found", SetWhatIf must tell
// the two apart.
func (h *WorkspaceAssignmentHandler) lookup(ctx context.Context, in WorkspaceAssignmentState) (state WorkspaceAssignmentState, principalID int64, resolved bool, err error) {
	if err := validateWorkspaceAssignmentIdentity(&in); err != nil {
		return in, 0, false, err
	}

	key := workspaceAssignmentKey(&in)
	notFound := func() WorkspaceAssignmentState {
		logInfof(MsgNotFound, "WorkspaceAssignment", key)
		// The state embeds ExistProperty, so NotFound never returns an error.
		missing, _ := dsc.NotFound(workspaceAssignmentIdentity(&in), "WorkspaceAssignment", key)
		return missing
	}

	principalID, resolved, err = resolveWorkspaceAssignmentPrincipal(ctx, &in)
	if err != nil {
		return in, 0, false, err
	}
	if !resolved {
		// A principal the account does not have cannot be assigned.
		return notFound(), 0, false, nil
	}

	a, err := accountClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return in, principalID, true, err
	}

	logDebugf(MsgLookup, "WorkspaceAssignment", key)
	assignments, err := listWorkspaceAssignments(ctx, a, in.WorkspaceID)
	if err != nil {
		if isNotFound(err) {
			return notFound(), principalID, true, nil
		}
		return in, principalID, true, fmt.Errorf("failed to list workspace permission assignments: %w", err)
	}

	entry := findWorkspaceAssignment(assignments, principalID)
	if entry == nil {
		return notFound(), principalID, true, nil
	}

	state = workspaceAssignmentIdentity(&in)
	state.PrincipalID = principalID
	state.Permissions = normalizeWorkspacePermissions(entry.Permissions)
	state.SetExist(true)
	return state, principalID, true, nil
}

// principalLookupTimeout and principalLookupInterval bound how long Set waits
// for a named principal to show up in the account. The account SCIM API does
// not list a principal the moment it is created, so a configuration document
// that creates a group and assigns it in the next resource would otherwise
// fail on its first run and succeed on its second.
var (
	principalLookupTimeout  = 30 * time.Second
	principalLookupInterval = 2 * time.Second
)

// awaitWorkspaceAssignmentPrincipal resolves the principal like
// resolveWorkspaceAssignmentPrincipal, and keeps trying for a name that does
// not resolve until principalLookupTimeout has passed.
func awaitWorkspaceAssignmentPrincipal(ctx context.Context, in *WorkspaceAssignmentState) (id int64, found bool, err error) {
	return awaitPrincipal(ctx, func(ctx context.Context) (int64, bool, error) {
		return resolveWorkspaceAssignmentPrincipal(ctx, in)
	})
}

// awaitPrincipal calls resolve until it finds the principal, fails, or
// principalLookupTimeout has passed.
func awaitPrincipal(ctx context.Context, resolve func(context.Context) (int64, bool, error)) (id int64, found bool, err error) {
	deadline := time.Now().Add(principalLookupTimeout)
	for {
		id, found, err = resolve(ctx)
		if err != nil || found || !time.Now().Before(deadline) {
			return id, found, err
		}
		select {
		case <-ctx.Done():
			return id, found, nil
		case <-time.After(principalLookupInterval):
		}
	}
}

func (h *WorkspaceAssignmentHandler) Get(ctx context.Context, in WorkspaceAssignmentState) (WorkspaceAssignmentState, error) {
	state, _, _, err := h.lookup(ctx, in)
	return state, err
}

func (h *WorkspaceAssignmentHandler) Set(ctx context.Context, desired WorkspaceAssignmentState) (WorkspaceAssignmentState, error) {
	if err := validateWorkspaceAssignmentIdentity(&desired); err != nil {
		return desired, err
	}
	if err := validateWorkspaceAssignmentPermissions(desired.Permissions); err != nil {
		return desired, err
	}

	principalID, found, err := awaitWorkspaceAssignmentPrincipal(ctx, &desired)
	if err != nil {
		return desired, err
	}
	if !found {
		return desired, principalNotFoundError(&desired)
	}

	a, err := accountClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return desired, err
	}

	logInfof(MsgPut, "WorkspaceAssignment",
		workspaceAssignmentKey(&desired)+" permissions="+strings.Join(normalizeWorkspacePermissions(desired.Permissions), ","))

	// PUT creates the assignment or replaces the principal's permissions on
	// the workspace; other principals' assignments are not touched.
	resp, err := a.UpdateWorkspacePermissionAssignment(ctx, accessmanagement.UpdateWorkspacePermissionAssignmentRequest{
		WorkspaceId: new(desired.WorkspaceID),
		PrincipalId: new(principalID),
		Permissions: toWorkspacePermissions(desired.Permissions),
	})
	if err != nil {
		return desired, fmt.Errorf("failed to update workspace permission assignment: %w", err)
	}
	if resp != nil && deref(resp.Error) != "" {
		return desired, fmt.Errorf("failed to update workspace permission assignment: %s", deref(resp.Error))
	}

	state, err := readBackUntil(ctx,
		func(ctx context.Context) (WorkspaceAssignmentState, error) { return h.Get(ctx, desired) },
		func(state WorkspaceAssignmentState) bool { return state.ShouldExist() })
	if err != nil {
		return state, err
	}
	return assignmentStateAfterWrite(state, &desired, principalID), nil
}

// assignmentStateAfterWrite returns the after-state of an assignment the API
// accepted. For some minutes after a principal is created the account can
// answer a lookup by name with "not found", so a read that still misses the
// assignment is replaced by the state that was written: reporting it as
// absent would contradict the PUT that just succeeded.
func assignmentStateAfterWrite(read WorkspaceAssignmentState, desired *WorkspaceAssignmentState, principalID int64) WorkspaceAssignmentState {
	if read.ShouldExist() {
		return read
	}
	logInfof(MsgReadLagging, "WorkspaceAssignment", workspaceAssignmentKey(desired))
	return projectWorkspaceAssignmentSet(desired, principalID)
}

// projectWorkspaceAssignmentSet returns the state Set would produce: the
// identity in the caller's form, the resolved principal ID, and exactly the
// desired permissions in canonical order. Creating and updating project the
// same way because the PUT replaces the whole permission list and the state
// has no other server-computed field.
func projectWorkspaceAssignmentSet(desired *WorkspaceAssignmentState, principalID int64) WorkspaceAssignmentState {
	projected := workspaceAssignmentIdentity(desired)
	projected.PrincipalID = principalID
	projected.Permissions = normalizeWorkspacePermissions(desired.Permissions)
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without changing the
// assignment. The principal lookup and the assignment listing are read-only.
func (h *WorkspaceAssignmentHandler) SetWhatIf(ctx context.Context, desired WorkspaceAssignmentState) (WorkspaceAssignmentState, error) {
	if err := validateWorkspaceAssignmentIdentity(&desired); err != nil {
		return desired, err
	}
	if err := validateWorkspaceAssignmentPermissions(desired.Permissions); err != nil {
		return desired, err
	}

	current, principalID, resolved, err := h.lookup(ctx, desired)
	if err != nil {
		return desired, err
	}
	key := workspaceAssignmentKey(&desired)
	if !resolved {
		// The principal is named but not in the account yet, as in a what-if run
		// of a document that also creates it. Set would fail here; the preview
		// predicts the assignment with the server-assigned principal ID empty.
		logInfof(MsgWhatIfCreate, "WorkspaceAssignment", key)
		return projectWorkspaceAssignmentSet(&desired, 0), nil
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfPut, "WorkspaceAssignment", key)
	} else {
		logInfof(MsgWhatIfCreate, "WorkspaceAssignment", key)
	}
	return projectWorkspaceAssignmentSet(&desired, principalID), nil
}

// normalizedWorkspaceAssignmentState returns a copy of the state with its
// permissions in the canonical form Get returns.
func normalizedWorkspaceAssignmentState(in *WorkspaceAssignmentState) WorkspaceAssignmentState {
	out := *in
	out.Permissions = normalizeWorkspacePermissions(in.Permissions)
	return out
}

// Test compares the desired permissions against the actual ones as a set:
// both sides are brought into canonical form first, so the same permissions
// in a different order are in the desired state.
func (h *WorkspaceAssignmentHandler) Test(ctx context.Context, desired WorkspaceAssignmentState) (dsc.TestResult[WorkspaceAssignmentState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[WorkspaceAssignmentState]{}, err
	}

	result := dsc.TestResult[WorkspaceAssignmentState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(normalizedWorkspaceAssignmentState(&desired), actual)
	return result, nil
}

// Delete removes the principal's assignment from the workspace. The
// permissions in the input are ignored: the assignment is removed as a whole.
func (h *WorkspaceAssignmentHandler) Delete(ctx context.Context, in WorkspaceAssignmentState) error {
	if err := validateWorkspaceAssignmentIdentity(&in); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil // deleting an absent assignment succeeds
	}

	a, err := accountClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "WorkspaceAssignment", workspaceAssignmentKey(&in))
	_, err = a.DeleteWorkspacePermissionAssignment(ctx, accessmanagement.DeleteWorkspacePermissionAssignmentRequest{
		WorkspaceId: new(in.WorkspaceID),
		PrincipalId: new(current.PrincipalID),
	})
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("failed to delete workspace permission assignment: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without changing the
// assignment. The principal lookup and the assignment listing are read-only.
// A named principal the account does not have holds no assignment, so there
// is nothing to delete.
func (h *WorkspaceAssignmentHandler) DeleteWhatIf(ctx context.Context, in WorkspaceAssignmentState) ([]string, error) {
	if err := validateWorkspaceAssignmentIdentity(&in); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "WorkspaceAssignment", workspaceAssignmentKey(&in)), nil
}

// workspaceAssignmentsToStates converts the assignments of one workspace
// into states. Entries that carry an error, no principal ID, or no
// permissions are not assignments and are left out.
func workspaceAssignmentsToStates(workspaceID int64, assignments []accessmanagement.WorkspacePermissionAssignmentOutput) []WorkspaceAssignmentState {
	var all []WorkspaceAssignmentState
	for i := range assignments {
		entry := &assignments[i]
		if entry.Principal == nil || entry.Principal.PrincipalId == nil || len(entry.Permissions) == 0 || deref(entry.Error) != "" {
			continue
		}
		userName, groupName, servicePrincipalName := workspaceAssignmentPrincipalNames(entry.Principal)
		state := WorkspaceAssignmentState{
			WorkspaceID:          workspaceID,
			PrincipalID:          *entry.Principal.PrincipalId,
			UserName:             userName,
			GroupName:            groupName,
			ServicePrincipalName: servicePrincipalName,
			Permissions:          normalizeWorkspacePermissions(entry.Permissions),
		}
		state.SetExist(true)
		all = append(all, state)
	}
	return all
}

// Export is bounded to one workspace: with workspace_id in the filter it
// lists that workspace's assignments, without it it returns nothing. Walking
// every workspace of the account would need the account's workspace list,
// which is a different API with its own permissions, and would be unbounded.
//
// The API only takes the workspace. Any other property in the filter
// (a principal name or ID, permissions) narrows the result here, with the
// matching rules the engine uses when it filters an export itself; see
// matchesExportFilter.
func (h *WorkspaceAssignmentHandler) Export(ctx context.Context, filter WorkspaceAssignmentState) ([]WorkspaceAssignmentState, error) {
	if filter.WorkspaceID <= 0 {
		logInfof(MsgSkipping, "WorkspaceAssignment", "export",
			"workspace_id is not set in the export filter; pass it as input to list the assignments of that workspace")
		return nil, nil
	}

	a, err := accountClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "WorkspaceAssignment")
	assignments, err := listWorkspaceAssignments(ctx, a, filter.WorkspaceID)
	if err != nil {
		return nil, fmt.Errorf("failed to list workspace permission assignments: %w", err)
	}
	return filterWorkspaceAssignments(&filter, workspaceAssignmentsToStates(filter.WorkspaceID, assignments)), nil
}

// filterWorkspaceAssignments keeps the assignments that match every property
// the export filter sets.
func filterWorkspaceAssignments(filter *WorkspaceAssignmentState, states []WorkspaceAssignmentState) []WorkspaceAssignmentState {
	var kept []WorkspaceAssignmentState
	for i := range states {
		if matchesExportFilter(filter, &states[i]) {
			kept = append(kept, states[i])
		}
	}
	return kept
}
