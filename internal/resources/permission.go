package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
)

// PermissionState represents one principal's direct permission on one
// workspace object, managed through the generic permissions API
// (/api/2.0/permissions/{object_type}/{object_id}). It covers every object
// type the API accepts; ClusterPolicyPermission and SqlWarehousePermission
// remain for their object types because they also resolve the object by name.
//
// object_type has no enum on purpose: the API keeps gaining object types, and
// a closed list in the schema would reject valid ones.
type PermissionState struct {
	dsc.ExistProperty
	ObjectType           string `json:"object_type" description:"The type of the object in the permissions API, for example alerts, alertsv2, apps, authorization, clusters, cluster-policies, dashboards, database-projects, dbsql-dashboards, directories, experiments, files, genie, instance-pools, jobs, knowledge-assistants, notebooks, pipelines, queries, registered-models, repos, serving-endpoints, supervisor-agents, vector-search-endpoints, or warehouses."`
	ObjectID             string `json:"object_id" description:"The identifier of the object, for example a job ID, a cluster ID, or tokens for the authorization object type."`
	UserName             string `json:"user_name,omitempty" description:"The name of the user to which the permission applies."`
	GroupName            string `json:"group_name,omitempty" description:"The name of the group to which the permission applies."`
	ServicePrincipalName string `json:"service_principal_name,omitempty" description:"The application ID of the service principal to which the permission applies."`
	PermissionLevel      string `json:"permission_level,omitempty" description:"The permission level, for example CAN_USE, CAN_VIEW, CAN_RUN, CAN_MANAGE_RUN, CAN_RESTART, CAN_ATTACH_TO, CAN_EDIT, CAN_QUERY, or CAN_MANAGE. The accepted levels depend on the object type. Required for set."`
}

// principal returns the principal the permission entry applies to.
func (s *PermissionState) principal() permissionPrincipal {
	return permissionPrincipal{UserName: s.UserName, GroupName: s.GroupName, ServicePrincipalName: s.ServicePrincipalName}
}

// objectKey renders the object of the state for messages.
func (s *PermissionState) objectKey() string {
	return "object_type=" + s.ObjectType + " object_id=" + s.ObjectID
}

// entryKey identifies the permission entry of the state in messages: the
// principal and the object.
func (s *PermissionState) entryKey() string {
	principalType, principalName := s.principal().key()
	return principalType + "=" + principalName + " " + s.objectKey()
}

// ExportName names an exported permission entry after the object and the
// principal, for example "cluster-policies ABC123 users".
func (s PermissionState) ExportName() string {
	return joinNonEmpty(" ", s.ObjectType, s.ObjectID, s.principal().name())
}

func permissionConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/Permission",
		Version:     resourceVersion(),
		Description: "Manage a principal's permission on any Databricks workspace object.",
		Tags:        []string{"databricks", "permissions", "acl", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export applies the filter itself: it needs object_type and
		// object_id to know which object to read, and narrows the result to
		// the principal and level the filter names. Those two properties are
		// the required ones of the instance schema, so the engine validates
		// the filter against the instance schema and no ExportSchema is needed.
		ExportFilter: dsc.ExportFilterNative,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing permissions on Databricks workspace objects.",
			AllowAdditionalProperties: true,
		},
	}
}

// PermissionHandler handles Permission resource operations. The state is the
// object, one principal and its level, all compared literally, so the DSC
// synthetic test is sufficient — no Testable is implemented.
type PermissionHandler struct{}

// validatePermissionObject checks that the object is named.
func validatePermissionObject(in *PermissionState) error {
	return requireFields(field{"object_type", in.ObjectType}, field{"object_id", in.ObjectID})
}

// validatePermissionIdentity checks what Get and Delete need: the object and
// one principal.
func validatePermissionIdentity(in *PermissionState) error {
	if err := validatePermissionObject(in); err != nil {
		return err
	}
	return in.principal().validate()
}

// validatePermissionSet checks what Set needs on top of the identity: the
// level to grant.
func validatePermissionSet(desired *PermissionState) error {
	if err := validatePermissionIdentity(desired); err != nil {
		return err
	}
	return requireFields(field{"permission_level", desired.PermissionLevel})
}

// buildPermissionUpdateRequest builds the PATCH that grants the level to the
// one principal of the desired state. A PATCH adds or updates that entry and
// leaves the entries of other principals alone.
func buildPermissionUpdateRequest(desired *PermissionState) accessmanagement.UpdateObjectPermissionsRequest {
	return accessmanagement.UpdateObjectPermissionsRequest{
		RequestObjectType: new(desired.ObjectType),
		RequestObjectId:   new(desired.ObjectID),
		AccessControlList: []accessmanagement.AccessControlRequest{
			desired.principal().accessControlRequest(desired.PermissionLevel),
		},
	}
}

// buildPermissionReplaceRequest builds the PUT that replaces the direct
// permissions of an object with the given list. An empty list removes every
// direct permission.
func buildPermissionReplaceRequest(objectType, objectID string, acl []accessmanagement.AccessControlRequest) accessmanagement.SetObjectPermissionsRequest {
	return accessmanagement.SetObjectPermissionsRequest{
		RequestObjectType: new(objectType),
		RequestObjectId:   new(objectID),
		AccessControlList: acl,
	}
}

// permissionEntryState turns one access control entry of an object into a
// state, or returns false when the entry carries no direct permission.
// Entries that are inherited only (workspace admins inherit on most objects)
// are not instances of this resource: they cannot be set or removed here.
func permissionEntryState(objectType, objectID string, entry *accessmanagement.AccessControlResponse) (PermissionState, bool) {
	level := directPermissionLevel(entry)
	if level == "" {
		return PermissionState{}, false
	}
	principal := entryPrincipal(entry)
	state := PermissionState{
		ObjectType:           objectType,
		ObjectID:             objectID,
		UserName:             principal.UserName,
		GroupName:            principal.GroupName,
		ServicePrincipalName: principal.ServicePrincipalName,
		PermissionLevel:      level,
	}
	state.SetExist(true)
	return state, true
}

// permissionEntryStates returns one state per principal that holds a direct
// permission on the object.
func permissionEntryStates(objectType, objectID string, entries []accessmanagement.AccessControlResponse) []PermissionState {
	states := []PermissionState{}
	for i := range entries {
		if state, ok := permissionEntryState(objectType, objectID, &entries[i]); ok {
			states = append(states, state)
		}
	}
	return states
}

// findPermissionEntry returns the direct permission the principal holds on
// the object, or false when it holds none or only an inherited one.
func findPermissionEntry(objectType, objectID string, entries []accessmanagement.AccessControlResponse, principal permissionPrincipal) (PermissionState, bool) {
	for i := range entries {
		if !principal.matches(&entries[i]) {
			continue
		}
		if state, ok := permissionEntryState(objectType, objectID, &entries[i]); ok {
			return state, true
		}
	}
	return PermissionState{}, false
}

// projectPermission returns the state Set would produce: the permission
// entry of the desired principal at the desired level.
func projectPermission(desired *PermissionState) PermissionState {
	projected := PermissionState{
		ObjectType:           desired.ObjectType,
		ObjectID:             desired.ObjectID,
		UserName:             desired.UserName,
		GroupName:            desired.GroupName,
		ServicePrincipalName: desired.ServicePrincipalName,
		PermissionLevel:      desired.PermissionLevel,
	}
	projected.SetExist(true)
	return projected
}

// permissionNotFoundState is the identifying input Get returns for a missing
// permission entry.
func permissionNotFoundState(in *PermissionState) PermissionState {
	return PermissionState{
		ObjectType:           in.ObjectType,
		ObjectID:             in.ObjectID,
		UserName:             in.UserName,
		GroupName:            in.GroupName,
		ServicePrincipalName: in.ServicePrincipalName,
	}
}

func (h *PermissionHandler) Get(ctx context.Context, in PermissionState) (PermissionState, error) {
	if err := validatePermissionIdentity(&in); err != nil {
		return in, err
	}

	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "Permission", in.entryKey())

	perms, found, err := readObjectPermissions(ctx, acl, in.ObjectType, in.ObjectID)
	if err != nil {
		// The permissions could not be read — for example because the caller
		// may not see the access control list. That is not the same as the
		// principal holding no permission, so it is reported as an error.
		return in, err
	}
	if !found {
		// The object itself does not exist, so nobody holds a permission on it.
		logInfof(MsgNotFound, "Permission", in.objectKey())
		return dsc.NotFound(permissionNotFoundState(&in), "Permission", in.objectKey())
	}

	if state, ok := findPermissionEntry(in.ObjectType, in.ObjectID, perms.AccessControlList, in.principal()); ok {
		return state, nil
	}

	principalType, principalName := in.principal().key()
	logInfof(MsgNotFound, "Permission", in.entryKey())
	return dsc.NotFound(permissionNotFoundState(&in), "Permission", principalType+"="+principalName, in.objectKey())
}

func (h *PermissionHandler) Set(ctx context.Context, desired PermissionState) (PermissionState, error) {
	if err := validatePermissionSet(&desired); err != nil {
		return desired, err
	}

	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return desired, err
	}

	principalType, principalName := desired.principal().key()
	logInfof(MsgPut, "Permission", principalType+"="+principalName+" "+desired.objectKey()+" permission_level="+desired.PermissionLevel)

	// PATCH (UpdateObjectPermissions) adds or updates the specific entry
	// without disturbing other entries on the object.
	if _, err := acl.UpdateObjectPermissions(ctx, buildPermissionUpdateRequest(&desired)); err != nil {
		return desired, fmt.Errorf("failed to update permissions: %w", err)
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without writing the
// permission entry. Reading the object's permissions confirms the object
// exists, because Set fails without it.
func (h *PermissionHandler) SetWhatIf(ctx context.Context, desired PermissionState) (PermissionState, error) {
	if err := validatePermissionSet(&desired); err != nil {
		return desired, err
	}

	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return desired, err
	}

	logDebugf(MsgLookup, "Permission", desired.objectKey())
	if _, err := getObjectPermissions(ctx, acl, desired.ObjectType, desired.ObjectID); err != nil {
		return desired, fmt.Errorf("failed to read permissions by %s: %w", desired.objectKey(), err)
	}

	principalType, principalName := desired.principal().key()
	logInfof(MsgWhatIfPut, "Permission", principalType+"="+principalName+" "+desired.objectKey()+" permission_level="+desired.PermissionLevel)

	return projectPermission(&desired), nil
}

func (h *PermissionHandler) Delete(ctx context.Context, in PermissionState) error {
	if err := validatePermissionIdentity(&in); err != nil {
		return err
	}

	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return err
	}

	// GET current permissions so the list can be rebuilt without the target entry.
	perms, found, err := readObjectPermissions(ctx, acl, in.ObjectType, in.ObjectID)
	if err != nil {
		return err
	}
	if !found {
		// The object is gone, and its permissions with it.
		logInfof(MsgNotFound, "Permission", in.objectKey())
		return nil
	}

	// All direct permissions except the one being removed; inherited-only
	// entries are skipped.
	filtered, removed := accessControlListWithout(perms.AccessControlList, in.principal())
	if !removed {
		// The principal holds no direct permission — deleting a missing
		// instance succeeds, and the list is not rewritten for nothing.
		logInfof(MsgNotFound, "Permission", in.entryKey())
		return nil
	}

	logDebugf(MsgDelete, "Permission", in.entryKey())

	// PUT (SetObjectPermissions) replaces all direct permissions with the filtered list.
	_, err = acl.SetObjectPermissions(ctx, buildPermissionReplaceRequest(in.ObjectType, in.ObjectID, filtered))
	return err
}

// DeleteWhatIf predicts what Delete would do without rewriting the
// permissions of the object. Get finds the entry exactly when Delete would
// remove it: the principal holds a direct permission on the object.
func (h *PermissionHandler) DeleteWhatIf(ctx context.Context, in PermissionState) ([]string, error) {
	if err := validatePermissionIdentity(&in); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Permission", in.entryKey()), nil
}

// filterPermissionStates keeps the entries that match the principal and the
// level the export filter names. A property the filter leaves empty matches
// every entry, so a filter that only names the object keeps them all.
func filterPermissionStates(states []PermissionState, filter *PermissionState) []PermissionState {
	kept := []PermissionState{}
	for i := range states {
		s := &states[i]
		if filter.UserName != "" && s.UserName != filter.UserName {
			continue
		}
		if filter.GroupName != "" && s.GroupName != filter.GroupName {
			continue
		}
		if filter.ServicePrincipalName != "" && s.ServicePrincipalName != filter.ServicePrincipalName {
			continue
		}
		if filter.PermissionLevel != "" && s.PermissionLevel != filter.PermissionLevel {
			continue
		}
		kept = append(kept, *s)
	}
	return kept
}

// Export returns the direct permissions of the one object the filter names,
// narrowed to the principal and the level when the filter names those too.
// The permissions API has no way to enumerate every object of every type, so
// an export without object_type and object_id returns nothing. Naming an
// object whose permissions cannot be read, including one that does not
// exist, is an error: the caller asked for that object explicitly.
func (h *PermissionHandler) Export(ctx context.Context, filter PermissionState) ([]PermissionState, error) {
	if filter.ObjectType == "" || filter.ObjectID == "" {
		logInfof(MsgSkipping, "Permission", "export", "pass object_type and object_id as input to export the permissions of one object")
		return []PermissionState{}, nil
	}

	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Permission")
	perms, err := getObjectPermissions(ctx, acl, filter.ObjectType, filter.ObjectID)
	if err != nil {
		return nil, fmt.Errorf("failed to read permissions by %s: %w", filter.objectKey(), err)
	}
	states := permissionEntryStates(filter.ObjectType, filter.ObjectID, perms.AccessControlList)
	return filterPermissionStates(states, &filter), nil
}
