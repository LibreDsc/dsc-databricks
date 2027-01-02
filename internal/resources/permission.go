package resources

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
	"github.com/databricks/sdk-go/clusterpolicies/v2"
	"github.com/databricks/sdk-go/warehouses/v1"
)

// PermissionState represents one principal's direct permission on one
// workspace object, managed through the generic permissions API
// (/api/2.0/permissions/{object_type}/{object_id}). It covers every object
// type the API accepts and is the recommended resource for all of them:
// ClusterPolicyPermission and SqlWarehousePermission are deprecated in favor
// of it. Like those two it resolves a cluster policy or a SQL warehouse by
// name; every other object type needs its object_id.
//
// object_type has no enum on purpose: the API keeps gaining object types, and
// a closed list in the schema would reject valid ones.
type PermissionState struct {
	dsc.ExistProperty
	ObjectType           string `json:"object_type" description:"The type of the object in the permissions API, for example alerts, alertsv2, apps, authorization, clusters, cluster-policies, dashboards, database-projects, dbsql-dashboards, directories, experiments, files, genie, instance-pools, jobs, knowledge-assistants, notebooks, pipelines, queries, registered-models, repos, serving-endpoints, supervisor-agents, vector-search-endpoints, or warehouses."`
	ObjectID             string `json:"object_id,omitempty" description:"The identifier of the object, for example a job ID, a cluster ID, or tokens for the authorization object type. Required unless object_name is set."`
	ObjectName           string `json:"object_name,omitempty" description:"The name of the object. Can be used instead of object_id for the object types cluster-policies and warehouses. object_id wins when both are set."`
	UserName             string `json:"user_name,omitempty" description:"The name of the user to which the permission applies."`
	GroupName            string `json:"group_name,omitempty" description:"The name of the group to which the permission applies."`
	ServicePrincipalName string `json:"service_principal_name,omitempty" description:"The application ID of the service principal to which the permission applies."`
	PermissionLevel      string `json:"permission_level,omitempty" description:"The permission level, for example CAN_USE, CAN_VIEW, CAN_RUN, CAN_MANAGE_RUN, CAN_RESTART, CAN_ATTACH_TO, CAN_EDIT, CAN_QUERY, or CAN_MANAGE. The accepted levels depend on the object type. Required for set."`
}

// principal returns the principal the permission entry applies to.
func (s *PermissionState) principal() permissionPrincipal {
	return permissionPrincipal{UserName: s.UserName, GroupName: s.GroupName, ServicePrincipalName: s.ServicePrincipalName}
}

// objectKey renders the object of the state for messages, by id when it is
// known and by name otherwise.
func (s *PermissionState) objectKey() string {
	if s.ObjectID == "" && s.ObjectName != "" {
		return "object_type=" + s.ObjectType + " object_name=" + s.ObjectName
	}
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
		Type:        permissionResourceType,
		Version:     resourceVersion(),
		Description: "Manage a principal's permission on any Databricks workspace object.",
		Tags:        []string{"databricks", "permissions", "acl", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export applies the filter itself: it needs object_type and
		// object_id to know which object to read, and narrows the result to
		// the principal and level the filter names. Such a filter satisfies
		// the instance schema, which only requires object_type, so no
		// ExportSchema is needed.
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

// permissionNameLookups holds, per object type that object_name supports, the
// lookup of an object by name. A lookup returns an empty id when no object has
// the name, and an error when the listing failed or the name is ambiguous.
//
// Most object types are left out on purpose: their names are not unique (jobs,
// for example) or they have none.
var permissionNameLookups = map[string]func(ctx context.Context, name string) (id string, err error){
	clusterPolicyPermissionObjectType: func(ctx context.Context, name string) (string, error) {
		w, err := workspaceClient(ctx, clusterpolicies.NewClient)
		if err != nil {
			return "", err
		}
		p, err := findClusterPolicyByName(ctx, w, name)
		if err != nil || p == nil {
			return "", err
		}
		return deref(p.PolicyId), nil
	},
	warehousePermissionObjectType: func(ctx context.Context, name string) (string, error) {
		w, err := workspaceClient(ctx, warehouses.NewClient)
		if err != nil {
			return "", err
		}
		info, err := findWarehouseByName(ctx, w, name)
		if err != nil || info == nil {
			return "", err
		}
		return deref(info.Id), nil
	},
}

// resolvePermissionObject returns the state with the object_id filled in. An
// object_id is taken as given; an object_name is looked up. The object_id
// stays empty when no object has that name.
func resolvePermissionObject(ctx context.Context, in PermissionState) (PermissionState, error) {
	if in.ObjectID != "" {
		return in, nil
	}
	logDebugf(MsgLookup, "Permission", in.objectKey())
	id, err := permissionNameLookups[in.ObjectType](ctx, in.ObjectName)
	if err != nil {
		// A failed listing or an ambiguous name is an error, not absence.
		return in, fmt.Errorf("failed to look up the object by %s: %w", in.objectKey(), err)
	}
	in.ObjectID = id
	return in, nil
}

// validatePermissionObject checks that the object is identified, and that
// object_name is only used for an object type it supports.
func validatePermissionObject(in *PermissionState) error {
	if err := requireFields(field{"object_type", in.ObjectType}); err != nil {
		return err
	}
	if err := requireAtLeastOne("object_id or object_name", in.ObjectID, in.ObjectName); err != nil {
		return err
	}
	if _, ok := permissionNameLookups[in.ObjectType]; in.ObjectName != "" && !ok {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
			"object_name is not supported for object_type %s, only for %s; use object_id instead",
			in.ObjectType, strings.Join(slices.Sorted(maps.Keys(permissionNameLookups)), " and "))
	}
	return nil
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
// entry of the desired principal at the desired level. object_id is empty when
// the named object does not exist yet, because the server computes it.
func projectPermission(desired *PermissionState) PermissionState {
	projected := PermissionState{
		ObjectType:           desired.ObjectType,
		ObjectID:             desired.ObjectID,
		ObjectName:           desired.ObjectName,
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
		ObjectName:           in.ObjectName,
		UserName:             in.UserName,
		GroupName:            in.GroupName,
		ServicePrincipalName: in.ServicePrincipalName,
	}
}

func (h *PermissionHandler) Get(ctx context.Context, in PermissionState) (PermissionState, error) {
	if err := validatePermissionIdentity(&in); err != nil {
		return in, err
	}

	in, err := resolvePermissionObject(ctx, in)
	if err != nil {
		return in, err
	}
	if in.ObjectID == "" {
		// No object has the name, so nobody holds a permission on it.
		logInfof(MsgNotFound, "Permission", in.objectKey())
		return dsc.NotFound(permissionNotFoundState(&in), "Permission", in.objectKey())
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
		// The permissions API does not return the name of the object.
		state.ObjectName = in.ObjectName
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

	desired, err := resolvePermissionObject(ctx, desired)
	if err != nil {
		return desired, err
	}
	if desired.ObjectID == "" {
		return desired, dsc.NewExitCodeErrorf(exitAPINotFound, "object not found by %s", desired.objectKey())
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
// permission entry. Reading the object's permissions confirms that an object
// that is identified by id exists, because Set fails without it.
//
// An object that is named but does not exist yet is not an error here: the
// configuration document that grants the permission usually creates the object
// first, and a what-if run of that document creates nothing. The prediction
// then has an empty object_id, like every other would-create.
func (h *PermissionHandler) SetWhatIf(ctx context.Context, desired PermissionState) (PermissionState, error) {
	if err := validatePermissionSet(&desired); err != nil {
		return desired, err
	}

	desired, err := resolvePermissionObject(ctx, desired)
	if err != nil {
		return desired, err
	}

	if desired.ObjectID != "" {
		acl, err := workspaceClient(ctx, accessmanagement.NewClient)
		if err != nil {
			return desired, err
		}
		logDebugf(MsgLookup, "Permission", desired.objectKey())
		if _, err := getObjectPermissions(ctx, acl, desired.ObjectType, desired.ObjectID); err != nil {
			return desired, fmt.Errorf("failed to read permissions by %s: %w", desired.objectKey(), err)
		}
	}

	principalType, principalName := desired.principal().key()
	logInfof(MsgWhatIfPut, "Permission", principalType+"="+principalName+" "+desired.objectKey()+" permission_level="+desired.PermissionLevel)

	return projectPermission(&desired), nil
}

func (h *PermissionHandler) Delete(ctx context.Context, in PermissionState) error {
	if err := validatePermissionIdentity(&in); err != nil {
		return err
	}

	in, err := resolvePermissionObject(ctx, in)
	if err != nil {
		return err
	}
	if in.ObjectID == "" {
		// No object has the name — nothing to delete.
		logInfof(MsgNotFound, "Permission", in.objectKey())
		return nil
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
	return whatIfDelete(current.ShouldExist(), "Permission", current.entryKey()), nil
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
// an export without object_type and object_id returns nothing, with a warning
// when the filter names something else, such as an object_name. Naming an
// object whose permissions cannot be read, including one that does not
// exist, is an error: the caller asked for that object explicitly.
func (h *PermissionHandler) Export(ctx context.Context, filter PermissionState) ([]PermissionState, error) {
	if filter.ObjectType == "" || filter.ObjectID == "" {
		const reason = "pass object_type and object_id as input to export the permissions of one object"
		if filter == (PermissionState{}) {
			logInfof(MsgSkipping, "Permission", "export", reason)
		} else {
			logWarnf(MsgSkipping, "Permission", "export", reason)
		}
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
