package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
	"github.com/databricks/sdk-go/warehouses/v1"
)

// warehousePermissionObjectType is the object type SQL warehouses use in the
// generic permissions API (/api/2.0/permissions/{type}/{id}).
const warehousePermissionObjectType = "warehouses"

// SqlWarehousePermissionState represents the state of a single permission entry
// on a Databricks SQL warehouse.
type SqlWarehousePermissionState struct {
	dsc.ExistProperty
	WarehouseID          string `json:"warehouse_id,omitempty" description:"The unique identifier of the SQL warehouse."`
	WarehouseName        string `json:"warehouse_name,omitempty" description:"The logical name of the SQL warehouse. Can be used instead of warehouse_id for lookup."`
	UserName             string `json:"user_name,omitempty" description:"The name of the user to which the permission applies."`
	GroupName            string `json:"group_name,omitempty" description:"The name of the group to which the permission applies."`
	ServicePrincipalName string `json:"service_principal_name,omitempty" description:"The application ID of the service principal to which the permission applies."`
	PermissionLevel      string `json:"permission_level,omitempty" description:"The permission level: CAN_MANAGE, CAN_MONITOR, CAN_USE, CAN_VIEW, or IS_OWNER." enum:"CAN_MANAGE,CAN_MONITOR,CAN_USE,CAN_VIEW,IS_OWNER" dsc:"openEnum"`
}

// principal returns the principal the permission entry applies to.
func (s *SqlWarehousePermissionState) principal() permissionPrincipal {
	return permissionPrincipal{UserName: s.UserName, GroupName: s.GroupName, ServicePrincipalName: s.ServicePrincipalName}
}

func (s *SqlWarehousePermissionState) principalKey() (string, string) {
	return s.principal().key()
}

// ExportName names an exported permission entry after the warehouse (its
// name, or its warehouse_id when the name is not known) and the principal.
func (s SqlWarehousePermissionState) ExportName() string {
	warehouse := s.WarehouseName
	if warehouse == "" {
		warehouse = s.WarehouseID
	}
	return joinNonEmpty(" ", warehouse, s.principal().name())
}

// warehousePermissionKey identifies a permission entry in messages: the
// principal and the warehouse, by id when it is known and by name otherwise.
func warehousePermissionKey(s *SqlWarehousePermissionState) string {
	principalType, principalName := s.principalKey()
	if s.WarehouseID != "" {
		return principalType + "=" + principalName + " warehouse_id=" + s.WarehouseID
	}
	return principalType + "=" + principalName + " warehouse_name=" + s.WarehouseName
}

func sqlWarehousePermissionConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/SqlWarehousePermission",
		Version:     resourceVersion(),
		Description: "Manage Databricks SQL warehouse permissions.",
		Tags:        []string{"databricks", "sqlwarehouse", "permissions", "sql"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Permission covers SQL warehouses too and is the recommended one.
		DeprecationMessage: permissionDeprecationMessage(warehousePermissionObjectType, "warehouse_id", "warehouse_name"),
		// Export walks every warehouse and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks SQL warehouse permissions.",
			AllowAdditionalProperties: true,
		},
	}
}

// SqlWarehousePermissionHandler handles SqlWarehousePermission resource operations.
type SqlWarehousePermissionHandler struct{}

// The principal handling itself is shared with the other permission resources
// and lives in object_permission.go; the functions below bind it to the
// warehouse state.

// warehouseAccessControlRequest builds a permission entry for exactly one
// principal kind (user, group, or service principal — checked in that order).
func warehouseAccessControlRequest(userName, groupName, servicePrincipalName, level string) accessmanagement.AccessControlRequest {
	principal := permissionPrincipal{UserName: userName, GroupName: groupName, ServicePrincipalName: servicePrincipalName}
	return principal.accessControlRequest(level)
}

func matchesWarehousePrincipal(entry accessmanagement.AccessControlResponse, req *SqlWarehousePermissionState) bool {
	return req.principal().matches(&entry)
}

func directWarehousePermissionLevel(entry accessmanagement.AccessControlResponse) string {
	return directPermissionLevel(&entry)
}

func validateWarehousePermissionIdentity(in *SqlWarehousePermissionState) error {
	if err := requireAtLeastOne("warehouse_id or warehouse_name", in.WarehouseID, in.WarehouseName); err != nil {
		return err
	}
	return in.principal().validate()
}

// warehousePermissionClients bundles the two API clients the resource needs:
// warehouses for name lookups and access management for the ACLs.
type warehousePermissionClients struct {
	warehouses *warehouses.Client
	acl        *accessmanagement.Client
}

func newWarehousePermissionClients(ctx context.Context) (*warehousePermissionClients, error) {
	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return nil, err
	}
	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return nil, err
	}
	return &warehousePermissionClients{warehouses: w, acl: acl}, nil
}

// readPermissions reads the access control list of a warehouse. found is
// false when the warehouse does not exist; see readObjectPermissions.
func (c *warehousePermissionClients) readPermissions(ctx context.Context, warehouseID string) (perms *accessmanagement.PermissionsResponse, found bool, err error) {
	return readObjectPermissions(ctx, c.acl, warehousePermissionObjectType, warehouseID)
}

func (h *SqlWarehousePermissionHandler) Get(ctx context.Context, in SqlWarehousePermissionState) (SqlWarehousePermissionState, error) {
	if err := validateWarehousePermissionIdentity(&in); err != nil {
		return in, err
	}

	c, err := newWarehousePermissionClients(ctx)
	if err != nil {
		return in, err
	}

	warehouseID := in.WarehouseID
	warehouseName := in.WarehouseName

	notFoundState := func() SqlWarehousePermissionState {
		return SqlWarehousePermissionState{
			WarehouseID:          warehouseID,
			WarehouseName:        warehouseName,
			UserName:             in.UserName,
			GroupName:            in.GroupName,
			ServicePrincipalName: in.ServicePrincipalName,
		}
	}

	if warehouseID == "" {
		logDebugf(MsgLookup, "SqlWarehousePermission", "warehouse_name="+warehouseName)
		info, err := findWarehouseByName(ctx, c.warehouses, warehouseName)
		if err != nil {
			// A failed listing or an ambiguous name is an error, not absence.
			return in, fmt.Errorf("failed to look up SQL warehouse by name=%s: %w", warehouseName, err)
		}
		if info == nil {
			logInfof(MsgNotFound, "SqlWarehousePermission", "warehouse_name="+warehouseName)
			return dsc.NotFound(notFoundState(), "SqlWarehousePermission", "warehouse_name="+warehouseName)
		}
		warehouseID = deref(info.Id)
		warehouseName = deref(info.Name)
	}

	principalType, principalName := in.principalKey()
	logDebugf(MsgLookup, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)

	perms, found, err := c.readPermissions(ctx, warehouseID)
	if err != nil {
		return in, err
	}
	if !found {
		// The warehouse itself does not exist, so nobody holds a permission on it.
		logInfof(MsgNotFound, "SqlWarehousePermission", "warehouse_id="+warehouseID)
		return dsc.NotFound(notFoundState(), "SqlWarehousePermission", "warehouse_id="+warehouseID)
	}

	for _, entry := range perms.AccessControlList {
		if !matchesWarehousePrincipal(entry, &in) {
			continue
		}
		level := directWarehousePermissionLevel(entry)
		if level != "" {
			userName, groupName, servicePrincipalName := principalNames(&entry)
			state := SqlWarehousePermissionState{
				WarehouseID:          warehouseID,
				WarehouseName:        warehouseName,
				UserName:             userName,
				GroupName:            groupName,
				ServicePrincipalName: servicePrincipalName,
				PermissionLevel:      level,
			}
			state.SetExist(true)
			return state, nil
		}
	}

	logInfof(MsgNotFound, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)
	return dsc.NotFound(notFoundState(), "SqlWarehousePermission",
		principalType+"="+principalName, "warehouse_id="+warehouseID)
}

func (h *SqlWarehousePermissionHandler) Set(ctx context.Context, desired SqlWarehousePermissionState) (SqlWarehousePermissionState, error) {
	if err := validateWarehousePermissionIdentity(&desired); err != nil {
		return desired, err
	}
	if err := requireFields(field{"permission_level", desired.PermissionLevel}); err != nil {
		return desired, err
	}

	c, err := newWarehousePermissionClients(ctx)
	if err != nil {
		return desired, err
	}

	// Resolve warehouse ID.
	warehouseID := desired.WarehouseID
	if warehouseID == "" {
		info, err := findWarehouseByName(ctx, c.warehouses, desired.WarehouseName)
		if err != nil {
			return desired, fmt.Errorf("failed to look up SQL warehouse by name=%s: %w", desired.WarehouseName, err)
		}
		if info == nil {
			return desired, fmt.Errorf("SQL warehouse not found by name=%s", desired.WarehouseName)
		}
		warehouseID = deref(info.Id)
	}

	principalType, principalName := desired.principalKey()
	logInfof(MsgPut, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID+" permission_level="+desired.PermissionLevel)

	// PATCH (UpdateObjectPermissions) adds or updates the specific entry
	// without disturbing other entries on the warehouse.
	_, err = c.acl.UpdateObjectPermissions(ctx, accessmanagement.UpdateObjectPermissionsRequest{
		RequestObjectType: new(warehousePermissionObjectType),
		RequestObjectId:   new(warehouseID),
		AccessControlList: []accessmanagement.AccessControlRequest{
			warehouseAccessControlRequest(desired.UserName, desired.GroupName, desired.ServicePrincipalName, desired.PermissionLevel),
		},
	})
	if err != nil {
		return desired, fmt.Errorf("failed to update SQL warehouse permissions: %w", err)
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without writing the
// permission entry. The warehouse lookup is read-only.
func (h *SqlWarehousePermissionHandler) SetWhatIf(ctx context.Context, desired SqlWarehousePermissionState) (SqlWarehousePermissionState, error) {
	if err := validateWarehousePermissionIdentity(&desired); err != nil {
		return desired, err
	}
	if err := requireFields(field{"permission_level", desired.PermissionLevel}); err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return desired, err
	}

	warehouseID := desired.WarehouseID
	warehouseName := desired.WarehouseName
	if warehouseID == "" {
		info, err := findWarehouseByName(ctx, w, warehouseName)
		if err != nil {
			return desired, fmt.Errorf("failed to look up SQL warehouse by name=%s: %w", warehouseName, err)
		}
		// A warehouse that is named but not there yet, as in a what-if run of
		// a document that also creates it, is predicted with its
		// server-assigned ID empty. Set itself still fails in that case.
		if info != nil {
			warehouseID = deref(info.Id)
			warehouseName = deref(info.Name)
		}
	}

	principalType, principalName := desired.principalKey()
	logInfof(MsgWhatIfPut, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID+" permission_level="+desired.PermissionLevel)

	projected := SqlWarehousePermissionState{
		WarehouseID:          warehouseID,
		WarehouseName:        warehouseName,
		UserName:             desired.UserName,
		GroupName:            desired.GroupName,
		ServicePrincipalName: desired.ServicePrincipalName,
		PermissionLevel:      desired.PermissionLevel,
	}
	projected.SetExist(true)
	return projected, nil
}

func (h *SqlWarehousePermissionHandler) Delete(ctx context.Context, in SqlWarehousePermissionState) error {
	if err := validateWarehousePermissionIdentity(&in); err != nil {
		return err
	}

	c, err := newWarehousePermissionClients(ctx)
	if err != nil {
		return err
	}

	// Resolve warehouse ID.
	warehouseID := in.WarehouseID
	if warehouseID == "" {
		info, err := findWarehouseByName(ctx, c.warehouses, in.WarehouseName)
		if err != nil {
			return fmt.Errorf("failed to look up SQL warehouse by name=%s: %w", in.WarehouseName, err)
		}
		if info == nil {
			// Warehouse not found — nothing to delete.
			logInfof(MsgNotFound, "SqlWarehousePermission", "warehouse_name="+in.WarehouseName)
			return nil
		}
		warehouseID = deref(info.Id)
	}

	principalType, principalName := in.principalKey()

	// GET current permissions so we can rebuild the list without the target entry.
	perms, found, err := c.readPermissions(ctx, warehouseID)
	if err != nil {
		return err
	}
	if !found {
		// The warehouse is gone, and its permissions with it.
		logInfof(MsgNotFound, "SqlWarehousePermission", "warehouse_id="+warehouseID)
		return nil
	}

	// Build a new ACL list containing all direct permissions except the one
	// being removed; inherited-only entries are skipped.
	filtered, removed := accessControlListWithout(perms.AccessControlList, in.principal())
	if !removed {
		// The principal holds no direct permission — deleting a missing
		// instance succeeds, and the list is not rewritten for nothing.
		logInfof(MsgNotFound, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)
		return nil
	}

	logDebugf(MsgDelete, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)

	// PUT (SetObjectPermissions) replaces all direct permissions with the filtered list.
	_, err = c.acl.SetObjectPermissions(ctx, accessmanagement.SetObjectPermissionsRequest{
		RequestObjectType: new(warehousePermissionObjectType),
		RequestObjectId:   new(warehouseID),
		AccessControlList: filtered,
	})
	return err
}

// DeleteWhatIf predicts what Delete would do without rewriting the
// permissions of the warehouse. Get finds the entry exactly when Delete would
// remove it: the principal holds a direct permission on the warehouse.
func (h *SqlWarehousePermissionHandler) DeleteWhatIf(ctx context.Context, in SqlWarehousePermissionState) ([]string, error) {
	if err := validateWarehousePermissionIdentity(&in); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "SqlWarehousePermission", warehousePermissionKey(&current)), nil
}

func (h *SqlWarehousePermissionHandler) Export(ctx context.Context, _ SqlWarehousePermissionState) ([]SqlWarehousePermissionState, error) {
	c, err := newWarehousePermissionClients(ctx)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "SqlWarehousePermission")
	list, err := collectAll(c.warehouses.ListWarehousesIter(ctx, warehouses.ListWarehousesRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list SQL warehouses: %w", err)
	}

	var all []SqlWarehousePermissionState
	for _, wh := range list {
		warehouseID := deref(wh.Id)
		perms, found, err := c.readPermissions(ctx, warehouseID)
		if err != nil {
			// One warehouse whose permissions cannot be read does not sink
			// the export of the others.
			logWarnf(MsgExportSkipped, "SqlWarehousePermission", "warehouse_id="+warehouseID, err.Error())
			continue
		}
		if !found {
			continue // Deleted since the listing.
		}
		for _, entry := range perms.AccessControlList {
			level := directWarehousePermissionLevel(entry)
			if level == "" {
				continue
			}
			userName, groupName, servicePrincipalName := principalNames(&entry)
			state := SqlWarehousePermissionState{
				WarehouseID:          warehouseID,
				WarehouseName:        deref(wh.Name),
				UserName:             userName,
				GroupName:            groupName,
				ServicePrincipalName: servicePrincipalName,
				PermissionLevel:      level,
			}
			state.SetExist(true)
			all = append(all, state)
		}
	}

	return all, nil
}
