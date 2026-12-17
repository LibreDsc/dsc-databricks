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
	PermissionLevel      string `json:"permission_level,omitempty" description:"The permission level: CAN_MANAGE, CAN_MONITOR, CAN_USE, CAN_VIEW, or IS_OWNER." enum:"CAN_MANAGE,CAN_MONITOR,CAN_USE,CAN_VIEW,IS_OWNER"`
}

func (s *SqlWarehousePermissionState) principalKey() (string, string) {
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

func sqlWarehousePermissionConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/SqlWarehousePermission",
		Version:     "0.1.0",
		Description: "Manage Databricks SQL warehouse permissions.",
		Tags:        []string{"databricks", "sqlwarehouse", "permissions", "sql"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks SQL warehouse permissions.",
			AllowAdditionalProperties: true,
		},
	}
}

// SqlWarehousePermissionHandler handles SqlWarehousePermission resource operations.
type SqlWarehousePermissionHandler struct{}

// principalNames unpacks the principal oneof of an access control entry into
// the three principal kinds; exactly one is non-empty.
func principalNames(entry *accessmanagement.AccessControlResponse) (userName, groupName, servicePrincipalName string) {
	switch p := entry.PrincipalName.(type) {
	case *accessmanagement.AccessControlResponse_PrincipalName_UserName:
		userName = p.UserName
	case *accessmanagement.AccessControlResponse_PrincipalName_GroupName:
		groupName = p.GroupName
	case *accessmanagement.AccessControlResponse_PrincipalName_ServicePrincipalName:
		servicePrincipalName = p.ServicePrincipalName
	}
	return userName, groupName, servicePrincipalName
}

// warehouseAccessControlRequest builds a permission entry for exactly one
// principal kind (user, group, or service principal — checked in that order).
func warehouseAccessControlRequest(userName, groupName, servicePrincipalName, level string) accessmanagement.AccessControlRequest {
	req := accessmanagement.AccessControlRequest{PermissionLevel: accessmanagement.PermissionLevel(level)}
	switch {
	case userName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_UserName{UserName: userName}
	case groupName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_GroupName{GroupName: groupName}
	case servicePrincipalName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_ServicePrincipalName{ServicePrincipalName: servicePrincipalName}
	}
	return req
}

func matchesWarehousePrincipal(entry accessmanagement.AccessControlResponse, req *SqlWarehousePermissionState) bool {
	userName, groupName, servicePrincipalName := principalNames(&entry)
	if req.UserName != "" {
		return userName == req.UserName
	}
	if req.GroupName != "" {
		return groupName == req.GroupName
	}
	if req.ServicePrincipalName != "" {
		return servicePrincipalName == req.ServicePrincipalName
	}
	return false
}

func directWarehousePermissionLevel(entry accessmanagement.AccessControlResponse) string {
	for _, p := range entry.AllPermissions {
		if !deref(p.Inherited) {
			return string(p.PermissionLevel)
		}
	}
	return ""
}

func validateWarehousePermissionIdentity(in *SqlWarehousePermissionState) error {
	if err := requireAtLeastOne("warehouse_id or warehouse_name", in.WarehouseID, in.WarehouseName); err != nil {
		return err
	}
	return requireAtLeastOne("user_name, group_name, or service_principal_name",
		in.UserName, in.GroupName, in.ServicePrincipalName)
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

func (c *warehousePermissionClients) getPermissions(ctx context.Context, warehouseID string) (*accessmanagement.PermissionsResponse, error) {
	return c.acl.GetObjectPermissions(ctx, accessmanagement.GetObjectPermissionsRequest{
		RequestObjectType: new(warehousePermissionObjectType),
		RequestObjectId:   new(warehouseID),
	})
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
		if err != nil || info == nil {
			logInfof(MsgNotFound, "SqlWarehousePermission", "warehouse_name="+warehouseName)
			return dsc.NotFound(notFoundState(), "SqlWarehousePermission", "warehouse_name="+warehouseName)
		}
		warehouseID = deref(info.Id)
		warehouseName = deref(info.Name)
	}

	principalType, principalName := in.principalKey()
	logDebugf(MsgLookup, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)

	perms, err := c.getPermissions(ctx, warehouseID)
	if err != nil {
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
		if err != nil || info == nil {
			return desired, fmt.Errorf("SQL warehouse not found by name=%s: %w", desired.WarehouseName, err)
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
		if err != nil || info == nil {
			return desired, fmt.Errorf("SQL warehouse not found by name=%s: %w", warehouseName, err)
		}
		warehouseID = deref(info.Id)
		warehouseName = deref(info.Name)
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
		info, lookupErr := findWarehouseByName(ctx, c.warehouses, in.WarehouseName)
		if lookupErr != nil || info == nil {
			return nil // Warehouse not found — nothing to delete.
		}
		warehouseID = deref(info.Id)
	}

	principalType, principalName := in.principalKey()
	logDebugf(MsgDelete, "SqlWarehousePermission", principalType+"="+principalName+" warehouse_id="+warehouseID)

	// GET current permissions so we can rebuild the list without the target entry.
	perms, err := c.getPermissions(ctx, warehouseID)
	if err != nil {
		return nil // Cannot read permissions — nothing to delete.
	}

	// Build a new ACL list containing all direct permissions except the one being removed.
	var filtered []accessmanagement.AccessControlRequest
	for _, entry := range perms.AccessControlList {
		if matchesWarehousePrincipal(entry, &in) {
			continue
		}
		level := directWarehousePermissionLevel(entry)
		if level == "" {
			continue // Skip inherited-only entries.
		}
		userName, groupName, servicePrincipalName := principalNames(&entry)
		filtered = append(filtered, warehouseAccessControlRequest(userName, groupName, servicePrincipalName, level))
	}

	// PUT (SetObjectPermissions) replaces all direct permissions with the filtered list.
	_, err = c.acl.SetObjectPermissions(ctx, accessmanagement.SetObjectPermissionsRequest{
		RequestObjectType: new(warehousePermissionObjectType),
		RequestObjectId:   new(warehouseID),
		AccessControlList: filtered,
	})
	return err
}

func (h *SqlWarehousePermissionHandler) Export(ctx context.Context, _ SqlWarehousePermissionState) ([]SqlWarehousePermissionState, error) {
	c, err := newWarehousePermissionClients(ctx)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "SqlWarehousePermission")
	list, err := collectAll(c.warehouses.ListWarehousesIter(ctx, warehouses.ListWarehousesRequest{}))
	if err != nil {
		return nil, err
	}

	var all []SqlWarehousePermissionState
	for _, wh := range list {
		warehouseID := deref(wh.Id)
		perms, err := c.getPermissions(ctx, warehouseID)
		if err != nil {
			continue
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
