package resources

import (
	"context"
	"fmt"

	"github.com/databricks/sdk-go/accessmanagement/v1"
)

// Helpers shared by the resources that manage one principal's permission on
// one workspace object through the generic permissions API
// (/api/2.0/permissions/{type}/{id}): Permission, SqlWarehousePermission and
// ClusterPolicyPermission. The last two are deprecated in favor of Permission.

// permissionResourceType is the one recommended resource for permissions on
// workspace objects.
const permissionResourceType = "LibreDsc.Databricks/Permission"

// permissionDeprecationMessage is the manifest's deprecationMessage for a
// permission resource that covers a single object type. The engine shows it as
// a warning on every use, so it names the replacement and how to fill it in:
// the object type, and where the two properties that identify the object go.
func permissionDeprecationMessage(objectType, idProperty, nameProperty string) string {
	return fmt.Sprintf("Use %s instead, with object_type '%s' and the %s as object_id or the %s as object_name.",
		permissionResourceType, objectType, idProperty, nameProperty)
}

// permissionPrincipal names the principal a permission entry applies to. At
// most one field is meaningful; when several are set the user wins over the
// group, which wins over the service principal.
type permissionPrincipal struct {
	UserName             string
	GroupName            string
	ServicePrincipalName string
}

// key returns the property name and value that identify the principal, or two
// empty strings when no principal is set.
func (p permissionPrincipal) key() (string, string) {
	if p.UserName != "" {
		return "user_name", p.UserName
	}
	if p.GroupName != "" {
		return "group_name", p.GroupName
	}
	if p.ServicePrincipalName != "" {
		return "service_principal_name", p.ServicePrincipalName
	}
	return "", ""
}

// name returns the name of the principal, or an empty string when no
// principal is set.
func (p permissionPrincipal) name() string {
	_, name := p.key()
	return name
}

// validate returns an invalid-input error when no principal is set.
func (p permissionPrincipal) validate() error {
	return requireAtLeastOne("user_name, group_name, or service_principal_name",
		p.UserName, p.GroupName, p.ServicePrincipalName)
}

// matches reports whether the access control entry belongs to the principal.
// The principal kind has to match as well: a group never matches a user of
// the same name.
func (p permissionPrincipal) matches(entry *accessmanagement.AccessControlResponse) bool {
	userName, groupName, servicePrincipalName := principalNames(entry)
	if p.UserName != "" {
		return userName == p.UserName
	}
	if p.GroupName != "" {
		return groupName == p.GroupName
	}
	if p.ServicePrincipalName != "" {
		return servicePrincipalName == p.ServicePrincipalName
	}
	return false
}

// accessControlRequest builds a permission entry for exactly one principal
// kind (user, group, or service principal — checked in that order).
func (p permissionPrincipal) accessControlRequest(level string) accessmanagement.AccessControlRequest {
	req := accessmanagement.AccessControlRequest{PermissionLevel: accessmanagement.PermissionLevel(level)}
	switch {
	case p.UserName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_UserName{UserName: p.UserName}
	case p.GroupName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_GroupName{GroupName: p.GroupName}
	case p.ServicePrincipalName != "":
		req.PrincipalName = &accessmanagement.AccessControlRequest_PrincipalName_ServicePrincipalName{ServicePrincipalName: p.ServicePrincipalName}
	}
	return req
}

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

// entryPrincipal returns the principal an access control entry belongs to.
func entryPrincipal(entry *accessmanagement.AccessControlResponse) permissionPrincipal {
	userName, groupName, servicePrincipalName := principalNames(entry)
	return permissionPrincipal{UserName: userName, GroupName: groupName, ServicePrincipalName: servicePrincipalName}
}

// directPermissionLevel returns the level granted directly on the object, or
// an empty string when the entry only carries permissions inherited from a
// parent object (workspace admins, for example, inherit on everything).
func directPermissionLevel(entry *accessmanagement.AccessControlResponse) string {
	for _, p := range entry.AllPermissions {
		if !deref(p.Inherited) {
			return string(p.PermissionLevel)
		}
	}
	return ""
}

// accessControlListWithout rebuilds the direct permissions of an object
// without those of the given principal, ready for a PUT that replaces the
// whole list. Entries that are inherited only are left out, because they
// cannot be set on the object. removed reports whether the principal held a
// direct permission, that is, whether the PUT would change anything.
func accessControlListWithout(entries []accessmanagement.AccessControlResponse, principal permissionPrincipal) (kept []accessmanagement.AccessControlRequest, removed bool) {
	for i := range entries {
		entry := &entries[i]
		level := directPermissionLevel(entry)
		if principal.matches(entry) {
			if level != "" {
				removed = true
			}
			continue
		}
		if level == "" {
			continue // Skip inherited-only entries.
		}
		kept = append(kept, entryPrincipal(entry).accessControlRequest(level))
	}
	return kept, removed
}

// readObjectPermissions reads the access control list of one workspace
// object for Get, Delete and Export. found is false when the API says the
// object does not exist: an object that is not there carries no permission.
// Every other failure is returned as an error — the caller may not read the
// access control list, or the request did not get through — because it says
// nothing about the permissions on the object.
func readObjectPermissions(ctx context.Context, acl *accessmanagement.Client, objectType, objectID string) (perms *accessmanagement.PermissionsResponse, found bool, err error) {
	perms, err = getObjectPermissions(ctx, acl, objectType, objectID)
	if err != nil {
		if isNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("failed to read permissions by object_type=%s object_id=%s: %w", objectType, objectID, err)
	}
	return perms, true, nil
}

// getObjectPermissions reads the access control list of one workspace object.
func getObjectPermissions(ctx context.Context, acl *accessmanagement.Client, objectType, objectID string) (*accessmanagement.PermissionsResponse, error) {
	return acl.GetObjectPermissions(ctx, accessmanagement.GetObjectPermissionsRequest{
		RequestObjectType: new(objectType),
		RequestObjectId:   new(objectID),
	})
}
