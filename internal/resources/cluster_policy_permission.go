package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/accessmanagement/v1"
	"github.com/databricks/sdk-go/clusterpolicies/v2"
)

// clusterPolicyPermissionObjectType is the object type cluster policies use in
// the generic permissions API (/api/2.0/permissions/{type}/{id}).
const clusterPolicyPermissionObjectType = "cluster-policies"

// ClusterPolicyPermissionState represents the state of a single permission
// entry on a Databricks cluster policy. A policy nobody may use does not show
// up in anybody's compute dropdown, so the policy and the right to use it
// belong in the same configuration document.
type ClusterPolicyPermissionState struct {
	dsc.ExistProperty
	PolicyID             string `json:"policy_id,omitempty" description:"The canonical unique identifier of the cluster policy."`
	PolicyName           string `json:"policy_name,omitempty" description:"The name of the cluster policy. Can be used instead of policy_id for lookup."`
	UserName             string `json:"user_name,omitempty" description:"The name of the user to which the permission applies."`
	GroupName            string `json:"group_name,omitempty" description:"The name of the group to which the permission applies."`
	ServicePrincipalName string `json:"service_principal_name,omitempty" description:"The application ID of the service principal to which the permission applies."`
	PermissionLevel      string `json:"permission_level,omitempty" description:"The permission level. Cluster policies support CAN_USE only." enum:"CAN_USE"`
}

// principal returns the principal the permission entry applies to.
func (s *ClusterPolicyPermissionState) principal() permissionPrincipal {
	return permissionPrincipal{UserName: s.UserName, GroupName: s.GroupName, ServicePrincipalName: s.ServicePrincipalName}
}

func clusterPolicyPermissionConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/ClusterPolicyPermission",
		Version:     "0.1.0",
		Description: "Manage Databricks cluster policy permissions.",
		Tags:        []string{"databricks", "clusterpolicy", "permissions", "compute"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks cluster policy permissions.",
			AllowAdditionalProperties: true,
		},
	}
}

// ClusterPolicyPermissionHandler handles ClusterPolicyPermission resource
// operations. The state is the policy, one principal and its level, all
// compared literally, so the DSC synthetic test is sufficient — no Testable is
// implemented.
type ClusterPolicyPermissionHandler struct{}

func validateClusterPolicyPermissionIdentity(in *ClusterPolicyPermissionState) error {
	if err := requireAtLeastOne("policy_id or policy_name", in.PolicyID, in.PolicyName); err != nil {
		return err
	}
	return in.principal().validate()
}

// validateClusterPolicyPermissionSet checks what Set needs on top of the
// identity: the level to grant.
func validateClusterPolicyPermissionSet(desired *ClusterPolicyPermissionState) error {
	if err := validateClusterPolicyPermissionIdentity(desired); err != nil {
		return err
	}
	return requireFields(field{"permission_level", desired.PermissionLevel})
}

// buildClusterPolicyPermissionUpdateRequest builds the PATCH that grants the
// level to the one principal of the desired state. A PATCH adds or updates
// that entry and leaves the entries of other principals alone.
func buildClusterPolicyPermissionUpdateRequest(policyID string, desired *ClusterPolicyPermissionState) accessmanagement.UpdateObjectPermissionsRequest {
	return accessmanagement.UpdateObjectPermissionsRequest{
		RequestObjectType: new(clusterPolicyPermissionObjectType),
		RequestObjectId:   new(policyID),
		AccessControlList: []accessmanagement.AccessControlRequest{
			desired.principal().accessControlRequest(desired.PermissionLevel),
		},
	}
}

// buildClusterPolicyPermissionReplaceRequest builds the PUT that replaces the
// direct permissions of a policy with the given list. An empty list removes
// every direct permission.
func buildClusterPolicyPermissionReplaceRequest(policyID string, acl []accessmanagement.AccessControlRequest) accessmanagement.SetObjectPermissionsRequest {
	return accessmanagement.SetObjectPermissionsRequest{
		RequestObjectType: new(clusterPolicyPermissionObjectType),
		RequestObjectId:   new(policyID),
		AccessControlList: acl,
	}
}

// clusterPolicyPermissionState turns one access control entry of a policy into
// a state, or returns false when the entry carries no direct permission.
// Entries that are inherited only (workspace admins inherit on every policy)
// are not instances of this resource: they cannot be set or removed here.
func clusterPolicyPermissionState(policyID, policyName string, entry *accessmanagement.AccessControlResponse) (ClusterPolicyPermissionState, bool) {
	level := directPermissionLevel(entry)
	if level == "" {
		return ClusterPolicyPermissionState{}, false
	}
	principal := entryPrincipal(entry)
	state := ClusterPolicyPermissionState{
		PolicyID:             policyID,
		PolicyName:           policyName,
		UserName:             principal.UserName,
		GroupName:            principal.GroupName,
		ServicePrincipalName: principal.ServicePrincipalName,
		PermissionLevel:      level,
	}
	state.SetExist(true)
	return state, true
}

// clusterPolicyPermissionStates returns one state per principal that holds a
// direct permission on the policy.
func clusterPolicyPermissionStates(policyID, policyName string, entries []accessmanagement.AccessControlResponse) []ClusterPolicyPermissionState {
	var states []ClusterPolicyPermissionState
	for i := range entries {
		if state, ok := clusterPolicyPermissionState(policyID, policyName, &entries[i]); ok {
			states = append(states, state)
		}
	}
	return states
}

// findClusterPolicyPermission returns the direct permission the principal
// holds on the policy, or false when it holds none or only an inherited one.
func findClusterPolicyPermission(policyID, policyName string, entries []accessmanagement.AccessControlResponse, principal permissionPrincipal) (ClusterPolicyPermissionState, bool) {
	for i := range entries {
		if !principal.matches(&entries[i]) {
			continue
		}
		if state, ok := clusterPolicyPermissionState(policyID, policyName, &entries[i]); ok {
			return state, true
		}
	}
	return ClusterPolicyPermissionState{}, false
}

// projectClusterPolicyPermission returns the state Set would produce: the
// permission entry of the desired principal at the desired level. policyID is
// empty when the policy does not exist yet, because the server computes it.
func projectClusterPolicyPermission(desired *ClusterPolicyPermissionState, policyID, policyName string) ClusterPolicyPermissionState {
	projected := ClusterPolicyPermissionState{
		PolicyID:             policyID,
		PolicyName:           policyName,
		UserName:             desired.UserName,
		GroupName:            desired.GroupName,
		ServicePrincipalName: desired.ServicePrincipalName,
		PermissionLevel:      desired.PermissionLevel,
	}
	projected.SetExist(true)
	return projected
}

// clusterPolicyPermissionClients bundles the two API clients the resource
// needs: cluster policies for name lookups and access management for the ACLs.
type clusterPolicyPermissionClients struct {
	policies *clusterpolicies.Client
	acl      *accessmanagement.Client
}

func newClusterPolicyPermissionClients(ctx context.Context) (*clusterPolicyPermissionClients, error) {
	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return nil, err
	}
	acl, err := workspaceClient(ctx, accessmanagement.NewClient)
	if err != nil {
		return nil, err
	}
	return &clusterPolicyPermissionClients{policies: w, acl: acl}, nil
}

func (c *clusterPolicyPermissionClients) getPermissions(ctx context.Context, policyID string) (*accessmanagement.PermissionsResponse, error) {
	return getObjectPermissions(ctx, c.acl, clusterPolicyPermissionObjectType, policyID)
}

// resolveClusterPolicy returns the id and name of the policy a state refers
// to. A policy_id is taken as given; a policy_name is looked up. The returned
// id is empty when no policy has that name, and the error is set when the
// lookup failed or the name is ambiguous.
func resolveClusterPolicy(ctx context.Context, w *clusterpolicies.Client, policyID, policyName string) (id, name string, err error) {
	if policyID != "" {
		return policyID, policyName, nil
	}
	logDebugf(MsgLookup, "ClusterPolicyPermission", "policy_name="+policyName)
	p, err := findClusterPolicyByName(ctx, w, policyName)
	if err != nil {
		return "", policyName, err
	}
	if p == nil {
		return "", policyName, nil
	}
	return deref(p.PolicyId), deref(p.Name), nil
}

func (h *ClusterPolicyPermissionHandler) Get(ctx context.Context, in ClusterPolicyPermissionState) (ClusterPolicyPermissionState, error) {
	if err := validateClusterPolicyPermissionIdentity(&in); err != nil {
		return in, err
	}

	c, err := newClusterPolicyPermissionClients(ctx)
	if err != nil {
		return in, err
	}

	notFoundState := func(policyID, policyName string) ClusterPolicyPermissionState {
		return ClusterPolicyPermissionState{
			PolicyID:             policyID,
			PolicyName:           policyName,
			UserName:             in.UserName,
			GroupName:            in.GroupName,
			ServicePrincipalName: in.ServicePrincipalName,
		}
	}

	policyID, policyName, err := resolveClusterPolicy(ctx, c.policies, in.PolicyID, in.PolicyName)
	if err != nil || policyID == "" {
		logInfof(MsgNotFound, "ClusterPolicyPermission", "policy_name="+in.PolicyName)
		return dsc.NotFound(notFoundState(in.PolicyID, in.PolicyName), "ClusterPolicyPermission", "policy_name="+in.PolicyName)
	}

	principalType, principalName := in.principal().key()
	logDebugf(MsgLookup, "ClusterPolicyPermission", principalType+"="+principalName+" policy_id="+policyID)

	perms, err := c.getPermissions(ctx, policyID)
	if err != nil {
		logInfof(MsgNotFound, "ClusterPolicyPermission", "policy_id="+policyID)
		return dsc.NotFound(notFoundState(policyID, policyName), "ClusterPolicyPermission", "policy_id="+policyID)
	}

	if state, ok := findClusterPolicyPermission(policyID, policyName, perms.AccessControlList, in.principal()); ok {
		return state, nil
	}

	logInfof(MsgNotFound, "ClusterPolicyPermission", principalType+"="+principalName+" policy_id="+policyID)
	return dsc.NotFound(notFoundState(policyID, policyName), "ClusterPolicyPermission",
		principalType+"="+principalName, "policy_id="+policyID)
}

func (h *ClusterPolicyPermissionHandler) Set(ctx context.Context, desired ClusterPolicyPermissionState) (ClusterPolicyPermissionState, error) {
	if err := validateClusterPolicyPermissionSet(&desired); err != nil {
		return desired, err
	}

	c, err := newClusterPolicyPermissionClients(ctx)
	if err != nil {
		return desired, err
	}

	policyID, _, err := resolveClusterPolicy(ctx, c.policies, desired.PolicyID, desired.PolicyName)
	if err != nil {
		return desired, fmt.Errorf("failed to look up cluster policy by policy_name=%s: %w", desired.PolicyName, err)
	}
	if policyID == "" {
		return desired, fmt.Errorf("cluster policy not found by policy_name=%s", desired.PolicyName)
	}

	principalType, principalName := desired.principal().key()
	logInfof(MsgPut, "ClusterPolicyPermission", principalType+"="+principalName+" policy_id="+policyID+" permission_level="+desired.PermissionLevel)

	// PATCH (UpdateObjectPermissions) adds or updates the specific entry
	// without disturbing other entries on the policy.
	if _, err := c.acl.UpdateObjectPermissions(ctx, buildClusterPolicyPermissionUpdateRequest(policyID, &desired)); err != nil {
		return desired, fmt.Errorf("failed to update cluster policy permissions: %w", err)
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without writing the
// permission entry. The policy lookups are read-only.
//
// A policy that is named but does not exist yet is not an error here: the
// configuration document that grants the permission usually creates the
// policy first, and a what-if run of that document creates nothing. The
// prediction then has an empty policy_id, like every other would-create.
func (h *ClusterPolicyPermissionHandler) SetWhatIf(ctx context.Context, desired ClusterPolicyPermissionState) (ClusterPolicyPermissionState, error) {
	if err := validateClusterPolicyPermissionSet(&desired); err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return desired, err
	}

	policyID, policyName, err := resolveClusterPolicy(ctx, w, desired.PolicyID, desired.PolicyName)
	if err != nil {
		return desired, fmt.Errorf("failed to look up cluster policy by policy_name=%s: %w", desired.PolicyName, err)
	}
	if desired.PolicyID != "" {
		// An id only ever names a policy that exists, so Set fails without one.
		logDebugf(MsgLookup, "ClusterPolicyPermission", "policy_id="+policyID)
		if _, err := w.GetPolicy(ctx, clusterpolicies.GetPolicyRequest{PolicyId: new(policyID)}); err != nil {
			return desired, fmt.Errorf("cluster policy not found by policy_id=%s: %w", policyID, err)
		}
	}

	principalType, principalName := desired.principal().key()
	policyKey := "policy_id=" + policyID
	if policyID == "" {
		policyKey = "policy_name=" + policyName
	}
	logInfof(MsgWhatIfPut, "ClusterPolicyPermission", principalType+"="+principalName+" "+policyKey+" permission_level="+desired.PermissionLevel)

	return projectClusterPolicyPermission(&desired, policyID, policyName), nil
}

func (h *ClusterPolicyPermissionHandler) Delete(ctx context.Context, in ClusterPolicyPermissionState) error {
	if err := validateClusterPolicyPermissionIdentity(&in); err != nil {
		return err
	}

	c, err := newClusterPolicyPermissionClients(ctx)
	if err != nil {
		return err
	}

	policyID, _, err := resolveClusterPolicy(ctx, c.policies, in.PolicyID, in.PolicyName)
	if err != nil || policyID == "" {
		// Policy not found — nothing to delete.
		logInfof(MsgNotFound, "ClusterPolicyPermission", "policy_name="+in.PolicyName)
		return nil
	}

	principalType, principalName := in.principal().key()

	// GET current permissions so we can rebuild the list without the target entry.
	perms, err := c.getPermissions(ctx, policyID)
	if err != nil {
		// Cannot read permissions — nothing to delete.
		logInfof(MsgNotFound, "ClusterPolicyPermission", "policy_id="+policyID)
		return nil
	}

	// All direct permissions except the one being removed; inherited-only
	// entries are skipped.
	filtered, removed := accessControlListWithout(perms.AccessControlList, in.principal())
	if !removed {
		// The principal holds no direct permission — deleting a missing
		// instance succeeds, and the list is not rewritten for nothing.
		logInfof(MsgNotFound, "ClusterPolicyPermission", principalType+"="+principalName+" policy_id="+policyID)
		return nil
	}

	logDebugf(MsgDelete, "ClusterPolicyPermission", principalType+"="+principalName+" policy_id="+policyID)

	// PUT (SetObjectPermissions) replaces all direct permissions with the filtered list.
	_, err = c.acl.SetObjectPermissions(ctx, buildClusterPolicyPermissionReplaceRequest(policyID, filtered))
	return err
}

func (h *ClusterPolicyPermissionHandler) Export(ctx context.Context, _ ClusterPolicyPermissionState) ([]ClusterPolicyPermissionState, error) {
	c, err := newClusterPolicyPermissionClients(ctx)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "ClusterPolicyPermission")
	resp, err := c.policies.ListPolicies(ctx, clusterpolicies.ListPoliciesRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list cluster policies: %w", err)
	}

	var all []ClusterPolicyPermissionState
	for i := range resp.Policies {
		// The built-in default policies are included: their permissions can be
		// managed even though the policies themselves cannot be created or deleted.
		policyID := deref(resp.Policies[i].PolicyId)
		perms, err := c.getPermissions(ctx, policyID)
		if err != nil {
			logDebugf(MsgSkipping, "ClusterPolicyPermission", "policy_id="+policyID, err.Error())
			continue
		}
		all = append(all, clusterPolicyPermissionStates(policyID, deref(resp.Policies[i].Name), perms.AccessControlList)...)
	}

	return all, nil
}
