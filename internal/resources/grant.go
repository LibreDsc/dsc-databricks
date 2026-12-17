package resources

import (
	"context"
	"fmt"
	"slices"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/catalogs/v1"
	"github.com/databricks/sdk-go/uc/connections/v1"
	uccredentials "github.com/databricks/sdk-go/uc/credentials/v1"
	"github.com/databricks/sdk-go/uc/externallocations/v1"
	"github.com/databricks/sdk-go/uc/grants/v1"
)

// GrantState represents the privileges a single principal holds directly on a
// single Unity Catalog securable.
type GrantState struct {
	dsc.ExistProperty
	SecurableType string   `json:"securable_type" description:"Type of the securable (lowercase)." enum:"catalog,clean_room,connection,credential,external_location,external_metadata,function,metastore,pipeline,provider,recipient,schema,share,staging_table,storage_credential,table,volume"`
	FullName      string   `json:"full_name" description:"Full name of the securable (e.g. 'main', 'main.default', or 'main.default.my_table')."`
	Principal     string   `json:"principal" description:"User email, group name, or service principal application ID the privileges are granted to."`
	Privileges    []string `json:"privileges,omitempty" description:"Privileges the principal holds directly on the securable (e.g. USE_CATALOG, SELECT, ALL_PRIVILEGES). Order-insensitive. Required for set."`
}

// grantKey renders the identifying triple for log messages.
func grantKey(securableType, fullName, principal string) string {
	return "securable=" + securableType + "/" + fullName + " principal=" + principal
}

func grantConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/Grant",
		Version:     "0.1.0",
		Description: "Manage Unity Catalog privilege grants for a principal on a securable.",
		Tags:        []string{"databricks", "grant", "unitycatalog", "permissions"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog privilege grants.",
			AllowAdditionalProperties: true,
		},
	}
}

// GrantHandler handles Grant resource operations.
type GrantHandler struct{}

// sortedPrivileges returns a sorted copy of the privilege list, the canonical
// form used in all returned states so comparisons and diffs are stable.
func sortedPrivileges(privileges []string) []string {
	if len(privileges) == 0 {
		return nil
	}
	out := slices.Clone(privileges)
	slices.Sort(out)
	return out
}

// computeGrantChanges returns the privileges to add and remove to converge
// the principal's current privilege set to the desired one.
func computeGrantChanges(desired, current []string) (add, remove []string) {
	for _, p := range desired {
		if !slices.Contains(current, p) {
			add = append(add, p)
		}
	}
	for _, p := range current {
		if !slices.Contains(desired, p) {
			remove = append(remove, p)
		}
	}
	return add, remove
}

// listGrantAssignments pages through the direct privilege assignments on a
// securable, optionally narrowed to a single principal.
func listGrantAssignments(ctx context.Context, g *grants.Client, securableType, fullName, principal string) ([]grants.PrivilegeAssignment, error) {
	req := grants.GetPermissionsRequest{
		SecurableType:     new(securableType),
		SecurableFullName: new(fullName),
		Principal:         optional(principal),
	}
	var all []grants.PrivilegeAssignment
	for {
		resp, err := g.GetPermissions(ctx, req)
		if err != nil {
			return nil, err
		}
		all = append(all, resp.PrivilegeAssignments...)
		if deref(resp.NextPageToken) == "" {
			return all, nil
		}
		req.PageToken = resp.NextPageToken
	}
}

func (h *GrantHandler) validate(in *GrantState) error {
	return requireFields(
		field{"securable_type", in.SecurableType},
		field{"full_name", in.FullName},
		field{"principal", in.Principal},
	)
}

func (h *GrantHandler) Get(ctx context.Context, in GrantState) (GrantState, error) {
	if err := h.validate(&in); err != nil {
		return in, err
	}

	g, err := workspaceClient(ctx, grants.NewClient)
	if err != nil {
		return in, err
	}

	secType := strings.ToLower(in.SecurableType)
	key := grantKey(secType, in.FullName, in.Principal)
	logDebugf(MsgLookup, "Grant", key)
	assignments, err := listGrantAssignments(ctx, g, secType, in.FullName, in.Principal)
	if err != nil {
		logInfof(MsgNotFound, "Grant", key)
		return dsc.NotFound(GrantState{
			SecurableType: secType,
			FullName:      in.FullName,
			Principal:     in.Principal,
		}, "Grant", key)
	}

	for i := range assignments {
		assignment := &assignments[i]
		if deref(assignment.Principal) != in.Principal || len(assignment.Privileges) == 0 {
			continue
		}
		state := GrantState{
			SecurableType: secType,
			FullName:      in.FullName,
			Principal:     in.Principal,
			Privileges:    sortedPrivileges(assignment.Privileges),
		}
		state.SetExist(true)
		return state, nil
	}

	logInfof(MsgNotFound, "Grant", key)
	return dsc.NotFound(GrantState{
		SecurableType: secType,
		FullName:      in.FullName,
		Principal:     in.Principal,
	}, "Grant", key)
}

func (h *GrantHandler) Set(ctx context.Context, desired GrantState) (GrantState, error) {
	if err := h.validate(&desired); err != nil {
		return desired, err
	}
	if len(desired.Privileges) == 0 {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): privileges")
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	g, err := workspaceClient(ctx, grants.NewClient)
	if err != nil {
		return desired, err
	}

	secType := strings.ToLower(desired.SecurableType)
	key := grantKey(secType, desired.FullName, desired.Principal)
	add, remove := computeGrantChanges(desired.Privileges, current.Privileges)
	if len(add) == 0 && len(remove) == 0 {
		logDebugf(MsgAlreadyExists, "Grant", key)
		return current, nil
	}

	logInfof(MsgPut, "Grant", key)
	if _, err := g.UpdatePermissions(ctx, grants.UpdatePermissionsRequest{
		SecurableType:     new(secType),
		SecurableFullName: new(desired.FullName),
		Changes: []grants.PermissionsChange{{
			Principal: new(desired.Principal),
			Add:       add,
			Remove:    remove,
		}},
	}); err != nil {
		return desired, fmt.Errorf("failed to update grants: %w", err)
	}

	return h.Get(ctx, desired)
}

// projectGrantSet returns the state Set would produce: exactly the desired
// privileges in canonical (sorted) order.
func projectGrantSet(desired *GrantState) GrantState {
	projected := GrantState{
		SecurableType: strings.ToLower(desired.SecurableType),
		FullName:      desired.FullName,
		Principal:     desired.Principal,
		Privileges:    sortedPrivileges(desired.Privileges),
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without changing any grants.
func (h *GrantHandler) SetWhatIf(ctx context.Context, desired GrantState) (GrantState, error) {
	if err := h.validate(&desired); err != nil {
		return desired, err
	}
	if len(desired.Privileges) == 0 {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): privileges")
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	key := grantKey(strings.ToLower(desired.SecurableType), desired.FullName, desired.Principal)
	if current.ShouldExist() {
		logInfof(MsgWhatIfPut, "Grant", key)
	} else {
		logInfof(MsgWhatIfCreate, "Grant", key)
	}
	return projectGrantSet(&desired), nil
}

// sortedGrantState returns a copy of the state with privileges sorted into
// the canonical order used by Get.
func sortedGrantState(in *GrantState) GrantState {
	out := *in
	out.SecurableType = strings.ToLower(in.SecurableType)
	if len(in.Privileges) > 0 {
		out.Privileges = sortedPrivileges(in.Privileges)
	}
	return out
}

// Test compares the desired privilege set against the actual one with
// order-insensitive semantics: both sides are sorted into canonical form
// before comparison.
func (h *GrantHandler) Test(ctx context.Context, desired GrantState) (dsc.TestResult[GrantState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[GrantState]{}, err
	}

	result := dsc.TestResult[GrantState]{ActualState: actual}
	if !actual.ShouldExist() {
		// CompareStates skips canonical properties; report existence drift explicitly.
		result.DifferingProperties = []string{"_exist"}
		return result, nil
	}
	normalized := sortedGrantState(&desired)
	result.DifferingProperties = dsc.CompareStates(normalized, actual)
	return result, nil
}

// Delete revokes every privilege the principal holds directly on the
// securable; the privileges in the input are ignored (the resource owns the
// principal's whole direct privilege set).
func (h *GrantHandler) Delete(ctx context.Context, in GrantState) error {
	if err := h.validate(&in); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	g, err := workspaceClient(ctx, grants.NewClient)
	if err != nil {
		return err
	}

	secType := strings.ToLower(in.SecurableType)
	logDebugf(MsgDelete, "Grant", grantKey(secType, in.FullName, in.Principal))
	if _, err := g.UpdatePermissions(ctx, grants.UpdatePermissionsRequest{
		SecurableType:     new(secType),
		SecurableFullName: new(in.FullName),
		Changes: []grants.PermissionsChange{{
			Principal: new(in.Principal),
			Remove:    slices.Clone(current.Privileges),
		}},
	}); err != nil {
		return fmt.Errorf("failed to revoke grants: %w", err)
	}
	return nil
}

// Export enumerates direct grants on metastore-level securables that can be
// listed with a single call each: catalogs, external locations, storage
// credentials, service credentials, and connections. Grants on schemas,
// tables, volumes, and functions are not exported — walking every securable
// in the metastore would be unbounded.
func (h *GrantHandler) Export(ctx context.Context, _ GrantState) ([]GrantState, error) {
	g, err := workspaceClient(ctx, grants.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Grant")

	type securable struct {
		secType string
		name    string
	}
	var securables []securable

	if c, err := workspaceClient(ctx, catalogs.NewClient); err == nil {
		if list, err := collectAll(c.ListCatalogsIter(ctx, catalogs.ListCatalogsRequest{})); err == nil {
			for _, item := range list {
				securables = append(securables, securable{"catalog", deref(item.Name)})
			}
		}
	}
	if c, err := workspaceClient(ctx, externallocations.NewClient); err == nil {
		if list, err := collectAll(c.ListExternalLocationsIter(ctx, externallocations.ListExternalLocationsRequest{})); err == nil {
			for _, item := range list {
				securables = append(securables, securable{"external_location", deref(item.Name)})
			}
		}
	}
	if c, err := workspaceClient(ctx, uccredentials.NewClient); err == nil {
		if list, err := collectAll(c.ListStorageCredentialsIter(ctx, uccredentials.ListStorageCredentialsRequest{})); err == nil {
			for _, item := range list {
				securables = append(securables, securable{"storage_credential", deref(item.Name)})
			}
		}
		if list, err := collectAll(c.ListCredentialsIter(ctx, uccredentials.ListCredentialsRequest{})); err == nil {
			for _, item := range list {
				securables = append(securables, securable{"credential", deref(item.Name)})
			}
		}
	}
	if c, err := workspaceClient(ctx, connections.NewClient); err == nil {
		if list, err := collectAll(c.ListConnectionsIter(ctx, connections.ListConnectionsRequest{})); err == nil {
			for _, item := range list {
				securables = append(securables, securable{"connection", deref(item.Name)})
			}
		}
	}

	var all []GrantState
	for _, s := range securables {
		assignments, err := listGrantAssignments(ctx, g, s.secType, s.name, "")
		if err != nil {
			logInfof(MsgSkipping, "Grant", s.secType+"/"+s.name, err)
			continue
		}
		for i := range assignments {
			assignment := &assignments[i]
			principal := deref(assignment.Principal)
			if principal == "" || len(assignment.Privileges) == 0 {
				continue
			}
			state := GrantState{
				SecurableType: s.secType,
				FullName:      s.name,
				Principal:     principal,
				Privileges:    sortedPrivileges(assignment.Privileges),
			}
			state.SetExist(true)
			all = append(all, state)
		}
	}

	return all, nil
}
