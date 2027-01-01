package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/clusterpolicies/v2"
)

// ClusterPolicyState represents the full state of a Databricks cluster policy.
// policy_id is computed on create; name is the human-readable identifier used
// for lookup — both are optional so inputs supplying only one of the two pass
// schema validation.
type ClusterPolicyState struct {
	dsc.ExistProperty
	Name                            string `json:"name,omitempty" description:"Cluster policy name. Must be unique. Length must be between 1 and 100 characters."`
	PolicyID                        string `json:"policy_id,omitempty" description:"Canonical unique identifier for the cluster policy. Computed on create."`
	Definition                      string `json:"definition,omitempty" description:"Policy definition document expressed in Databricks Cluster Policy Definition Language (JSON string)."`
	Description                     string `json:"description,omitempty" description:"Additional human-readable description of the cluster policy."`
	PolicyFamilyID                  string `json:"policy_family_id,omitempty" description:"ID of the policy family whose definition this policy inherits. Cannot be used with definition."`
	PolicyFamilyDefinitionOverrides string `json:"policy_family_definition_overrides,omitempty" description:"Policy definition JSON document to customize the inherited policy family definition."`
	MaxClustersPerUser              int64  `json:"max_clusters_per_user,omitempty" description:"Max number of clusters per user that can be active using this policy. If not present, there is no limit."`
}

// ExportName names an exported policy after its name, or after its policy_id
// when it has no name.
func (s ClusterPolicyState) ExportName() string {
	if s.Name != "" {
		return s.Name
	}
	return s.PolicyID
}

func clusterPolicyConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/ClusterPolicy",
		Version:     resourceVersion(),
		Description: "Manage Databricks cluster policies.",
		Tags:        []string{"databricks", "clusterpolicy", "compute"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every policy and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks cluster policies.",
			AllowAdditionalProperties: true,
		},
	}
}

// ClusterPolicyHandler handles ClusterPolicy resource operations. definition is
// a JSON string; the server may normalise key ordering so the DSC synthetic
// test (raw value equality) is sufficient — no Testable is implemented.
type ClusterPolicyHandler struct{}

func policyToState(p *clusterpolicies.Policy) ClusterPolicyState {
	state := ClusterPolicyState{
		PolicyID:                        deref(p.PolicyId),
		Name:                            deref(p.Name),
		Definition:                      deref(p.Definition),
		Description:                     deref(p.Description),
		MaxClustersPerUser:              deref(p.MaxClustersPerUser),
		PolicyFamilyID:                  deref(p.PolicyFamilyId),
		PolicyFamilyDefinitionOverrides: deref(p.PolicyFamilyDefinitionOverrides),
	}
	state.SetExist(true)
	return state
}

// findClusterPolicyByName returns the policy with the given name, nil when
// none exists, or an error when the name is ambiguous.
func findClusterPolicyByName(ctx context.Context, w *clusterpolicies.Client, name string) (*clusterpolicies.Policy, error) {
	resp, err := w.ListPolicies(ctx, clusterpolicies.ListPoliciesRequest{})
	if err != nil {
		return nil, err
	}
	var match *clusterpolicies.Policy
	for i := range resp.Policies {
		if deref(resp.Policies[i].Name) != name {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("there are multiple cluster policies named %q", name)
		}
		match = &resp.Policies[i]
	}
	return match, nil
}

func (h *ClusterPolicyHandler) Get(ctx context.Context, in ClusterPolicyState) (ClusterPolicyState, error) {
	if err := requireAtLeastOne("policy_id or name", in.PolicyID, in.Name); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return in, err
	}

	if in.PolicyID != "" {
		logDebugf(MsgLookup, "ClusterPolicy", "policy_id="+in.PolicyID)
		p, err := w.GetPolicy(ctx, clusterpolicies.GetPolicyRequest{PolicyId: new(in.PolicyID)})
		if err != nil {
			// Only the API saying that the policy does not exist means
			// absence; any other failure says nothing about the policy.
			if isNotFound(err) {
				logInfof(MsgNotFound, "ClusterPolicy", "policy_id="+in.PolicyID)
				return dsc.NotFound(ClusterPolicyState{PolicyID: in.PolicyID}, "ClusterPolicy", "policy_id="+in.PolicyID)
			}
			return in, fmt.Errorf("failed to get cluster policy by policy_id=%s: %w", in.PolicyID, err)
		}
		return policyToState(p), nil
	}

	logDebugf(MsgLookup, "ClusterPolicy", "name="+in.Name)
	p, err := findClusterPolicyByName(ctx, w, in.Name)
	if err != nil {
		// A failed listing or an ambiguous name is an error, not absence.
		return in, fmt.Errorf("failed to look up cluster policy by name=%s: %w", in.Name, err)
	}
	if p == nil {
		logInfof(MsgNotFound, "ClusterPolicy", "name="+in.Name)
		return dsc.NotFound(ClusterPolicyState{Name: in.Name}, "ClusterPolicy", "name="+in.Name)
	}
	return policyToState(p), nil
}

func (h *ClusterPolicyHandler) Set(ctx context.Context, desired ClusterPolicyState) (ClusterPolicyState, error) {
	if err := requireAtLeastOne("policy_id or name", desired.PolicyID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	// For create, name is required. For update, fall back to the server-held name.
	effectiveName := desired.Name
	if effectiveName == "" {
		effectiveName = current.Name
	}

	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "ClusterPolicy", "policy_id="+current.PolicyID)
		if _, err := w.EditPolicy(ctx, clusterpolicies.EditPolicyRequest{
			PolicyId:                        new(current.PolicyID),
			Name:                            optional(effectiveName),
			Definition:                      optional(desired.Definition),
			Description:                     optional(desired.Description),
			MaxClustersPerUser:              optional(desired.MaxClustersPerUser),
			PolicyFamilyId:                  optional(desired.PolicyFamilyID),
			PolicyFamilyDefinitionOverrides: optional(desired.PolicyFamilyDefinitionOverrides),
		}); err != nil {
			return desired, fmt.Errorf("failed to update cluster policy: %w", err)
		}
		// Re-fetch by ID (direct GET — strongly consistent).
		updated, err := w.GetPolicy(ctx, clusterpolicies.GetPolicyRequest{PolicyId: new(current.PolicyID)})
		if err != nil {
			return desired, fmt.Errorf("failed to retrieve updated cluster policy: %w", err)
		}
		return policyToState(updated), nil
	}

	logInfof(MsgCreate, "ClusterPolicy", "name="+effectiveName)
	if err := requireFields(field{"name", effectiveName}); err != nil {
		return desired, err
	}
	resp, err := w.CreatePolicy(ctx, clusterpolicies.CreatePolicyRequest{
		Name:                            new(effectiveName),
		Definition:                      optional(desired.Definition),
		Description:                     optional(desired.Description),
		MaxClustersPerUser:              optional(desired.MaxClustersPerUser),
		PolicyFamilyId:                  optional(desired.PolicyFamilyID),
		PolicyFamilyDefinitionOverrides: optional(desired.PolicyFamilyDefinitionOverrides),
	})
	if err != nil {
		return desired, fmt.Errorf("failed to create cluster policy: %w", err)
	}
	// Fetch the full policy using the new ID (direct GET — strongly consistent).
	created, err := w.GetPolicy(ctx, clusterpolicies.GetPolicyRequest{PolicyId: resp.PolicyId})
	if err != nil {
		return desired, fmt.Errorf("failed to retrieve created cluster policy: %w", err)
	}
	return policyToState(created), nil
}

// projectClusterPolicyCreate returns the state Set's create path would
// produce. policy_id is computed by the server and stays empty.
func projectClusterPolicyCreate(desired *ClusterPolicyState, effectiveName string) ClusterPolicyState {
	projected := *desired
	projected.Name = effectiveName
	projected.PolicyID = ""
	projected.SetExist(true)
	return projected
}

// projectClusterPolicyUpdate mirrors the edit request: empty values are
// omitted, so non-empty desired fields win and the rest carry over from the
// current state (which keeps policy_id).
func projectClusterPolicyUpdate(desired, current *ClusterPolicyState, effectiveName string) ClusterPolicyState {
	projected := *current
	projected.Name = effectiveName
	if desired.Definition != "" {
		projected.Definition = desired.Definition
	}
	if desired.Description != "" {
		projected.Description = desired.Description
	}
	if desired.PolicyFamilyID != "" {
		projected.PolicyFamilyID = desired.PolicyFamilyID
	}
	if desired.PolicyFamilyDefinitionOverrides != "" {
		projected.PolicyFamilyDefinitionOverrides = desired.PolicyFamilyDefinitionOverrides
	}
	if desired.MaxClustersPerUser > 0 {
		projected.MaxClustersPerUser = desired.MaxClustersPerUser
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the policy.
func (h *ClusterPolicyHandler) SetWhatIf(ctx context.Context, desired ClusterPolicyState) (ClusterPolicyState, error) {
	if err := requireAtLeastOne("policy_id or name", desired.PolicyID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	effectiveName := desired.Name
	if effectiveName == "" {
		effectiveName = current.Name
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "ClusterPolicy", "policy_id="+current.PolicyID)
		return projectClusterPolicyUpdate(&desired, &current, effectiveName), nil
	}

	if err := requireFields(field{"name", effectiveName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "ClusterPolicy", "name="+effectiveName)
	return projectClusterPolicyCreate(&desired, effectiveName), nil
}

// clusterPolicyInputKey identifies the policy an input refers to in messages.
func clusterPolicyInputKey(in *ClusterPolicyState) string {
	if in.PolicyID != "" {
		return "policy_id=" + in.PolicyID
	}
	return "name=" + in.Name
}

func (h *ClusterPolicyHandler) Delete(ctx context.Context, in ClusterPolicyState) error {
	if err := requireAtLeastOne("policy_id or name", in.PolicyID, in.Name); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		// Already absent — deleting a missing instance succeeds.
		return nil
	}

	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "ClusterPolicy", "policy_id="+current.PolicyID)
	_, err = w.DeletePolicy(ctx, clusterpolicies.DeletePolicyRequest{PolicyId: new(current.PolicyID)})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the policy.
func (h *ClusterPolicyHandler) DeleteWhatIf(ctx context.Context, in ClusterPolicyState) ([]string, error) {
	if err := requireAtLeastOne("policy_id or name", in.PolicyID, in.Name); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "ClusterPolicy", clusterPolicyInputKey(&in)), nil
	}
	return whatIfDelete(true, "ClusterPolicy", "policy_id="+current.PolicyID), nil
}

func (h *ClusterPolicyHandler) Export(ctx context.Context, _ ClusterPolicyState) ([]ClusterPolicyState, error) {
	w, err := workspaceClient(ctx, clusterpolicies.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "ClusterPolicy")
	resp, err := w.ListPolicies(ctx, clusterpolicies.ListPoliciesRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list cluster policies: %w", err)
	}

	var allPolicies []ClusterPolicyState
	for i := range resp.Policies {
		// Skip built-in default policies — they cannot be created or deleted.
		if deref(resp.Policies[i].IsDefault) {
			continue
		}
		allPolicies = append(allPolicies, policyToState(&resp.Policies[i]))
	}

	return allPolicies, nil
}
