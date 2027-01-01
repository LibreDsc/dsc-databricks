package resources

import (
	"context"
	"fmt"
	"time"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/clusters/v2"
	"github.com/databricks/sdk-go/options/lro"
)

// clusterWaitTimeout bounds the waits for cluster start, restart, and
// termination.
const clusterWaitTimeout = 20 * time.Minute

// ClusterState represents the full state of a Databricks cluster. cluster_id
// is computed on create; cluster_name is the human-readable identifier — both
// are optional so inputs supplying only one of the two pass schema validation.
type ClusterState struct {
	dsc.ExistProperty
	SparkConf              map[string]string `json:"spark_conf,omitempty" description:"An object of Spark configuration key-value pairs."`
	CustomTags             map[string]string `json:"custom_tags,omitempty" description:"Additional tags for cluster resources."`
	ClusterID              string            `json:"cluster_id,omitempty" description:"Canonical unique identifier for the cluster. Retained across restarts and resizes."`
	ClusterName            string            `json:"cluster_name,omitempty" description:"Name of the cluster. Does not have to be unique."`
	SparkVersion           string            `json:"spark_version,omitempty" description:"The Spark runtime version (e.g. 15.4.x-scala2.12). Required on create."`
	NodeTypeID             string            `json:"node_type_id,omitempty" description:"The node type for worker nodes (e.g. Standard_D4ds_v5)."`
	DriverNodeTypeID       string            `json:"driver_node_type_id,omitempty" description:"The node type for the driver node. Defaults to node_type_id if unset."`
	State                  string            `json:"state,omitempty" dsc:"readOnly" description:"Current lifecycle state of the cluster (PENDING, RUNNING, TERMINATED, etc.). (read-only)"`
	StateMessage           string            `json:"state_message,omitempty" dsc:"readOnly" description:"Message associated with the most recent state transition. (read-only)"`
	DataSecurityMode       string            `json:"data_security_mode,omitempty" description:"Data security mode (e.g. SINGLE_USER, USER_ISOLATION)."`
	SingleUserName         string            `json:"single_user_name,omitempty" description:"User name when data_security_mode is SINGLE_USER."`
	PolicyID               string            `json:"policy_id,omitempty" description:"ID of the cluster policy used to create the cluster."`
	InstancePoolID         string            `json:"instance_pool_id,omitempty" description:"ID of the instance pool the cluster belongs to."`
	DriverInstancePoolID   string            `json:"driver_instance_pool_id,omitempty" description:"ID of the instance pool for the driver node."`
	RuntimeEngine          string            `json:"runtime_engine,omitempty" description:"Runtime engine: STANDARD or PHOTON."`
	Kind                   string            `json:"kind,omitempty" enum:"CLASSIC_PREVIEW" dsc:"openEnum" description:"The kind of compute described by this specification. Valid values: CLASSIC_PREVIEW, which enables next-generation cluster features such as is_single_node."`
	AzureAvailability      string            `json:"azure_availability,omitempty" enum:"SPOT_AZURE,ON_DEMAND_AZURE,SPOT_WITH_FALLBACK_AZURE" dsc:"openEnum" description:"Azure availability type for cluster nodes. Valid values: SPOT_AZURE, ON_DEMAND_AZURE, SPOT_WITH_FALLBACK_AZURE (falls back to on-demand when spot capacity is unavailable)."`
	NumWorkers             int               `json:"num_workers,omitempty" description:"Number of worker nodes. Mutually exclusive with autoscale."`
	AutoscaleMinWorkers    int               `json:"autoscale_min_workers,omitempty" description:"Minimum number of workers when autoscaling is enabled."`
	AutoscaleMaxWorkers    int               `json:"autoscale_max_workers,omitempty" description:"Maximum number of workers when autoscaling is enabled."`
	AutoterminationMinutes int               `json:"autotermination_minutes,omitempty" description:"Minutes of inactivity before the cluster auto-terminates. 0 disables."`
	EnableElasticDisk      bool              `json:"enable_elastic_disk,omitempty" description:"Enable autoscaling local storage."`
	IsSingleNode           bool              `json:"is_single_node,omitempty" description:"Create a single-node cluster (no workers). Can only be used when kind is CLASSIC_PREVIEW."`
}

// ExportName names an exported cluster after its cluster_name, or after its
// cluster_id when it has no name. Cluster names are not unique; the rdk
// numbers repeated names.
func (s ClusterState) ExportName() string {
	if s.ClusterName != "" {
		return s.ClusterName
	}
	return s.ClusterID
}

func clusterConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/Cluster",
		Version:     resourceVersion(),
		Description: "Manage Databricks compute clusters.",
		Tags:        []string{"databricks", "cluster", "compute"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every cluster and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks compute clusters.",
			AllowAdditionalProperties: true,
		},
	}
}

// ClusterHandler handles Cluster resource operations. state and state_message
// are server-computed and change over time; they are never part of desired
// state. All other configurable properties are plain value equality, so no
// Testable is implemented — the DSC synthetic test (which only checks
// properties present in desired state) is sufficient.
type ClusterHandler struct{}

func clusterToState(c *clusters.ClusterInfo) ClusterState {
	s := ClusterState{
		ClusterID:              deref(c.ClusterId),
		ClusterName:            deref(c.ClusterName),
		SparkVersion:           deref(c.SparkVersion),
		NodeTypeID:             deref(c.NodeTypeId),
		DriverNodeTypeID:       deref(c.DriverNodeTypeId),
		AutoterminationMinutes: deref(c.AutoterminationMinutes),
		State:                  string(c.State),
		StateMessage:           deref(c.StateMessage),
		DataSecurityMode:       string(c.DataSecurityMode),
		SingleUserName:         deref(c.SingleUserName),
		PolicyID:               deref(c.PolicyId),
		InstancePoolID:         deref(c.InstancePoolId),
		DriverInstancePoolID:   deref(c.DriverInstancePoolId),
		EnableElasticDisk:      deref(c.EnableElasticDisk),
		RuntimeEngine:          string(c.RuntimeEngine),
		Kind:                   string(c.Kind),
		IsSingleNode:           deref(c.IsSingleNode),
	}
	if c.AzureAttributes != nil {
		s.AzureAvailability = string(c.AzureAttributes.Availability)
	}
	// The cluster size is a oneof: a fixed worker count or an autoscale range.
	switch size := c.Size.(type) {
	case *clusters.ClusterInfo_Size_NumWorkers:
		s.NumWorkers = size.NumWorkers
	case *clusters.ClusterInfo_Size_Autoscale:
		s.AutoscaleMinWorkers = deref(size.Autoscale.MinWorkers)
		s.AutoscaleMaxWorkers = deref(size.Autoscale.MaxWorkers)
	}
	if len(c.SparkConf) > 0 {
		s.SparkConf = c.SparkConf
	}
	if len(c.CustomTags) > 0 {
		s.CustomTags = c.CustomTags
	}
	s.SetExist(true)
	return s
}

// findClusterByName returns the cluster with the given name, nil when none
// exists, or an error when the name is ambiguous.
func findClusterByName(ctx context.Context, w *clusters.Client, name string) (*clusters.ClusterInfo, error) {
	var match *clusters.ClusterInfo
	for c, err := range w.ListClustersIter(ctx, clusters.ListClustersRequest{}) {
		if err != nil {
			return nil, err
		}
		if deref(c.ClusterName) != name {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("there are multiple clusters named %q", name)
		}
		match = c
	}
	return match, nil
}

func (h *ClusterHandler) Get(ctx context.Context, in ClusterState) (ClusterState, error) {
	if err := requireAtLeastOne("cluster_id or cluster_name", in.ClusterID, in.ClusterName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, clusters.NewClient)
	if err != nil {
		return in, err
	}

	if in.ClusterID != "" {
		logDebugf(MsgLookup, "Cluster", "cluster_id="+in.ClusterID)
		c, err := w.GetCluster(ctx, clusters.GetClusterRequest{ClusterId: new(in.ClusterID)})
		if err != nil {
			// Only the API saying that the cluster does not exist means
			// absence; any other failure says nothing about the cluster.
			if isNotFound(err) {
				logInfof(MsgNotFound, "Cluster", "cluster_id="+in.ClusterID)
				return dsc.NotFound(ClusterState{ClusterID: in.ClusterID}, "Cluster", "cluster_id="+in.ClusterID)
			}
			return in, fmt.Errorf("failed to get cluster by cluster_id=%s: %w", in.ClusterID, err)
		}
		return clusterToState(c), nil
	}

	logDebugf(MsgLookup, "Cluster", "cluster_name="+in.ClusterName)
	c, err := findClusterByName(ctx, w, in.ClusterName)
	if err != nil {
		// A failed listing or an ambiguous name is an error, not absence.
		return in, fmt.Errorf("failed to look up cluster by cluster_name=%s: %w", in.ClusterName, err)
	}
	if c == nil {
		logInfof(MsgNotFound, "Cluster", "cluster_name="+in.ClusterName)
		return dsc.NotFound(ClusterState{ClusterName: in.ClusterName}, "Cluster", "cluster_name="+in.ClusterName)
	}
	return clusterToState(c), nil
}

func buildCreateRequest(input *ClusterState) clusters.CreateClusterRequest {
	req := clusters.CreateClusterRequest{
		ClusterName:            optional(input.ClusterName),
		SparkVersion:           optional(input.SparkVersion),
		NodeTypeId:             optional(input.NodeTypeID),
		DriverNodeTypeId:       optional(input.DriverNodeTypeID),
		AutoterminationMinutes: optional(input.AutoterminationMinutes),
		SparkConf:              input.SparkConf,
		CustomTags:             input.CustomTags,
		SingleUserName:         optional(input.SingleUserName),
		PolicyId:               optional(input.PolicyID),
		InstancePoolId:         optional(input.InstancePoolID),
		DriverInstancePoolId:   optional(input.DriverInstancePoolID),
		EnableElasticDisk:      optional(input.EnableElasticDisk),
		IsSingleNode:           optional(input.IsSingleNode),
		DataSecurityMode:       clusters.DataSecurityMode(input.DataSecurityMode),
		RuntimeEngine:          clusters.RuntimeEngine(input.RuntimeEngine),
		Kind:                   clusters.ComputeKind(input.Kind),
	}
	if input.AzureAvailability != "" {
		req.AzureAttributes = &clusters.AzureAttributes{
			Availability: clusters.AzureAvailability(input.AzureAvailability),
		}
	}
	if input.AutoscaleMinWorkers > 0 || input.AutoscaleMaxWorkers > 0 {
		req.Size = &clusters.CreateClusterRequest_Size_Autoscale{Autoscale: clusters.AutoScale{
			MinWorkers: optional(input.AutoscaleMinWorkers),
			MaxWorkers: optional(input.AutoscaleMaxWorkers),
		}}
	} else {
		// When not using autoscale, always send num_workers explicitly
		// (even 0 for single-node); the oneof wrapper serializes zero.
		req.Size = &clusters.CreateClusterRequest_Size_NumWorkers{NumWorkers: input.NumWorkers}
	}
	return req
}

func buildEditRequest(clusterID string, input *ClusterState, effectiveName string, effectiveSparkVersion string) clusters.EditClusterRequest {
	req := clusters.EditClusterRequest{
		ClusterId:              new(clusterID),
		ClusterName:            optional(effectiveName),
		SparkVersion:           optional(effectiveSparkVersion),
		NodeTypeId:             optional(input.NodeTypeID),
		DriverNodeTypeId:       optional(input.DriverNodeTypeID),
		AutoterminationMinutes: optional(input.AutoterminationMinutes),
		SparkConf:              input.SparkConf,
		CustomTags:             input.CustomTags,
		SingleUserName:         optional(input.SingleUserName),
		PolicyId:               optional(input.PolicyID),
		InstancePoolId:         optional(input.InstancePoolID),
		DriverInstancePoolId:   optional(input.DriverInstancePoolID),
		EnableElasticDisk:      optional(input.EnableElasticDisk),
		IsSingleNode:           optional(input.IsSingleNode),
		DataSecurityMode:       clusters.DataSecurityMode(input.DataSecurityMode),
		RuntimeEngine:          clusters.RuntimeEngine(input.RuntimeEngine),
		Kind:                   clusters.ComputeKind(input.Kind),
	}
	if input.AzureAvailability != "" {
		req.AzureAttributes = &clusters.AzureAttributes{
			Availability: clusters.AzureAvailability(input.AzureAvailability),
		}
	}
	if input.AutoscaleMinWorkers > 0 || input.AutoscaleMaxWorkers > 0 {
		req.Size = &clusters.EditClusterRequest_Size_Autoscale{Autoscale: clusters.AutoScale{
			MinWorkers: optional(input.AutoscaleMinWorkers),
			MaxWorkers: optional(input.AutoscaleMaxWorkers),
		}}
	} else {
		req.Size = &clusters.EditClusterRequest_Size_NumWorkers{NumWorkers: input.NumWorkers}
	}
	return req
}

func (h *ClusterHandler) Set(ctx context.Context, desired ClusterState) (ClusterState, error) {
	if err := requireAtLeastOne("cluster_id or cluster_name", desired.ClusterID, desired.ClusterName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, clusters.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "Cluster", "cluster_id="+current.ClusterID)
		// Cluster exists — edit it. Edit requires the cluster to be RUNNING or TERMINATED.
		effectiveName := desired.ClusterName
		if effectiveName == "" {
			effectiveName = current.ClusterName
		}
		effectiveSparkVersion := desired.SparkVersion
		if effectiveSparkVersion == "" {
			effectiveSparkVersion = current.SparkVersion
		}

		editReq := buildEditRequest(current.ClusterID, &desired, effectiveName, effectiveSparkVersion)

		// If the cluster is TERMINATED, Edit won't restart it — the updated
		// config applies on next start. When RUNNING, wait for restart to
		// complete before we return.
		wait, err := w.EditCluster(ctx, editReq)
		if err != nil {
			return desired, fmt.Errorf("failed to update cluster: %w", err)
		}
		if current.State != string(clusters.ClusterState_ClusterState_Terminated) {
			if _, err := wait.Wait(ctx, lro.WithTimeout(clusterWaitTimeout)); err != nil {
				return desired, fmt.Errorf("failed waiting for cluster restart: %w", err)
			}
		}

		// Re-fetch by ID (direct GET — strongly consistent).
		updated, err := w.GetCluster(ctx, clusters.GetClusterRequest{ClusterId: new(current.ClusterID)})
		if err != nil {
			return desired, fmt.Errorf("failed to retrieve updated cluster: %w", err)
		}
		return clusterToState(updated), nil
	}

	logInfof(MsgCreate, "Cluster", "cluster_name="+desired.ClusterName)
	// Cluster does not exist — create it.
	if err := requireFields(
		field{"cluster_name", desired.ClusterName},
		field{"spark_version", desired.SparkVersion},
	); err != nil {
		return desired, err
	}

	createReq := buildCreateRequest(&desired)
	wait, err := w.CreateCluster(ctx, createReq)
	if err != nil {
		return desired, fmt.Errorf("failed to create cluster: %w", err)
	}
	created, err := wait.Wait(ctx, lro.WithTimeout(clusterWaitTimeout))
	if err != nil {
		return desired, fmt.Errorf("failed waiting for cluster to start: %w", err)
	}
	return clusterToState(created), nil
}

// projectClusterCreate returns the state Set's create path would produce.
// Server-computed fields (cluster_id, state, state_message) are unknown
// before creation and stay empty.
func projectClusterCreate(desired *ClusterState) ClusterState {
	projected := *desired
	projected.ClusterID = ""
	projected.State = ""
	projected.StateMessage = ""
	projected.SetExist(true)
	return projected
}

// projectClusterUpdate mirrors buildEditRequest: non-zero desired values win
// (zero values are omitted from the edit request), read-only fields carry
// over from the current state, and num_workers follows the autoscale branch.
func projectClusterUpdate(desired, current *ClusterState) ClusterState {
	projected := *current
	if desired.ClusterName != "" {
		projected.ClusterName = desired.ClusterName
	}
	if desired.SparkVersion != "" {
		projected.SparkVersion = desired.SparkVersion
	}
	if desired.NodeTypeID != "" {
		projected.NodeTypeID = desired.NodeTypeID
	}
	if desired.DriverNodeTypeID != "" {
		projected.DriverNodeTypeID = desired.DriverNodeTypeID
	}
	if desired.DataSecurityMode != "" {
		projected.DataSecurityMode = desired.DataSecurityMode
	}
	if desired.SingleUserName != "" {
		projected.SingleUserName = desired.SingleUserName
	}
	if desired.PolicyID != "" {
		projected.PolicyID = desired.PolicyID
	}
	if desired.InstancePoolID != "" {
		projected.InstancePoolID = desired.InstancePoolID
	}
	if desired.DriverInstancePoolID != "" {
		projected.DriverInstancePoolID = desired.DriverInstancePoolID
	}
	if desired.RuntimeEngine != "" {
		projected.RuntimeEngine = desired.RuntimeEngine
	}
	if desired.Kind != "" {
		projected.Kind = desired.Kind
	}
	if desired.AzureAvailability != "" {
		projected.AzureAvailability = desired.AzureAvailability
	}
	if desired.IsSingleNode {
		projected.IsSingleNode = true
	}
	if desired.AutoterminationMinutes > 0 {
		projected.AutoterminationMinutes = desired.AutoterminationMinutes
	}
	if desired.EnableElasticDisk {
		projected.EnableElasticDisk = true
	}
	if desired.AutoscaleMinWorkers > 0 || desired.AutoscaleMaxWorkers > 0 {
		projected.AutoscaleMinWorkers = desired.AutoscaleMinWorkers
		projected.AutoscaleMaxWorkers = desired.AutoscaleMaxWorkers
		// num_workers is server-managed under autoscale; keep current.
	} else {
		// buildEditRequest always sends num_workers (0 included).
		projected.NumWorkers = desired.NumWorkers
		projected.AutoscaleMinWorkers = 0
		projected.AutoscaleMaxWorkers = 0
	}
	if len(desired.SparkConf) > 0 {
		projected.SparkConf = desired.SparkConf
	}
	if len(desired.CustomTags) > 0 {
		projected.CustomTags = desired.CustomTags
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the cluster.
func (h *ClusterHandler) SetWhatIf(ctx context.Context, desired ClusterState) (ClusterState, error) {
	if err := requireAtLeastOne("cluster_id or cluster_name", desired.ClusterID, desired.ClusterName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "Cluster", "cluster_id="+current.ClusterID)
		return projectClusterUpdate(&desired, &current), nil
	}

	if err := requireFields(
		field{"cluster_name", desired.ClusterName},
		field{"spark_version", desired.SparkVersion},
	); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "Cluster", "cluster_name="+desired.ClusterName)
	return projectClusterCreate(&desired), nil
}

// clusterInputKey identifies the cluster an input refers to in messages.
func clusterInputKey(in *ClusterState) string {
	if in.ClusterID != "" {
		return "cluster_id=" + in.ClusterID
	}
	return "cluster_name=" + in.ClusterName
}

// clusterDeleteKey identifies an existing cluster in delete messages and says
// what Delete does to it: a cluster that is not TERMINATED is terminated
// first, and every cluster is then permanently deleted.
func clusterDeleteKey(current *ClusterState) string {
	key := "cluster_id=" + current.ClusterID
	if current.State != string(clusters.ClusterState_ClusterState_Terminated) {
		return key + " (terminate, then permanently delete)"
	}
	return key + " (permanently delete)"
}

// Delete terminates the cluster when it is not TERMINATED yet and then
// permanently deletes it, so it no longer appears in the workspace.
func (h *ClusterHandler) Delete(ctx context.Context, in ClusterState) error {
	if err := requireAtLeastOne("cluster_id or cluster_name", in.ClusterID, in.ClusterName); err != nil {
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

	w, err := workspaceClient(ctx, clusters.NewClient)
	if err != nil {
		return err
	}

	clusterID := current.ClusterID
	logDebugf(MsgDelete, "Cluster", clusterDeleteKey(&current))
	if current.State != string(clusters.ClusterState_ClusterState_Terminated) {
		// DeleteCluster terminates a running cluster and is a documented
		// no-op for one that is already TERMINATING, so in both cases the
		// waiter tracks the termination to completion.
		wait, err := w.DeleteCluster(ctx, clusters.DeleteClusterRequest{ClusterId: new(clusterID)})
		if err != nil {
			if isNotFound(err) {
				// Permanently deleted by someone else since the lookup.
				return nil
			}
			return fmt.Errorf("failed to terminate cluster: %w", err)
		}
		if _, err := wait.Wait(ctx, lro.WithTimeout(clusterWaitTimeout)); err != nil {
			return fmt.Errorf("failed waiting for cluster termination: %w", err)
		}
	}

	_, err = w.PermanentDeleteCluster(ctx, clusters.PermanentDeleteClusterRequest{ClusterId: new(clusterID)})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the cluster.
// The message says whether the cluster would be terminated first.
func (h *ClusterHandler) DeleteWhatIf(ctx context.Context, in ClusterState) ([]string, error) {
	if err := requireAtLeastOne("cluster_id or cluster_name", in.ClusterID, in.ClusterName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "Cluster", clusterInputKey(&in)), nil
	}
	return whatIfDelete(true, "Cluster", clusterDeleteKey(&current)), nil
}

func (h *ClusterHandler) Export(ctx context.Context, _ ClusterState) ([]ClusterState, error) {
	w, err := workspaceClient(ctx, clusters.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Cluster")
	list, err := collectAll(w.ListClustersIter(ctx, clusters.ListClustersRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list clusters: %w", err)
	}

	var all []ClusterState
	for _, c := range list {
		all = append(all, clusterToState(c))
	}

	return all, nil
}
