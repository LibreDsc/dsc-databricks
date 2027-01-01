package resources

import (
	"context"
	"fmt"
	"maps"
	"slices"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/instancepools/v2"
)

// InstancePoolAzureAttributesState holds the Azure-specific attributes of an
// instance pool. They can only be set when the pool is created.
type InstancePoolAzureAttributesState struct {
	Availability    string  `json:"availability,omitempty" description:"Availability type used for the pool's instances: ON_DEMAND_AZURE or SPOT_AZURE."`
	SpotBidMaxPrice float64 `json:"spot_bid_max_price,omitempty" description:"Max bid price for Azure spot instances. Use -1 to never evict on the basis of price."`
}

// InstancePoolAwsAttributesState holds the AWS-specific attributes of an
// instance pool. They can only be set when the pool is created.
type InstancePoolAwsAttributesState struct {
	Availability        string `json:"availability,omitempty" description:"Availability type used for the pool's instances: ON_DEMAND or SPOT."`
	ZoneID              string `json:"zone_id,omitempty" description:"Availability zone the pool's instances are created in, for example us-west-2a, or auto."`
	InstanceProfileArn  string `json:"instance_profile_arn,omitempty" description:"ARN of the instance profile the pool's instances are launched with."`
	SpotBidPricePercent int    `json:"spot_bid_price_percent,omitempty" description:"Max price for AWS spot instances, as a percentage of the on-demand price."`
}

// InstancePoolGcpAttributesState holds the GCP-specific attributes of an
// instance pool. They can only be set when the pool is created.
type InstancePoolGcpAttributesState struct {
	GcpAvailability string `json:"gcp_availability,omitempty" description:"Availability type used for the pool's instances: ON_DEMAND_GCP, PREEMPTIBLE_GCP or PREEMPTIBLE_WITH_FALLBACK_GCP."`
	ZoneID          string `json:"zone_id,omitempty" description:"Zone the pool's instances are created in."`
	LocalSsdCount   int    `json:"local_ssd_count,omitempty" description:"Number of local SSDs attached to each instance."`
}

// InstancePoolState represents the full state of a Databricks instance pool.
// instance_pool_id is computed on create; instance_pool_name is the
// human-readable identifier used for lookup — both are optional so inputs
// supplying only one of the two pass schema validation.
type InstancePoolState struct {
	dsc.ExistProperty
	AzureAttributes                    *InstancePoolAzureAttributesState `json:"azure_attributes,omitempty" description:"Azure-specific attributes. Can only be set when the pool is created."`
	AwsAttributes                      *InstancePoolAwsAttributesState   `json:"aws_attributes,omitempty" description:"AWS-specific attributes. Can only be set when the pool is created."`
	GcpAttributes                      *InstancePoolGcpAttributesState   `json:"gcp_attributes,omitempty" description:"GCP-specific attributes. Can only be set when the pool is created."`
	IdleInstanceAutoterminationMinutes *int                              `json:"idle_instance_autotermination_minutes,omitempty" description:"Minutes an idle instance in excess of min_idle_instances stays in the pool before it is terminated. 0 terminates excess idle instances immediately. When omitted on create the server default applies."`
	CustomTags                         map[string]string                 `json:"custom_tags,omitempty" description:"Additional tags for the pool's cloud resources."`
	DefaultTags                        map[string]string                 `json:"default_tags,omitempty" dsc:"readOnly" description:"Tags Databricks adds to every pool resource (read-only)."`
	InstancePoolName                   string                            `json:"instance_pool_name,omitempty" description:"Pool name. Must be unique. Length must be between 1 and 100 characters."`
	InstancePoolID                     string                            `json:"instance_pool_id,omitempty" description:"Canonical unique identifier for the pool. Computed on create."`
	NodeTypeID                         string                            `json:"node_type_id,omitempty" description:"Node type of the pool's instances. Required on create; cannot be changed afterwards."`
	State                              string                            `json:"state,omitempty" dsc:"readOnly" description:"Current state of the pool (read-only)."`
	PreloadedSparkVersions             []string                          `json:"preloaded_spark_versions,omitempty" description:"Spark image versions preloaded on the pool's instances. Can only be set when the pool is created."`
	MinIdleInstances                   int                               `json:"min_idle_instances,omitempty" description:"Minimum number of idle instances to keep in the pool. Defaults to 0; an omitted value sets it back to 0."`
	MaxCapacity                        int                               `json:"max_capacity,omitempty" description:"Maximum number of outstanding instances in the pool, used and idle together. If not present on create, the pool size is not capped."`
	EnableElasticDisk                  bool                              `json:"enable_elastic_disk,omitempty" description:"Autoscaling local storage for the pool's instances. Can only be set when the pool is created."`
}

// ExportName names an exported pool after its instance_pool_name, or after
// its instance_pool_id when it has no name.
func (s InstancePoolState) ExportName() string {
	if s.InstancePoolName != "" {
		return s.InstancePoolName
	}
	return s.InstancePoolID
}

func instancePoolConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/InstancePool",
		Version:     resourceVersion(),
		Description: "Manage Databricks instance pools.",
		Tags:        []string{"databricks", "instancepool", "compute"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every pool and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks instance pools.",
			AllowAdditionalProperties: true,
		},
	}
}

// InstancePoolHandler handles InstancePool resource operations. Every
// property is compared literally, so the DSC synthetic test is sufficient —
// no Testable is implemented.
type InstancePoolHandler struct{}

func instancePoolToState(p *instancepools.InstancePoolAndStats) InstancePoolState {
	state := InstancePoolState{
		InstancePoolID:                     deref(p.InstancePoolId),
		InstancePoolName:                   deref(p.InstancePoolName),
		NodeTypeID:                         deref(p.NodeTypeId),
		State:                              string(p.State),
		MinIdleInstances:                   deref(p.MinIdleInstances),
		MaxCapacity:                        deref(p.MaxCapacity),
		IdleInstanceAutoterminationMinutes: p.IdleInstanceAutoterminationMinutes,
		EnableElasticDisk:                  deref(p.EnableElasticDisk),
		CustomTags:                         p.CustomTags,
		DefaultTags:                        p.DefaultTags,
		PreloadedSparkVersions:             p.PreloadedSparkVersions,
	}
	if a := p.AzureAttributes; a != nil {
		state.AzureAttributes = &InstancePoolAzureAttributesState{
			Availability:    string(a.Availability),
			SpotBidMaxPrice: deref(a.SpotBidMaxPrice),
		}
	}
	if a := p.AwsAttributes; a != nil {
		state.AwsAttributes = &InstancePoolAwsAttributesState{
			Availability:        string(a.Availability),
			ZoneID:              deref(a.ZoneId),
			InstanceProfileArn:  deref(a.InstanceProfileArn),
			SpotBidPricePercent: deref(a.SpotBidPricePercent),
		}
	}
	if a := p.GcpAttributes; a != nil {
		state.GcpAttributes = &InstancePoolGcpAttributesState{
			GcpAvailability: string(a.GcpAvailability),
			ZoneID:          deref(a.ZoneId),
			LocalSsdCount:   deref(a.LocalSsdCount),
		}
	}
	state.SetExist(true)
	return state
}

// buildInstancePoolCreateRequest maps the desired state onto the create
// request. Empty values are omitted so the server defaults apply, except
// min_idle_instances, which is always sent (its default is 0 anyway).
func buildInstancePoolCreateRequest(desired *InstancePoolState) instancepools.CreateInstancePoolRequest {
	req := instancepools.CreateInstancePoolRequest{
		InstancePoolName:                   new(desired.InstancePoolName),
		NodeTypeId:                         new(desired.NodeTypeID),
		MinIdleInstances:                   new(desired.MinIdleInstances),
		MaxCapacity:                        optional(desired.MaxCapacity),
		IdleInstanceAutoterminationMinutes: desired.IdleInstanceAutoterminationMinutes,
		EnableElasticDisk:                  optional(desired.EnableElasticDisk),
		CustomTags:                         desired.CustomTags,
		PreloadedSparkVersions:             desired.PreloadedSparkVersions,
	}
	if a := desired.AzureAttributes; a != nil {
		req.AzureAttributes = &instancepools.InstancePoolAzureAttributes{
			Availability:    instancepools.AzureAvailability(a.Availability),
			SpotBidMaxPrice: optional(a.SpotBidMaxPrice),
		}
	}
	if a := desired.AwsAttributes; a != nil {
		req.AwsAttributes = &instancepools.InstancePoolAwsAttributes{
			Availability:        instancepools.AwsAvailability(a.Availability),
			ZoneId:              optional(a.ZoneID),
			InstanceProfileArn:  optional(a.InstanceProfileArn),
			SpotBidPricePercent: optional(a.SpotBidPricePercent),
		}
	}
	if a := desired.GcpAttributes; a != nil {
		req.GcpAttributes = &instancepools.InstancePoolGcpAttributes{
			GcpAvailability: instancepools.GcpAvailability(a.GcpAvailability),
			ZoneId:          optional(a.ZoneID),
			LocalSsdCount:   optional(a.LocalSsdCount),
		}
	}
	return req
}

// buildInstancePoolEditRequest maps a merged state (the result of
// projectInstancePoolUpdate) onto the edit request. The edit endpoint only
// takes the name, the sizing fields and the custom tags; node_type_id is
// required but must equal the pool's current node type. Building the request
// from the projection keeps Set and SetWhatIf in step by construction.
func buildInstancePoolEditRequest(merged *InstancePoolState) instancepools.EditInstancePoolRequest {
	return instancepools.EditInstancePoolRequest{
		InstancePoolId:                     new(merged.InstancePoolID),
		InstancePoolName:                   new(merged.InstancePoolName),
		NodeTypeId:                         new(merged.NodeTypeID),
		MinIdleInstances:                   new(merged.MinIdleInstances),
		MaxCapacity:                        optional(merged.MaxCapacity),
		IdleInstanceAutoterminationMinutes: merged.IdleInstanceAutoterminationMinutes,
		CustomTags:                         merged.CustomTags,
	}
}

// projectInstancePoolCreate returns the state Set's create path would
// produce. The server-computed fields (instance_pool_id, state, default_tags)
// stay empty.
func projectInstancePoolCreate(desired *InstancePoolState) InstancePoolState {
	projected := *desired
	projected.InstancePoolID = ""
	projected.State = ""
	projected.DefaultTags = nil
	projected.SetExist(true)
	return projected
}

// projectInstancePoolUpdate returns the state Set's edit path would produce.
// It starts from the current pool, which keeps the id, the read-only fields
// and everything that can only be set on create (node type, cloud attributes,
// preloaded versions, elastic disk). Of the editable fields the name,
// max_capacity, idle_instance_autotermination_minutes and custom_tags follow
// desired when it sets them and keep the current value otherwise;
// min_idle_instances always comes from desired.
func projectInstancePoolUpdate(desired, current *InstancePoolState) InstancePoolState {
	projected := *current
	if desired.InstancePoolName != "" {
		projected.InstancePoolName = desired.InstancePoolName
	}
	projected.MinIdleInstances = desired.MinIdleInstances
	if desired.MaxCapacity != 0 {
		projected.MaxCapacity = desired.MaxCapacity
	}
	if desired.IdleInstanceAutoterminationMinutes != nil {
		projected.IdleInstanceAutoterminationMinutes = new(*desired.IdleInstanceAutoterminationMinutes)
	}
	if len(desired.CustomTags) > 0 {
		projected.CustomTags = maps.Clone(desired.CustomTags)
	}
	projected.SetExist(true)
	return projected
}

// findInstancePoolByName returns the pool with the given name, nil when none
// exists, or an error when the name is ambiguous.
func findInstancePoolByName(ctx context.Context, w *instancepools.Client, name string) (*instancepools.InstancePoolAndStats, error) {
	resp, err := w.ListInstancePools(ctx, instancepools.ListInstancePoolsRequest{})
	if err != nil {
		return nil, err
	}
	var match *instancepools.InstancePoolAndStats
	for i := range resp.InstancePools {
		if deref(resp.InstancePools[i].InstancePoolName) != name {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("there are multiple instance pools named %q", name)
		}
		match = &resp.InstancePools[i]
	}
	return match, nil
}

// instancePoolDeleted reports whether the pool is in the DELETED state, which
// the API can still return for a short while after a delete.
func instancePoolDeleted(p *instancepools.InstancePoolAndStats) bool {
	return p.State == instancepools.InstancePoolState_Deleted
}

func (h *InstancePoolHandler) Get(ctx context.Context, in InstancePoolState) (InstancePoolState, error) {
	if err := requireAtLeastOne("instance_pool_id or instance_pool_name", in.InstancePoolID, in.InstancePoolName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, instancepools.NewClient)
	if err != nil {
		return in, err
	}

	if in.InstancePoolID != "" {
		logDebugf(MsgLookup, "InstancePool", "instance_pool_id="+in.InstancePoolID)
		notFound := func() (InstancePoolState, error) {
			logInfof(MsgNotFound, "InstancePool", "instance_pool_id="+in.InstancePoolID)
			return dsc.NotFound(InstancePoolState{InstancePoolID: in.InstancePoolID, InstancePoolName: in.InstancePoolName},
				"InstancePool", "instance_pool_id="+in.InstancePoolID)
		}
		resp, err := w.GetInstancePool(ctx, instancepools.GetInstancePoolRequest{InstancePoolId: new(in.InstancePoolID)})
		if err != nil {
			// Only the API saying that the pool does not exist means absence;
			// any other failure says nothing about the pool.
			if isNotFound(err) {
				return notFound()
			}
			return in, fmt.Errorf("failed to get instance pool by instance_pool_id=%s: %w", in.InstancePoolID, err)
		}
		pool := instancepools.InstancePoolAndStats(*resp)
		if instancePoolDeleted(&pool) {
			return notFound()
		}
		return instancePoolToState(&pool), nil
	}

	logDebugf(MsgLookup, "InstancePool", "instance_pool_name="+in.InstancePoolName)
	p, err := findInstancePoolByName(ctx, w, in.InstancePoolName)
	if err != nil {
		// A failed listing or an ambiguous name is an error, not absence.
		return in, fmt.Errorf("failed to look up instance pool by instance_pool_name=%s: %w", in.InstancePoolName, err)
	}
	if p == nil || instancePoolDeleted(p) {
		logInfof(MsgNotFound, "InstancePool", "instance_pool_name="+in.InstancePoolName)
		return dsc.NotFound(InstancePoolState{InstancePoolName: in.InstancePoolName}, "InstancePool", "instance_pool_name="+in.InstancePoolName)
	}
	return instancePoolToState(p), nil
}

// validateInstancePoolCreate checks the fields the create endpoint requires.
func validateInstancePoolCreate(desired *InstancePoolState) error {
	return requireFields(
		field{"instance_pool_name", desired.InstancePoolName},
		field{"node_type_id", desired.NodeTypeID},
	)
}

func (h *InstancePoolHandler) Set(ctx context.Context, desired InstancePoolState) (InstancePoolState, error) {
	if err := requireAtLeastOne("instance_pool_id or instance_pool_name", desired.InstancePoolID, desired.InstancePoolName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, instancepools.NewClient)
	if err != nil {
		return desired, err
	}

	poolID := current.InstancePoolID
	if current.ShouldExist() {
		logInfof(MsgUpdate, "InstancePool", "instance_pool_id="+poolID)
		merged := projectInstancePoolUpdate(&desired, &current)
		if _, err := w.EditInstancePool(ctx, buildInstancePoolEditRequest(&merged)); err != nil {
			return desired, fmt.Errorf("failed to update instance pool: %w", err)
		}
	} else {
		if err := validateInstancePoolCreate(&desired); err != nil {
			return desired, err
		}
		logInfof(MsgCreate, "InstancePool", "instance_pool_name="+desired.InstancePoolName)
		resp, err := w.CreateInstancePool(ctx, buildInstancePoolCreateRequest(&desired))
		if err != nil {
			return desired, fmt.Errorf("failed to create instance pool: %w", err)
		}
		poolID = deref(resp.InstancePoolId)
	}

	// Re-fetch by ID (direct GET) so a rename in the same call is followed.
	return h.Get(ctx, InstancePoolState{InstancePoolID: poolID, InstancePoolName: desired.InstancePoolName})
}

// SetWhatIf predicts the state Set would produce without touching the pool.
func (h *InstancePoolHandler) SetWhatIf(ctx context.Context, desired InstancePoolState) (InstancePoolState, error) {
	if err := requireAtLeastOne("instance_pool_id or instance_pool_name", desired.InstancePoolID, desired.InstancePoolName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "InstancePool", "instance_pool_id="+current.InstancePoolID)
		return projectInstancePoolUpdate(&desired, &current), nil
	}

	if err := validateInstancePoolCreate(&desired); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "InstancePool", "instance_pool_name="+desired.InstancePoolName)
	return projectInstancePoolCreate(&desired), nil
}

// instancePoolInputKey identifies the pool an input refers to in messages.
func instancePoolInputKey(in *InstancePoolState) string {
	if in.InstancePoolID != "" {
		return "instance_pool_id=" + in.InstancePoolID
	}
	return "instance_pool_name=" + in.InstancePoolName
}

func (h *InstancePoolHandler) Delete(ctx context.Context, in InstancePoolState) error {
	if err := requireAtLeastOne("instance_pool_id or instance_pool_name", in.InstancePoolID, in.InstancePoolName); err != nil {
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

	w, err := workspaceClient(ctx, instancepools.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "InstancePool", "instance_pool_id="+current.InstancePoolID)
	_, err = w.DeleteInstancePool(ctx, instancepools.DeleteInstancePoolRequest{InstancePoolId: new(current.InstancePoolID)})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the pool.
func (h *InstancePoolHandler) DeleteWhatIf(ctx context.Context, in InstancePoolState) ([]string, error) {
	if err := requireAtLeastOne("instance_pool_id or instance_pool_name", in.InstancePoolID, in.InstancePoolName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "InstancePool", instancePoolInputKey(&in)), nil
	}
	return whatIfDelete(true, "InstancePool", "instance_pool_id="+current.InstancePoolID), nil
}

func (h *InstancePoolHandler) Export(ctx context.Context, _ InstancePoolState) ([]InstancePoolState, error) {
	w, err := workspaceClient(ctx, instancepools.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "InstancePool")
	resp, err := w.ListInstancePools(ctx, instancepools.ListInstancePoolsRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list instance pools: %w", err)
	}

	var all []InstancePoolState
	for i := range resp.InstancePools {
		if instancePoolDeleted(&resp.InstancePools[i]) {
			continue
		}
		all = append(all, instancePoolToState(&resp.InstancePools[i]))
	}
	slices.SortFunc(all, func(a, b InstancePoolState) int {
		if a.InstancePoolName < b.InstancePoolName {
			return -1
		}
		if a.InstancePoolName > b.InstancePoolName {
			return 1
		}
		return 0
	})
	return all, nil
}
