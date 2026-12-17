package resources

import (
	"testing"

	"github.com/databricks/sdk-go/clusters/v2"
)

func TestBuildCreateRequestFixedSize(t *testing.T) {
	input := &ClusterState{
		ClusterName:            "test",
		SparkVersion:           "15.4.x-scala2.12",
		NodeTypeID:             "Standard_D4ds_v5",
		NumWorkers:             2,
		AutoterminationMinutes: 30,
		DataSecurityMode:       "SINGLE_USER",
		RuntimeEngine:          "PHOTON",
		SparkConf:              map[string]string{"spark.speculation": "true"},
	}

	req := buildCreateRequest(input)

	if deref(req.ClusterName) != "test" || deref(req.SparkVersion) != "15.4.x-scala2.12" {
		t.Errorf("identity fields not mapped: %+v", req)
	}
	size, ok := req.Size.(*clusters.CreateClusterRequest_Size_NumWorkers)
	if !ok {
		t.Fatalf("Size = %T, want fixed num_workers", req.Size)
	}
	if size.NumWorkers != 2 {
		t.Errorf("NumWorkers = %d, want 2", size.NumWorkers)
	}
	if deref(req.AutoterminationMinutes) != 30 {
		t.Errorf("AutoterminationMinutes = %v, want 30", req.AutoterminationMinutes)
	}
	if req.DataSecurityMode != clusters.DataSecurityMode("SINGLE_USER") {
		t.Errorf("DataSecurityMode = %q", req.DataSecurityMode)
	}
	if req.RuntimeEngine != clusters.RuntimeEngine("PHOTON") {
		t.Errorf("RuntimeEngine = %q", req.RuntimeEngine)
	}
	if req.SparkConf["spark.speculation"] != "true" {
		t.Errorf("SparkConf not mapped")
	}
}

func TestBuildCreateRequestAutoscale(t *testing.T) {
	input := &ClusterState{
		ClusterName:         "test",
		SparkVersion:        "15.4.x-scala2.12",
		AutoscaleMinWorkers: 1,
		AutoscaleMaxWorkers: 4,
	}

	req := buildCreateRequest(input)

	size, ok := req.Size.(*clusters.CreateClusterRequest_Size_Autoscale)
	if !ok {
		t.Fatalf("Size = %T, want autoscale", req.Size)
	}
	if deref(size.Autoscale.MinWorkers) != 1 || deref(size.Autoscale.MaxWorkers) != 4 {
		t.Errorf("Autoscale = %+v, want min=1 max=4", size.Autoscale)
	}
}

func TestBuildCreateRequestSingleNodeSendsZeroWorkers(t *testing.T) {
	req := buildCreateRequest(&ClusterState{ClusterName: "test", SparkVersion: "15.4.x-scala2.12"})

	// num_workers=0 (single node) must be sent explicitly, not omitted.
	size, ok := req.Size.(*clusters.CreateClusterRequest_Size_NumWorkers)
	if !ok {
		t.Fatalf("Size = %T, want fixed num_workers", req.Size)
	}
	if size.NumWorkers != 0 {
		t.Errorf("NumWorkers = %d, want 0", size.NumWorkers)
	}
}

func TestBuildCreateRequestNextGenCompute(t *testing.T) {
	input := &ClusterState{
		ClusterName:       "test",
		SparkVersion:      "19.x-scala2.13",
		NodeTypeID:        "Standard_D4ds_v5",
		Kind:              "CLASSIC_PREVIEW",
		IsSingleNode:      true,
		AzureAvailability: "SPOT_WITH_FALLBACK_AZURE",
	}

	req := buildCreateRequest(input)

	if req.Kind != clusters.ComputeKind("CLASSIC_PREVIEW") {
		t.Errorf("Kind = %q, want CLASSIC_PREVIEW", req.Kind)
	}
	if !deref(req.IsSingleNode) {
		t.Error("IsSingleNode not mapped")
	}
	if req.AzureAttributes == nil {
		t.Fatal("AzureAttributes is nil, want availability set")
	}
	if req.AzureAttributes.Availability != clusters.AzureAvailability("SPOT_WITH_FALLBACK_AZURE") {
		t.Errorf("Availability = %q, want SPOT_WITH_FALLBACK_AZURE", req.AzureAttributes.Availability)
	}
}

func TestBuildCreateRequestOmitsUnsetNextGenCompute(t *testing.T) {
	req := buildCreateRequest(&ClusterState{ClusterName: "test", SparkVersion: "15.4.x-scala2.12"})

	if req.Kind != "" {
		t.Errorf("Kind = %q, want empty when unset", req.Kind)
	}
	if req.AzureAttributes != nil {
		t.Errorf("AzureAttributes = %+v, want nil when azure_availability unset", req.AzureAttributes)
	}
	// Unset booleans stay nil so the SDK omits them from the request body.
	if req.IsSingleNode != nil || req.EnableElasticDisk != nil {
		t.Errorf("unset booleans must be omitted: is_single_node=%v enable_elastic_disk=%v", req.IsSingleNode, req.EnableElasticDisk)
	}
}

func TestBuildEditRequestUsesEffectiveValues(t *testing.T) {
	input := &ClusterState{
		NodeTypeID:        "Standard_D4ds_v5",
		NumWorkers:        3,
		Kind:              "CLASSIC_PREVIEW",
		AzureAvailability: "ON_DEMAND_AZURE",
	}

	req := buildEditRequest("cluster-1", input, "existing-name", "14.3.x-scala2.12")

	if req.Kind != clusters.ComputeKind("CLASSIC_PREVIEW") {
		t.Errorf("Kind = %q, want CLASSIC_PREVIEW", req.Kind)
	}
	if req.AzureAttributes == nil || req.AzureAttributes.Availability != clusters.AzureAvailability("ON_DEMAND_AZURE") {
		t.Errorf("AzureAttributes = %+v, want ON_DEMAND_AZURE availability", req.AzureAttributes)
	}

	if deref(req.ClusterId) != "cluster-1" {
		t.Errorf("ClusterId = %v, want cluster-1", req.ClusterId)
	}
	if deref(req.ClusterName) != "existing-name" {
		t.Errorf("ClusterName = %v, want existing-name (fallback)", req.ClusterName)
	}
	if deref(req.SparkVersion) != "14.3.x-scala2.12" {
		t.Errorf("SparkVersion = %v, want fallback value", req.SparkVersion)
	}
	size, ok := req.Size.(*clusters.EditClusterRequest_Size_NumWorkers)
	if !ok {
		t.Fatalf("Size = %T, want fixed num_workers", req.Size)
	}
	if size.NumWorkers != 3 {
		t.Errorf("NumWorkers = %d, want 3", size.NumWorkers)
	}
}

func TestClusterToState(t *testing.T) {
	details := &clusters.ClusterInfo{
		ClusterId:    new("abc"),
		ClusterName:  new("test"),
		SparkVersion: new("15.4.x-scala2.12"),
		State:        clusters.ClusterState_ClusterState_Running,
		Size: &clusters.ClusterInfo_Size_Autoscale{Autoscale: clusters.AutoScale{
			MinWorkers: new(2),
			MaxWorkers: new(8),
		}},
		Kind:            clusters.ComputeKind("CLASSIC_PREVIEW"),
		IsSingleNode:    new(true),
		AzureAttributes: &clusters.AzureAttributes{Availability: clusters.AzureAvailability("SPOT_WITH_FALLBACK_AZURE")},
	}

	state := clusterToState(details)

	if state.Kind != "CLASSIC_PREVIEW" || !state.IsSingleNode {
		t.Errorf("next-gen compute fields not mapped: %+v", state)
	}
	if state.AzureAvailability != "SPOT_WITH_FALLBACK_AZURE" {
		t.Errorf("AzureAvailability = %q, want SPOT_WITH_FALLBACK_AZURE", state.AzureAvailability)
	}

	if state.ClusterID != "abc" || state.ClusterName != "test" {
		t.Errorf("identity fields not mapped: %+v", state)
	}
	if state.State != "RUNNING" {
		t.Errorf("State = %q, want RUNNING", state.State)
	}
	if state.AutoscaleMinWorkers != 2 || state.AutoscaleMaxWorkers != 8 {
		t.Errorf("autoscale not mapped: %+v", state)
	}
	if state.Exist == nil || !*state.Exist {
		t.Errorf("_exist must be explicitly true on found instances")
	}
}

func TestClusterToStateFixedSize(t *testing.T) {
	state := clusterToState(&clusters.ClusterInfo{
		ClusterId: new("abc"),
		Size:      &clusters.ClusterInfo_Size_NumWorkers{NumWorkers: 3},
	})

	if state.NumWorkers != 3 {
		t.Errorf("NumWorkers = %d, want 3", state.NumWorkers)
	}
	if state.AutoscaleMinWorkers != 0 || state.AutoscaleMaxWorkers != 0 {
		t.Errorf("autoscale must stay zero for fixed-size clusters: %+v", state)
	}
}
