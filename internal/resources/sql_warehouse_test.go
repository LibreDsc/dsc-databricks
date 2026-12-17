package resources

import (
	"testing"

	"github.com/databricks/sdk-go/warehouses/v1"
)

func TestBuildCreateWarehouseRequest(t *testing.T) {
	input := &SqlWarehouseState{
		Name:                    "wh",
		ClusterSize:             "2X-Small",
		AutoStopMins:            15,
		MinNumClusters:          1,
		MaxNumClusters:          2,
		EnablePhoton:            true,
		EnableServerlessCompute: true,
		SpotInstancePolicy:      "COST_OPTIMIZED",
		WarehouseType:           "PRO",
		Channel:                 "CHANNEL_NAME_CURRENT",
	}

	req := buildCreateWarehouseRequest(input)

	if deref(req.Name) != "wh" || deref(req.ClusterSize) != "2X-Small" {
		t.Errorf("identity fields not mapped: %+v", req)
	}
	if req.SpotInstancePolicy != warehouses.EndpointSpotInstancePolicy("COST_OPTIMIZED") {
		t.Errorf("SpotInstancePolicy = %q", req.SpotInstancePolicy)
	}
	if req.WarehouseType != warehouses.WarehouseType("PRO") {
		t.Errorf("WarehouseType = %q", req.WarehouseType)
	}
	if req.Channel == nil || req.Channel.Name != warehouses.ChannelName("CHANNEL_NAME_CURRENT") {
		t.Errorf("Channel = %+v", req.Channel)
	}
	if deref(req.AutoStopMins) != 15 || deref(req.MinNumClusters) != 1 || deref(req.MaxNumClusters) != 2 {
		t.Errorf("numeric fields not mapped: %+v", req)
	}
	if !deref(req.EnablePhoton) || !deref(req.EnableServerlessCompute) {
		t.Errorf("boolean fields not mapped: %+v", req)
	}
}

func TestBuildCreateWarehouseRequestZeroAutoStop(t *testing.T) {
	req := buildCreateWarehouseRequest(&SqlWarehouseState{Name: "wh", AutoStopMins: 0})

	// auto_stop_mins=0 disables auto-stop and must be sent explicitly.
	if req.AutoStopMins == nil || *req.AutoStopMins != 0 {
		t.Errorf("AutoStopMins = %v, want explicit 0", req.AutoStopMins)
	}
	if req.Channel != nil {
		t.Errorf("Channel should be nil when unset")
	}
	// Unset optional fields stay nil so the SDK omits them.
	if req.EnablePhoton != nil || req.MinNumClusters != nil || req.ClusterSize != nil {
		t.Errorf("unset fields must be omitted: %+v", req)
	}
}

func TestBuildEditWarehouseRequest(t *testing.T) {
	input := &SqlWarehouseState{
		ClusterSize:  "Small",
		AutoStopMins: 20,
	}

	req := buildEditWarehouseRequest("wh-1", input, "kept-name")

	if deref(req.Id) != "wh-1" {
		t.Errorf("Id = %v, want wh-1", req.Id)
	}
	if deref(req.Name) != "kept-name" {
		t.Errorf("Name = %v, want kept-name (fallback)", req.Name)
	}
	if deref(req.ClusterSize) != "Small" {
		t.Errorf("ClusterSize = %v", req.ClusterSize)
	}
	if deref(req.AutoStopMins) != 20 {
		t.Errorf("AutoStopMins = %v, want 20", req.AutoStopMins)
	}
}

func TestWarehouseResponseToState(t *testing.T) {
	resp := &warehouses.GetWarehouseResponse{
		Id:          new("wh-1"),
		Name:        new("wh"),
		ClusterSize: new("Small"),
		State:       warehouses.EndpointState_Running,
		NumClusters: new(1),
		Channel:     &warehouses.Channel{Name: warehouses.ChannelName_ChannelNameCurrent},
	}

	state := warehouseResponseToState(resp)

	if state.ID != "wh-1" || state.Name != "wh" {
		t.Errorf("identity fields not mapped: %+v", state)
	}
	if state.State != "RUNNING" || state.NumClusters != 1 {
		t.Errorf("read-only fields not mapped: %+v", state)
	}
	if state.Channel != "CHANNEL_NAME_CURRENT" {
		t.Errorf("Channel = %q", state.Channel)
	}
	if state.Exist == nil || !*state.Exist {
		t.Errorf("_exist must be explicitly true on found instances")
	}
}

func TestEndpointInfoToState(t *testing.T) {
	info := &warehouses.EndpointInfo{
		Id:    new("wh-2"),
		Name:  new("listed"),
		State: warehouses.EndpointState_Stopped,
	}

	state := endpointInfoToState(info)

	if state.ID != "wh-2" || state.Name != "listed" || state.State != "STOPPED" {
		t.Errorf("list entry not mapped: %+v", state)
	}
	if state.Channel != "" {
		t.Errorf("Channel = %q, want empty when unset", state.Channel)
	}
	if state.Exist == nil || !*state.Exist {
		t.Errorf("_exist must be explicitly true on found instances")
	}
}
