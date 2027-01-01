package resources

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/instancepools/v2"
)

func TestInstancePoolToState(t *testing.T) {
	pool := instancepools.InstancePoolAndStats{
		InstancePoolId:                     new("pool-1"),
		InstancePoolName:                   new("shared"),
		NodeTypeId:                         new("Standard_D4ds_v5"),
		State:                              instancepools.InstancePoolState_Active,
		MinIdleInstances:                   new(1),
		MaxCapacity:                        new(10),
		IdleInstanceAutoterminationMinutes: new(0),
		EnableElasticDisk:                  new(true),
		CustomTags:                         map[string]string{"team": "data"},
		DefaultTags:                        map[string]string{"Vendor": "Databricks"},
		PreloadedSparkVersions:             []string{"15.4.x-scala2.12"},
		AzureAttributes: &instancepools.InstancePoolAzureAttributes{
			Availability:    instancepools.AzureAvailability_SpotAzure,
			SpotBidMaxPrice: new(-1.0),
		},
		AwsAttributes: &instancepools.InstancePoolAwsAttributes{
			Availability:        instancepools.AwsAvailability_Spot,
			ZoneId:              new("us-west-2a"),
			SpotBidPricePercent: new(80),
		},
		GcpAttributes: &instancepools.InstancePoolGcpAttributes{
			GcpAvailability: instancepools.GcpAvailability_OnDemandGcp,
			LocalSsdCount:   new(2),
		},
	}

	state := instancePoolToState(&pool)

	assertExistTrue(t, state.Exist)
	if state.InstancePoolID != "pool-1" || state.InstancePoolName != "shared" || state.NodeTypeID != "Standard_D4ds_v5" {
		t.Errorf("identity fields not mapped: %+v", state)
	}
	if state.State != "ACTIVE" || state.MinIdleInstances != 1 || state.MaxCapacity != 10 || !state.EnableElasticDisk {
		t.Errorf("scalar fields not mapped: %+v", state)
	}
	if state.IdleInstanceAutoterminationMinutes == nil || *state.IdleInstanceAutoterminationMinutes != 0 {
		t.Errorf("idle_instance_autotermination_minutes zero must survive as a non-nil pointer")
	}
	if state.CustomTags["team"] != "data" || state.DefaultTags["Vendor"] != "Databricks" {
		t.Errorf("tags not mapped: %+v", state)
	}
	if !reflect.DeepEqual(state.PreloadedSparkVersions, []string{"15.4.x-scala2.12"}) {
		t.Errorf("preloaded_spark_versions = %v", state.PreloadedSparkVersions)
	}
	if state.AzureAttributes == nil || state.AzureAttributes.Availability != "SPOT_AZURE" || state.AzureAttributes.SpotBidMaxPrice != -1 {
		t.Errorf("azure_attributes = %+v", state.AzureAttributes)
	}
	if state.AwsAttributes == nil || state.AwsAttributes.ZoneID != "us-west-2a" || state.AwsAttributes.SpotBidPricePercent != 80 {
		t.Errorf("aws_attributes = %+v", state.AwsAttributes)
	}
	if state.GcpAttributes == nil || state.GcpAttributes.GcpAvailability != "ON_DEMAND_GCP" || state.GcpAttributes.LocalSsdCount != 2 {
		t.Errorf("gcp_attributes = %+v", state.GcpAttributes)
	}

	t.Run("absent cloud attributes stay nil", func(t *testing.T) {
		state := instancePoolToState(&instancepools.InstancePoolAndStats{InstancePoolId: new("pool-2")})
		if state.AzureAttributes != nil || state.AwsAttributes != nil || state.GcpAttributes != nil {
			t.Errorf("cloud attributes must stay nil: %+v", state)
		}
		if state.IdleInstanceAutoterminationMinutes != nil {
			t.Errorf("idle_instance_autotermination_minutes must stay nil when the API omits it")
		}
	})
}

func TestBuildInstancePoolCreateRequest(t *testing.T) {
	t.Run("minimal state omits optional fields", func(t *testing.T) {
		desired := InstancePoolState{InstancePoolName: "p", NodeTypeID: "n"}
		req := buildInstancePoolCreateRequest(&desired)

		if deref(req.InstancePoolName) != "p" || deref(req.NodeTypeId) != "n" {
			t.Errorf("required fields not mapped: %+v", req)
		}
		if req.MinIdleInstances == nil || *req.MinIdleInstances != 0 {
			t.Errorf("min_idle_instances must always be sent, got %v", req.MinIdleInstances)
		}
		if req.MaxCapacity != nil || req.IdleInstanceAutoterminationMinutes != nil || req.EnableElasticDisk != nil {
			t.Errorf("zero optional fields must be omitted: %+v", req)
		}
		if req.AzureAttributes != nil || req.AwsAttributes != nil || req.GcpAttributes != nil {
			t.Errorf("absent cloud attributes must be omitted: %+v", req)
		}
	})

	t.Run("full state", func(t *testing.T) {
		desired := InstancePoolState{
			InstancePoolName:                   "p",
			NodeTypeID:                         "n",
			MinIdleInstances:                   2,
			MaxCapacity:                        8,
			IdleInstanceAutoterminationMinutes: new(0),
			EnableElasticDisk:                  true,
			CustomTags:                         map[string]string{"k": "v"},
			PreloadedSparkVersions:             []string{"15.4.x-scala2.12"},
			AzureAttributes:                    &InstancePoolAzureAttributesState{Availability: "ON_DEMAND_AZURE"},
			AwsAttributes:                      &InstancePoolAwsAttributesState{Availability: "SPOT", ZoneID: "auto", SpotBidPricePercent: 90, InstanceProfileArn: "arn"},
			GcpAttributes:                      &InstancePoolGcpAttributesState{GcpAvailability: "PREEMPTIBLE_GCP", ZoneID: "z", LocalSsdCount: 1},
		}
		req := buildInstancePoolCreateRequest(&desired)

		if deref(req.MinIdleInstances) != 2 || deref(req.MaxCapacity) != 8 || !deref(req.EnableElasticDisk) {
			t.Errorf("sizing fields not mapped: %+v", req)
		}
		if req.IdleInstanceAutoterminationMinutes == nil || *req.IdleInstanceAutoterminationMinutes != 0 {
			t.Errorf("an explicit 0 for idle_instance_autotermination_minutes must be sent")
		}
		if req.CustomTags["k"] != "v" || len(req.PreloadedSparkVersions) != 1 {
			t.Errorf("tags or preloaded versions not mapped: %+v", req)
		}
		if req.AzureAttributes.Availability != instancepools.AzureAvailability_OnDemandAzure || req.AzureAttributes.SpotBidMaxPrice != nil {
			t.Errorf("azure_attributes = %+v", req.AzureAttributes)
		}
		if req.AwsAttributes.Availability != instancepools.AwsAvailability_Spot || deref(req.AwsAttributes.ZoneId) != "auto" ||
			deref(req.AwsAttributes.SpotBidPricePercent) != 90 || deref(req.AwsAttributes.InstanceProfileArn) != "arn" {
			t.Errorf("aws_attributes = %+v", req.AwsAttributes)
		}
		if req.GcpAttributes.GcpAvailability != instancepools.GcpAvailability_PreemptibleGcp || deref(req.GcpAttributes.ZoneId) != "z" ||
			deref(req.GcpAttributes.LocalSsdCount) != 1 {
			t.Errorf("gcp_attributes = %+v", req.GcpAttributes)
		}
	})
}

func TestBuildInstancePoolEditRequest(t *testing.T) {
	merged := InstancePoolState{
		InstancePoolID:                     "pool-1",
		InstancePoolName:                   "p",
		NodeTypeID:                         "n",
		MinIdleInstances:                   0,
		MaxCapacity:                        0,
		IdleInstanceAutoterminationMinutes: new(15),
		CustomTags:                         map[string]string{"k": "v"},
	}
	req := buildInstancePoolEditRequest(&merged)

	if deref(req.InstancePoolId) != "pool-1" || deref(req.InstancePoolName) != "p" || deref(req.NodeTypeId) != "n" {
		t.Errorf("required edit fields not mapped: %+v", req)
	}
	if req.MinIdleInstances == nil || *req.MinIdleInstances != 0 {
		t.Errorf("min_idle_instances 0 must be sent explicitly")
	}
	if req.MaxCapacity != nil {
		t.Errorf("an uncapped pool must not send max_capacity")
	}
	if deref(req.IdleInstanceAutoterminationMinutes) != 15 || req.CustomTags["k"] != "v" {
		t.Errorf("idle timeout or tags not mapped: %+v", req)
	}
	// Create-only fields have no place in the edit request.
	if req.EnableElasticDisk != nil || req.AzureAttributes != nil || req.PreloadedSparkVersions != nil {
		t.Errorf("create-only fields must not be sent on edit: %+v", req)
	}
}

func TestProjectInstancePoolCreate(t *testing.T) {
	desired := InstancePoolState{
		InstancePoolID:   "ignored",
		InstancePoolName: "p",
		NodeTypeID:       "n",
		State:            "ACTIVE",
		DefaultTags:      map[string]string{"Vendor": "Databricks"},
		MaxCapacity:      5,
	}

	projected := projectInstancePoolCreate(&desired)

	if projected.InstancePoolID != "" || projected.State != "" || projected.DefaultTags != nil {
		t.Errorf("server-computed fields must stay empty on create: %+v", projected)
	}
	if projected.InstancePoolName != "p" || projected.NodeTypeID != "n" || projected.MaxCapacity != 5 {
		t.Errorf("desired fields not carried: %+v", projected)
	}
	assertExistTrue(t, projected.Exist)
	if desired.Exist != nil {
		t.Errorf("projection must not mutate desired")
	}
}

func TestProjectInstancePoolUpdate(t *testing.T) {
	current := InstancePoolState{
		InstancePoolID:                     "pool-1",
		InstancePoolName:                   "old",
		NodeTypeID:                         "n",
		State:                              "ACTIVE",
		DefaultTags:                        map[string]string{"Vendor": "Databricks"},
		CustomTags:                         map[string]string{"team": "data"},
		PreloadedSparkVersions:             []string{"15.4.x-scala2.12"},
		AzureAttributes:                    &InstancePoolAzureAttributesState{Availability: "ON_DEMAND_AZURE"},
		MinIdleInstances:                   2,
		MaxCapacity:                        10,
		IdleInstanceAutoterminationMinutes: new(30),
		EnableElasticDisk:                  true,
	}

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		desired := InstancePoolState{InstancePoolID: "pool-1", MinIdleInstances: 2}
		projected := projectInstancePoolUpdate(&desired, &current)

		if projected.InstancePoolName != "old" || projected.MaxCapacity != 10 || projected.CustomTags["team"] != "data" {
			t.Errorf("fallback to current failed: %+v", projected)
		}
		if deref(projected.IdleInstanceAutoterminationMinutes) != 30 {
			t.Errorf("idle timeout must carry over when not given")
		}
		if projected.State != "ACTIVE" || projected.DefaultTags["Vendor"] != "Databricks" || projected.InstancePoolID != "pool-1" {
			t.Errorf("read-only fields must carry over: %+v", projected)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("non-zero desired fields win", func(t *testing.T) {
		desired := InstancePoolState{
			InstancePoolID:                     "pool-1",
			InstancePoolName:                   "new",
			MinIdleInstances:                   1,
			MaxCapacity:                        20,
			IdleInstanceAutoterminationMinutes: new(0),
			CustomTags:                         map[string]string{"env": "dev"},
		}
		projected := projectInstancePoolUpdate(&desired, &current)

		if projected.InstancePoolName != "new" || projected.MinIdleInstances != 1 || projected.MaxCapacity != 20 {
			t.Errorf("desired overlay failed: %+v", projected)
		}
		if projected.IdleInstanceAutoterminationMinutes == nil || *projected.IdleInstanceAutoterminationMinutes != 0 {
			t.Errorf("an explicit 0 idle timeout must win over the current value")
		}
		if !reflect.DeepEqual(projected.CustomTags, map[string]string{"env": "dev"}) {
			t.Errorf("custom_tags = %v, want the desired tags only", projected.CustomTags)
		}
	})

	t.Run("min_idle_instances zero is force-applied", func(t *testing.T) {
		desired := InstancePoolState{InstancePoolID: "pool-1"}
		projected := projectInstancePoolUpdate(&desired, &current)
		if projected.MinIdleInstances != 0 {
			t.Errorf("MinIdleInstances = %d, want 0 (always sent by the edit request)", projected.MinIdleInstances)
		}
	})

	t.Run("create-only fields never change", func(t *testing.T) {
		desired := InstancePoolState{
			InstancePoolID:         "pool-1",
			NodeTypeID:             "other",
			PreloadedSparkVersions: []string{"16.4.x-scala2.12"},
			AzureAttributes:        &InstancePoolAzureAttributesState{Availability: "SPOT_AZURE"},
		}
		projected := projectInstancePoolUpdate(&desired, &current)

		if projected.NodeTypeID != "n" || !projected.EnableElasticDisk {
			t.Errorf("node type and elastic disk must stay as they are: %+v", projected)
		}
		if !reflect.DeepEqual(projected.PreloadedSparkVersions, []string{"15.4.x-scala2.12"}) ||
			projected.AzureAttributes.Availability != "ON_DEMAND_AZURE" {
			t.Errorf("create-only collections must stay as they are: %+v", projected)
		}
	})

	t.Run("projection does not alias desired or mutate current", func(t *testing.T) {
		desired := InstancePoolState{
			InstancePoolID:                     "pool-1",
			IdleInstanceAutoterminationMinutes: new(5),
			CustomTags:                         map[string]string{"env": "dev"},
		}
		projected := projectInstancePoolUpdate(&desired, &current)
		*projected.IdleInstanceAutoterminationMinutes = 99
		projected.CustomTags["env"] = "changed"

		if *desired.IdleInstanceAutoterminationMinutes != 5 || desired.CustomTags["env"] != "dev" {
			t.Errorf("projection aliases desired: %+v", desired)
		}
		if *current.IdleInstanceAutoterminationMinutes != 30 || current.InstancePoolName != "old" {
			t.Errorf("projection mutated current: %+v", current)
		}
	})

	t.Run("edit request built from the projection resends the current node type", func(t *testing.T) {
		desired := InstancePoolState{InstancePoolName: "old", MaxCapacity: 12}
		merged := projectInstancePoolUpdate(&desired, &current)
		req := buildInstancePoolEditRequest(&merged)
		if deref(req.NodeTypeId) != "n" || deref(req.InstancePoolId) != "pool-1" || deref(req.MaxCapacity) != 12 {
			t.Errorf("edit request = %+v", req)
		}
	})
}

func TestValidateInstancePoolCreate(t *testing.T) {
	tests := []struct {
		name    string
		state   InstancePoolState
		wantErr bool
	}{
		{name: "name and node type", state: InstancePoolState{InstancePoolName: "p", NodeTypeID: "n"}},
		{name: "missing node type", state: InstancePoolState{InstancePoolName: "p"}, wantErr: true},
		{name: "missing name", state: InstancePoolState{NodeTypeID: "n"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateInstancePoolCreate(&tt.state)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil {
				return
			}
			var exitErr *dsc.ExitCodeError
			if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Errorf("err = %v, want an invalid-input exit code error", err)
			}
		})
	}
}

func TestInstancePoolDeleted(t *testing.T) {
	if !instancePoolDeleted(&instancepools.InstancePoolAndStats{State: instancepools.InstancePoolState_Deleted}) {
		t.Errorf("a DELETED pool must count as deleted")
	}
	if instancePoolDeleted(&instancepools.InstancePoolAndStats{State: instancepools.InstancePoolState_Active}) {
		t.Errorf("an ACTIVE pool must not count as deleted")
	}
}

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = InstancePoolState{}
	_ dsc.ExportNamer = &InstancePoolState{}
)

func TestInstancePoolExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state InstancePoolState
	}{
		{name: "name wins over id", state: InstancePoolState{InstancePoolID: "pool-1", InstancePoolName: "shared"}, want: "shared"},
		{name: "id when the pool has no name", state: InstancePoolState{InstancePoolID: "pool-1"}, want: "pool-1"},
		{name: "empty state", state: InstancePoolState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestInstancePoolInputKey(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state InstancePoolState
	}{
		{name: "id wins over name", state: InstancePoolState{InstancePoolID: "pool-1", InstancePoolName: "shared"}, want: "instance_pool_id=pool-1"},
		{name: "name when there is no id", state: InstancePoolState{InstancePoolName: "shared"}, want: "instance_pool_name=shared"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := instancePoolInputKey(&tt.state); got != tt.want {
				t.Errorf("instancePoolInputKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestInstancePoolDeleteWhatIfValidation(t *testing.T) {
	messages, err := (&InstancePoolHandler{}).DeleteWhatIf(t.Context(), InstancePoolState{NodeTypeID: "Standard_D4ds_v5"})
	if messages != nil {
		t.Errorf("messages = %v, want none for invalid input", messages)
	}
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
		t.Fatalf("error = %v, want invalid-input exit code", err)
	}
	if !strings.Contains(err.Error(), "instance_pool_id or instance_pool_name") {
		t.Errorf("error = %q, want it to name the identifying properties", err)
	}
}
