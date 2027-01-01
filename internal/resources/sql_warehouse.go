package resources

import (
	"context"
	"fmt"
	"time"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/options/lro"
	"github.com/databricks/sdk-go/warehouses/v1"
)

const (
	// warehouseWaitTimeout bounds the waits for warehouse start, restart,
	// and stop.
	warehouseWaitTimeout = 20 * time.Minute
	// warehousePollInterval is the polling cadence when waiting on a stop
	// that was already in progress (no generated waiter covers that case).
	warehousePollInterval = 5 * time.Second
)

// SqlWarehouseState represents the full state of a Databricks SQL warehouse.
// id is computed on create; name is the human-readable identifier — both are
// optional so inputs supplying only one of the two pass schema validation.
type SqlWarehouseState struct {
	dsc.ExistProperty
	ID                      string `json:"id,omitempty" description:"Unique identifier for the SQL warehouse. Computed on create."`
	Name                    string `json:"name,omitempty" description:"Logical name for the warehouse. Must be unique within an org and less than 100 characters."`
	ClusterSize             string `json:"cluster_size,omitempty" description:"Size of clusters allocated (2X-Small, X-Small, Small, Medium, Large, X-Large, 2X-Large, 3X-Large, 4X-Large, 5X-Large)."`
	SpotInstancePolicy      string `json:"spot_instance_policy,omitempty" description:"Spot instance policy: COST_OPTIMIZED or RELIABILITY_OPTIMIZED."`
	WarehouseType           string `json:"warehouse_type,omitempty" description:"Warehouse type: PRO or CLASSIC. Set PRO with enable_serverless_compute for serverless."`
	Channel                 string `json:"channel,omitempty" description:"Release channel name: CHANNEL_NAME_CURRENT, CHANNEL_NAME_PREVIEW, or CHANNEL_NAME_PREVIOUS."`
	State                   string `json:"state,omitempty" dsc:"readOnly" description:"Current lifecycle state (STARTING, RUNNING, STOPPING, STOPPED, DELETING, DELETED). (read-only)"`
	AutoStopMins            int    `json:"auto_stop_mins,omitempty" description:"Minutes of idle time before auto-stop. Must be 0 (disable) or >= 10. Defaults to 120."`
	MinNumClusters          int    `json:"min_num_clusters,omitempty" description:"Minimum available clusters. Must be > 0 and <= min(max_num_clusters, 30). Defaults to 1."`
	MaxNumClusters          int    `json:"max_num_clusters,omitempty" description:"Maximum clusters for autoscaling. Must be >= min_num_clusters and <= 40."`
	NumClusters             int    `json:"num_clusters,omitempty" dsc:"readOnly" description:"Current number of clusters running for the warehouse. (read-only)"`
	EnablePhoton            bool   `json:"enable_photon,omitempty" description:"Whether to use Photon-optimized clusters. Defaults to true."`
	EnableServerlessCompute bool   `json:"enable_serverless_compute,omitempty" description:"Whether to use serverless compute."`
}

// ExportName names an exported warehouse after its name, or after its id when
// it has no name.
func (s SqlWarehouseState) ExportName() string {
	if s.Name != "" {
		return s.Name
	}
	return s.ID
}

func sqlWarehouseConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/SqlWarehouse",
		Version:     resourceVersion(),
		Description: "Manage Databricks SQL warehouses.",
		Tags:        []string{"databricks", "sqlwarehouse", "sql"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every warehouse and ignores its filter argument, so
		// the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks SQL warehouses.",
			AllowAdditionalProperties: true,
		},
	}
}

// SqlWarehouseHandler handles SqlWarehouse resource operations. state and
// num_clusters are server-computed and change over time; they are never part
// of desired state. All other configurable properties are plain value
// equality, so no Testable is implemented — the DSC synthetic test suffices.
type SqlWarehouseHandler struct{}

func warehouseResponseToState(w *warehouses.GetWarehouseResponse) SqlWarehouseState {
	s := SqlWarehouseState{
		ID:                      deref(w.Id),
		Name:                    deref(w.Name),
		ClusterSize:             deref(w.ClusterSize),
		AutoStopMins:            deref(w.AutoStopMins),
		MinNumClusters:          deref(w.MinNumClusters),
		MaxNumClusters:          deref(w.MaxNumClusters),
		EnablePhoton:            deref(w.EnablePhoton),
		EnableServerlessCompute: deref(w.EnableServerlessCompute),
		SpotInstancePolicy:      string(w.SpotInstancePolicy),
		WarehouseType:           string(w.WarehouseType),
		State:                   string(w.State),
		NumClusters:             deref(w.NumClusters),
	}
	if w.Channel != nil {
		s.Channel = string(w.Channel.Name)
	}
	s.SetExist(true)
	return s
}

// endpointInfoToState converts a list entry, which is structurally identical
// to the get response.
func endpointInfoToState(w *warehouses.EndpointInfo) SqlWarehouseState {
	resp := warehouses.GetWarehouseResponse(*w)
	return warehouseResponseToState(&resp)
}

// findWarehouseByName returns the warehouse with the given name, nil when
// none exists, or an error when the name is ambiguous.
func findWarehouseByName(ctx context.Context, w *warehouses.Client, name string) (*warehouses.EndpointInfo, error) {
	var match *warehouses.EndpointInfo
	for info, err := range w.ListWarehousesIter(ctx, warehouses.ListWarehousesRequest{}) {
		if err != nil {
			return nil, err
		}
		if deref(info.Name) != name {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("there are multiple SQL warehouses named %q", name)
		}
		match = info
	}
	return match, nil
}

func (h *SqlWarehouseHandler) Get(ctx context.Context, in SqlWarehouseState) (SqlWarehouseState, error) {
	if err := requireAtLeastOne("id or name", in.ID, in.Name); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "SqlWarehouse", "id="+in.ID)
		resp, err := w.GetWarehouse(ctx, warehouses.GetWarehouseRequest{Id: new(in.ID)})
		if err != nil {
			// Only the API saying that the warehouse does not exist means
			// absence; any other failure says nothing about the warehouse.
			if isNotFound(err) {
				logInfof(MsgNotFound, "SqlWarehouse", "id="+in.ID)
				return dsc.NotFound(SqlWarehouseState{ID: in.ID}, "SqlWarehouse", "id="+in.ID)
			}
			return in, fmt.Errorf("failed to get SQL warehouse by id=%s: %w", in.ID, err)
		}
		return warehouseResponseToState(resp), nil
	}

	logDebugf(MsgLookup, "SqlWarehouse", "name="+in.Name)
	info, err := findWarehouseByName(ctx, w, in.Name)
	if err != nil {
		// A failed listing or an ambiguous name is an error, not absence.
		return in, fmt.Errorf("failed to look up SQL warehouse by name=%s: %w", in.Name, err)
	}
	if info == nil {
		logInfof(MsgNotFound, "SqlWarehouse", "name="+in.Name)
		return dsc.NotFound(SqlWarehouseState{Name: in.Name}, "SqlWarehouse", "name="+in.Name)
	}
	return endpointInfoToState(info), nil
}

func buildCreateWarehouseRequest(input *SqlWarehouseState) warehouses.CreateWarehouseRequest {
	req := warehouses.CreateWarehouseRequest{
		Name:        optional(input.Name),
		ClusterSize: optional(input.ClusterSize),
		// auto_stop_mins=0 means disable auto-stop; it is always sent.
		AutoStopMins:            new(input.AutoStopMins),
		MinNumClusters:          optional(input.MinNumClusters),
		MaxNumClusters:          optional(input.MaxNumClusters),
		EnablePhoton:            optional(input.EnablePhoton),
		EnableServerlessCompute: optional(input.EnableServerlessCompute),
		SpotInstancePolicy:      warehouses.EndpointSpotInstancePolicy(input.SpotInstancePolicy),
		WarehouseType:           warehouses.WarehouseType(input.WarehouseType),
	}
	if input.Channel != "" {
		req.Channel = &warehouses.Channel{Name: warehouses.ChannelName(input.Channel)}
	}
	return req
}

func buildEditWarehouseRequest(id string, input *SqlWarehouseState, effectiveName string) warehouses.EditWarehouseRequest {
	req := warehouses.EditWarehouseRequest{
		Id:                      new(id),
		Name:                    optional(effectiveName),
		ClusterSize:             optional(input.ClusterSize),
		AutoStopMins:            new(input.AutoStopMins),
		MinNumClusters:          optional(input.MinNumClusters),
		MaxNumClusters:          optional(input.MaxNumClusters),
		EnablePhoton:            optional(input.EnablePhoton),
		EnableServerlessCompute: optional(input.EnableServerlessCompute),
		SpotInstancePolicy:      warehouses.EndpointSpotInstancePolicy(input.SpotInstancePolicy),
		WarehouseType:           warehouses.WarehouseType(input.WarehouseType),
	}
	if input.Channel != "" {
		req.Channel = &warehouses.Channel{Name: warehouses.ChannelName(input.Channel)}
	}
	return req
}

func (h *SqlWarehouseHandler) Set(ctx context.Context, desired SqlWarehouseState) (SqlWarehouseState, error) {
	if err := requireAtLeastOne("id or name", desired.ID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "SqlWarehouse", "id="+current.ID)
		// Warehouse exists — edit it.
		effectiveName := desired.Name
		if effectiveName == "" {
			effectiveName = current.Name
		}

		editReq := buildEditWarehouseRequest(current.ID, &desired, effectiveName)

		// If the warehouse is STOPPED, Edit applies the config for next start
		// without restarting. If RUNNING, wait for the restart to complete.
		wait, err := w.EditWarehouse(ctx, editReq)
		if err != nil {
			return desired, fmt.Errorf("failed to update SQL warehouse: %w", err)
		}
		if current.State != string(warehouses.EndpointState_Stopped) {
			if _, err := wait.Wait(ctx, lro.WithTimeout(warehouseWaitTimeout)); err != nil {
				return desired, fmt.Errorf("failed waiting for SQL warehouse restart: %w", err)
			}
		}

		// Re-fetch by ID (direct GET — strongly consistent).
		updated, err := w.GetWarehouse(ctx, warehouses.GetWarehouseRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to retrieve updated SQL warehouse: %w", err)
		}
		return warehouseResponseToState(updated), nil
	}

	logInfof(MsgCreate, "SqlWarehouse", "name="+desired.Name)
	// Warehouse does not exist — create it.
	if err := requireFields(
		field{"name", desired.Name},
		field{"cluster_size", desired.ClusterSize},
	); err != nil {
		return desired, err
	}

	createReq := buildCreateWarehouseRequest(&desired)
	wait, err := w.CreateWarehouse(ctx, createReq)
	if err != nil {
		return desired, fmt.Errorf("failed to create SQL warehouse: %w", err)
	}
	created, err := wait.Wait(ctx, lro.WithTimeout(warehouseWaitTimeout))
	if err != nil {
		return desired, fmt.Errorf("failed waiting for SQL warehouse to start: %w", err)
	}
	return warehouseResponseToState(created), nil
}

// projectSqlWarehouseCreate returns the state Set's create path would
// produce. Server-computed fields (id, state, num_clusters) stay empty.
func projectSqlWarehouseCreate(desired *SqlWarehouseState) SqlWarehouseState {
	projected := *desired
	projected.ID = ""
	projected.State = ""
	projected.NumClusters = 0
	projected.SetExist(true)
	return projected
}

// projectSqlWarehouseUpdate mirrors buildEditWarehouseRequest: non-zero
// desired values win, auto_stop_mins always comes from desired (Set always
// sends it, even at 0), and read-only fields carry over from current.
func projectSqlWarehouseUpdate(desired, current *SqlWarehouseState) SqlWarehouseState {
	projected := *current
	if desired.Name != "" {
		projected.Name = desired.Name
	}
	if desired.ClusterSize != "" {
		projected.ClusterSize = desired.ClusterSize
	}
	if desired.SpotInstancePolicy != "" {
		projected.SpotInstancePolicy = desired.SpotInstancePolicy
	}
	if desired.WarehouseType != "" {
		projected.WarehouseType = desired.WarehouseType
	}
	if desired.Channel != "" {
		projected.Channel = desired.Channel
	}
	projected.AutoStopMins = desired.AutoStopMins
	if desired.MinNumClusters > 0 {
		projected.MinNumClusters = desired.MinNumClusters
	}
	if desired.MaxNumClusters > 0 {
		projected.MaxNumClusters = desired.MaxNumClusters
	}
	if desired.EnablePhoton {
		projected.EnablePhoton = true
	}
	if desired.EnableServerlessCompute {
		projected.EnableServerlessCompute = true
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the
// warehouse.
func (h *SqlWarehouseHandler) SetWhatIf(ctx context.Context, desired SqlWarehouseState) (SqlWarehouseState, error) {
	if err := requireAtLeastOne("id or name", desired.ID, desired.Name); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "SqlWarehouse", "id="+current.ID)
		return projectSqlWarehouseUpdate(&desired, &current), nil
	}

	if err := requireFields(
		field{"name", desired.Name},
		field{"cluster_size", desired.ClusterSize},
	); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "SqlWarehouse", "name="+desired.Name)
	return projectSqlWarehouseCreate(&desired), nil
}

// sqlWarehouseInputKey identifies the warehouse an input refers to in
// messages.
func sqlWarehouseInputKey(in *SqlWarehouseState) string {
	if in.ID != "" {
		return "id=" + in.ID
	}
	return "name=" + in.Name
}

// sqlWarehouseStopsBeforeDelete reports whether Delete has to stop the
// warehouse, or wait for a stop in progress, before it can delete it.
func sqlWarehouseStopsBeforeDelete(state string) bool {
	switch warehouses.EndpointState(state) {
	case warehouses.EndpointState_Running, warehouses.EndpointState_Starting, warehouses.EndpointState_Stopping:
		return true
	default:
		return false
	}
}

// sqlWarehouseDeleteKey identifies an existing warehouse in delete messages
// and says what Delete does to it: a warehouse that is running, starting or
// stopping is stopped first.
func sqlWarehouseDeleteKey(current *SqlWarehouseState) string {
	key := "id=" + current.ID
	if sqlWarehouseStopsBeforeDelete(current.State) {
		return key + " (stop, then delete)"
	}
	return key
}

// Delete stops the warehouse when it is running, starting or stopping, and
// then deletes it.
func (h *SqlWarehouseHandler) Delete(ctx context.Context, in SqlWarehouseState) error {
	if err := requireAtLeastOne("id or name", in.ID, in.Name); err != nil {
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

	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return err
	}

	warehouseID := current.ID
	logDebugf(MsgDelete, "SqlWarehouse", sqlWarehouseDeleteKey(&current))
	switch warehouses.EndpointState(current.State) {
	case warehouses.EndpointState_Running, warehouses.EndpointState_Starting:
		wait, err := w.StopWarehouse(ctx, warehouses.StopRequest{Id: new(warehouseID)})
		if err != nil {
			if isNotFound(err) {
				// Deleted by someone else since the lookup.
				return nil
			}
			return fmt.Errorf("failed to stop SQL warehouse: %w", err)
		}
		if _, err := wait.Wait(ctx, lro.WithTimeout(warehouseWaitTimeout)); err != nil {
			return fmt.Errorf("failed waiting for SQL warehouse to stop: %w", err)
		}
	case warehouses.EndpointState_Stopping:
		err := pollUntil(ctx, warehouseWaitTimeout, warehousePollInterval, func(ctx context.Context) (bool, error) {
			polled, err := w.GetWarehouse(ctx, warehouses.GetWarehouseRequest{Id: new(warehouseID)})
			if err != nil {
				return false, err
			}
			return polled.State == warehouses.EndpointState_Stopped, nil
		})
		if err != nil {
			return fmt.Errorf("failed waiting for SQL warehouse to stop: %w", err)
		}
	}

	_, err = w.DeleteWarehouse(ctx, warehouses.DeleteWarehouseRequest{Id: new(warehouseID)})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the warehouse.
// The message says whether the warehouse would be stopped first.
func (h *SqlWarehouseHandler) DeleteWhatIf(ctx context.Context, in SqlWarehouseState) ([]string, error) {
	if err := requireAtLeastOne("id or name", in.ID, in.Name); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "SqlWarehouse", sqlWarehouseInputKey(&in)), nil
	}
	return whatIfDelete(true, "SqlWarehouse", sqlWarehouseDeleteKey(&current)), nil
}

func (h *SqlWarehouseHandler) Export(ctx context.Context, _ SqlWarehouseState) ([]SqlWarehouseState, error) {
	w, err := workspaceClient(ctx, warehouses.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "SqlWarehouse")
	list, err := collectAll(w.ListWarehousesIter(ctx, warehouses.ListWarehousesRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list SQL warehouses: %w", err)
	}

	var all []SqlWarehouseState
	for _, info := range list {
		all = append(all, endpointInfoToState(info))
	}

	return all, nil
}
