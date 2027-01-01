package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/connections/v1"
)

// ConnectionState represents the full state of a Unity Catalog connection
// (Lakehouse Federation). options is a free-form map that can hold a password
// or token next to ordinary settings, so its values are passed as plain
// strings and are not redacted by the engine.
type ConnectionState struct {
	dsc.ExistProperty
	Options        map[string]string `json:"options,omitempty" description:"Connection options as key-value pairs (e.g. host, port, bearer_token). Required when creating; updates replace the full map. Values are plain strings and are not redacted, including passwords and tokens."`
	Properties     map[string]string `json:"properties,omitempty" description:"A map of key-value properties attached to the connection. (create-only)"`
	Name           string            `json:"name" description:"Name of the connection."`
	ConnectionType string            `json:"connection_type,omitempty" description:"The type of the connection. Required when creating. (create-only)" enum:"AWS_SECRETS_MANAGER,AZURE_KEY_VAULT,BIGQUERY,CONFLUENCE,DATABRICKS,DBT_PLATFORM,DYNAMICS365,GA4_RAW_DATA,GITHUB,GLUE,GOOGLE_ADS,HIVE_METASTORE,HTTP,HUBSPOT,JDBC,META_MARKETING,MYSQL,NETSUITE,ORACLE,OUTLOOK,POSTGRESQL,POWER_BI,REDSHIFT,SALESFORCE,SALESFORCE_DATA_CLOUD,SERVICENOW,SMARTSHEET,SNOWFLAKE,SQLDW,SQLSERVER,TERADATA,TIKTOK_ADS,UNKNOWN_CONNECTION_TYPE,WORKDAY_RAAS,ZENDESK" dsc:"openEnum"`
	Comment        string            `json:"comment,omitempty" description:"User-provided free-form text description. (create-only)"`
	Owner          string            `json:"owner,omitempty" description:"Username of the current owner of the connection."`
	ConnectionID   string            `json:"connection_id,omitempty" description:"Unique identifier of the connection. (read-only)" dsc:"readOnly"`
	URL            string            `json:"url,omitempty" description:"URL of the remote data source, extracted from the options. (read-only)" dsc:"readOnly"`
	MetastoreID    string            `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
	ReadOnly       bool              `json:"read_only,omitempty" description:"Whether the connection is read-only. (create-only)"`
}

// ExportName names an exported connection after the connection.
func (s ConnectionState) ExportName() string {
	return s.Name
}

func connectionConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/Connection",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog connections for Lakehouse Federation in a Databricks workspace.",
		Tags:         []string{"databricks", "connection", "unitycatalog", "federation"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog connections.",
			AllowAdditionalProperties: true,
		},
	}
}

// ConnectionHandler handles Connection resource operations.
type ConnectionHandler struct{}

func connectionInfoToState(c *connections.ConnectionInfo) ConnectionState {
	state := ConnectionState{
		Name:           deref(c.Name),
		ConnectionType: string(c.ConnectionType),
		Comment:        deref(c.Comment),
		Owner:          deref(c.Owner),
		ConnectionID:   deref(c.ConnectionId),
		URL:            deref(c.Url),
		MetastoreID:    deref(c.MetastoreId),
		ReadOnly:       deref(c.ReadOnly),
	}
	if len(c.Options) > 0 {
		state.Options = c.Options
	}
	if len(c.Properties) > 0 {
		state.Properties = c.Properties
	}
	state.SetExist(true)
	return state
}

// buildConnectionUpdate returns the update request for the desired state, or
// nil when no update may be sent: the connections API replaces the whole
// options map on update, so an update with an empty desired map would clear
// the connection's options on the server.
func buildConnectionUpdate(desired *ConnectionState) *connections.UpdateConnectionRequest {
	if len(desired.Options) == 0 {
		return nil
	}
	return &connections.UpdateConnectionRequest{
		NameArg: new(desired.Name),
		Options: desired.Options,
		Owner:   optional(desired.Owner),
	}
}

func (h *ConnectionHandler) Get(ctx context.Context, in ConnectionState) (ConnectionState, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, connections.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "Connection", "name="+in.Name)
	c, err := w.GetConnection(ctx, connections.GetConnectionRequest{NameArg: new(in.Name)})
	if err != nil {
		if isNotFound(err) {
			logInfof(MsgNotFound, "Connection", "name="+in.Name)
			return dsc.NotFound(ConnectionState{Name: in.Name}, "Connection", "name="+in.Name)
		}
		return in, fmt.Errorf("failed to get connection: %w", err)
	}

	return connectionInfoToState(c), nil
}

func (h *ConnectionHandler) Set(ctx context.Context, desired ConnectionState) (ConnectionState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, connections.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		req := buildConnectionUpdate(&desired)
		if req == nil {
			// Nothing updatable was specified; sending an empty options
			// map would clear the connection's options.
			logDebugf(MsgAlreadyExists, "Connection", "name="+desired.Name)
			return current, nil
		}
		logInfof(MsgUpdate, "Connection", "name="+desired.Name)
		updated, err := w.UpdateConnection(ctx, *req)
		if err != nil {
			return desired, fmt.Errorf("failed to update connection: %w", err)
		}
		return connectionInfoToState(updated), nil
	}

	if err := requireFields(field{"connection_type", desired.ConnectionType}); err != nil {
		return desired, err
	}
	if len(desired.Options) == 0 {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): options")
	}

	logInfof(MsgCreate, "Connection", "name="+desired.Name)
	if _, err := w.CreateConnection(ctx, connections.CreateConnectionRequest{
		Name:           new(desired.Name),
		ConnectionType: connections.ConnectionType(desired.ConnectionType),
		Options:        desired.Options,
		Comment:        optional(desired.Comment),
		Properties:     desired.Properties,
		ReadOnly:       optional(desired.ReadOnly),
	}); err != nil {
		return desired, fmt.Errorf("failed to create connection: %w", err)
	}

	// Owner is not part of the create API; apply with a follow-up update
	// (options ride along — the update replaces the full map).
	if desired.Owner != "" {
		if _, err := w.UpdateConnection(ctx, connections.UpdateConnectionRequest{
			NameArg: new(desired.Name),
			Options: desired.Options,
			Owner:   new(desired.Owner),
		}); err != nil {
			return desired, fmt.Errorf("failed to apply post-create connection settings: %w", err)
		}
	}

	return h.Get(ctx, desired)
}

// projectConnectionCreate returns the state Set's create path would produce.
// connection_id, url, and metastore_id are computed by the server and stay
// empty. Owner is applied by the chained post-create update.
func projectConnectionCreate(desired *ConnectionState) ConnectionState {
	projected := ConnectionState{
		Name:           desired.Name,
		ConnectionType: desired.ConnectionType,
		Comment:        desired.Comment,
		Owner:          desired.Owner,
		ReadOnly:       desired.ReadOnly,
		Options:        desired.Options,
		Properties:     desired.Properties,
	}
	projected.SetExist(true)
	return projected
}

// projectConnectionUpdate mirrors buildConnectionUpdate: options and owner
// are the only updatable fields, and no update happens at all when the
// desired options map is empty.
func projectConnectionUpdate(desired, current *ConnectionState) ConnectionState {
	projected := *current
	if len(desired.Options) > 0 {
		projected.Options = desired.Options
		if desired.Owner != "" {
			projected.Owner = desired.Owner
		}
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the
// connection.
func (h *ConnectionHandler) SetWhatIf(ctx context.Context, desired ConnectionState) (ConnectionState, error) {
	if err := requireFields(field{"name", desired.Name}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "Connection", "name="+desired.Name)
		return projectConnectionUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"connection_type", desired.ConnectionType}); err != nil {
		return desired, err
	}
	if len(desired.Options) == 0 {
		return desired, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): options")
	}
	logInfof(MsgWhatIfCreate, "Connection", "name="+desired.Name)
	return projectConnectionCreate(&desired), nil
}

func (h *ConnectionHandler) Delete(ctx context.Context, in ConnectionState) error {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, connections.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "Connection", "name="+in.Name)
	_, err = w.DeleteConnection(ctx, connections.DeleteConnectionRequest{NameArg: new(in.Name)})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the connection.
func (h *ConnectionHandler) DeleteWhatIf(ctx context.Context, in ConnectionState) ([]string, error) {
	if err := requireFields(field{"name", in.Name}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Connection", "name="+in.Name), nil
}

func (h *ConnectionHandler) Export(ctx context.Context, _ ConnectionState) ([]ConnectionState, error) {
	w, err := workspaceClient(ctx, connections.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Connection")
	list, err := collectAll(w.ListConnectionsIter(ctx, connections.ListConnectionsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list connections: %w", err)
	}

	var all []ConnectionState
	for _, c := range list {
		all = append(all, connectionInfoToState(c))
	}

	return all, nil
}
