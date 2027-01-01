package resources

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// ipAccessListPath is the workspace IP access list endpoint. The modular SDK
// has no module for it, so the resource calls it through rawWorkspaceClient.
const ipAccessListPath = "/api/2.0/ip-access-lists"

// IpAccessListState represents the state of one workspace IP access list.
// list_id is computed on create; label is the human-readable identifier used
// for lookup — both are optional so inputs supplying only one of the two pass
// schema validation.
//
// enabled is a pointer: absent leaves the list as it is (a new list is
// enabled by the API), while an explicit true or false is always sent.
type IpAccessListState struct {
	dsc.ExistProperty
	Enabled      *bool    `json:"enabled,omitempty" description:"Whether the list is enforced. A new list is enabled unless this is false; when omitted, an existing list keeps its current value."`
	Label        string   `json:"label,omitempty" description:"Label of the IP access list. Used for lookup when list_id is not given, so it should be unique."`
	ListID       string   `json:"list_id,omitempty" description:"Universally unique identifier of the IP access list. Computed on create."`
	ListType     string   `json:"list_type,omitempty" dsc:"openEnum" description:"Type of the list: ALLOW admits the addresses, BLOCK excludes them even when an allow list includes them. Required on create." enum:"ALLOW,BLOCK"`
	IPAddresses  []string `json:"ip_addresses,omitempty" description:"IP addresses and CIDR ranges of the list. Order is not significant. Required on create."`
	AddressCount int      `json:"address_count,omitempty" dsc:"readOnly" description:"Total number of IP addresses or CIDR ranges in the list (read-only)."`
	CreatedBy    int64    `json:"created_by,omitempty" dsc:"readOnly" description:"ID of the user who created the list (read-only)."`
	UpdatedBy    int64    `json:"updated_by,omitempty" dsc:"readOnly" description:"ID of the user who last updated the list (read-only)."`
}

// ExportName names an exported list after its label, falling back to the
// list_id for a list without one.
func (s IpAccessListState) ExportName() string {
	if s.Label != "" {
		return s.Label
	}
	return s.ListID
}

func ipAccessListConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/IpAccessList",
		Version:     resourceVersion(),
		Description: "Manage Databricks workspace IP access lists.",
		Tags:        []string{"databricks", "ipaccesslist", "security", "network", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every IP access list and ignores its filter argument,
		// so the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks workspace IP access lists.",
			AllowAdditionalProperties: true,
		},
	}
}

// IpAccessListHandler handles IpAccessList resource operations. ip_addresses
// is an unordered set, so Test compares it without regard to order.
type IpAccessListHandler struct{}

// ipAccessListInfo is the wire representation of one IP access list.
type ipAccessListInfo struct {
	ListID       string   `json:"list_id"`
	Label        string   `json:"label"`
	ListType     string   `json:"list_type"`
	IPAddresses  []string `json:"ip_addresses"`
	AddressCount int      `json:"address_count"`
	CreatedBy    int64    `json:"created_by"`
	UpdatedBy    int64    `json:"updated_by"`
	Enabled      bool     `json:"enabled"`
}

// ipAccessListEnvelope is the body of the create and get responses.
type ipAccessListEnvelope struct {
	IPAccessList *ipAccessListInfo `json:"ip_access_list"`
}

// ipAccessListListResponse is the body of the list response.
type ipAccessListListResponse struct {
	IPAccessLists []ipAccessListInfo `json:"ip_access_lists"`
}

func ipAccessListToState(info *ipAccessListInfo) IpAccessListState {
	state := IpAccessListState{
		Enabled:      new(info.Enabled),
		Label:        info.Label,
		ListID:       info.ListID,
		ListType:     info.ListType,
		IPAddresses:  info.IPAddresses,
		AddressCount: info.AddressCount,
		CreatedBy:    info.CreatedBy,
		UpdatedBy:    info.UpdatedBy,
	}
	state.SetExist(true)
	return state
}

// ipAccessListCreateBody builds the create request. The create endpoint has
// no enabled field: a new list is always enabled, and Set disables it with a
// follow-up update when the desired state asks for that.
func ipAccessListCreateBody(desired *IpAccessListState) map[string]any {
	return map[string]any{
		"label":        desired.Label,
		"list_type":    desired.ListType,
		"ip_addresses": desired.IPAddresses,
	}
}

// ipAccessListUpdateBody builds the PATCH request: empty values are left out,
// so they keep their current value, while enabled is sent whenever it is set,
// false included.
func ipAccessListUpdateBody(desired *IpAccessListState) map[string]any {
	body := map[string]any{}
	if desired.Label != "" {
		body["label"] = desired.Label
	}
	if desired.ListType != "" {
		body["list_type"] = desired.ListType
	}
	if len(desired.IPAddresses) > 0 {
		body["ip_addresses"] = desired.IPAddresses
	}
	if desired.Enabled != nil {
		body["enabled"] = *desired.Enabled
	}
	return body
}

// validateIpAccessListCreate checks the fields the create endpoint requires.
func validateIpAccessListCreate(desired *IpAccessListState) error {
	if err := requireFields(field{"label", desired.Label}, field{"list_type", desired.ListType}); err != nil {
		return err
	}
	if len(desired.IPAddresses) == 0 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): ip_addresses")
	}
	return nil
}

// findIpAccessListByLabel returns the list with the given label, nil when
// none has it, or an error when the label is ambiguous.
func findIpAccessListByLabel(lists []ipAccessListInfo, label string) (*ipAccessListInfo, error) {
	var match *ipAccessListInfo
	for i := range lists {
		if lists[i].Label != label {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("there are multiple IP access lists labeled %q; use list_id", label)
		}
		match = &lists[i]
	}
	return match, nil
}

func listIpAccessLists(ctx context.Context, c *rawWorkspaceClient) ([]ipAccessListInfo, error) {
	var resp ipAccessListListResponse
	if err := c.do(ctx, http.MethodGet, ipAccessListPath, nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.IPAccessLists, nil
}

// lookupIpAccessList resolves the list a state refers to: by list_id when
// given, otherwise by label. It returns nil when the list does not exist.
func lookupIpAccessList(ctx context.Context, c *rawWorkspaceClient, in *IpAccessListState) (*ipAccessListInfo, error) {
	if in.ListID != "" {
		logDebugf(MsgLookup, "IpAccessList", "list_id="+in.ListID)
		var resp ipAccessListEnvelope
		if err := c.do(ctx, http.MethodGet, ipAccessListPath+"/"+in.ListID, nil, nil, &resp); err != nil {
			if isNotFound(err) {
				return nil, nil
			}
			return nil, err
		}
		return resp.IPAccessList, nil
	}

	logDebugf(MsgLookup, "IpAccessList", "label="+in.Label)
	lists, err := listIpAccessLists(ctx, c)
	if err != nil {
		return nil, err
	}
	return findIpAccessListByLabel(lists, in.Label)
}

// ipAccessListKey renders the identifying property of a state for messages.
func ipAccessListKey(in *IpAccessListState) string {
	if in.ListID != "" {
		return "list_id=" + in.ListID
	}
	return "label=" + in.Label
}

func (h *IpAccessListHandler) Get(ctx context.Context, in IpAccessListState) (IpAccessListState, error) {
	if err := requireAtLeastOne("list_id or label", in.ListID, in.Label); err != nil {
		return in, err
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return in, err
	}

	info, err := lookupIpAccessList(ctx, c, &in)
	if err != nil {
		return in, err
	}
	if info == nil {
		logInfof(MsgNotFound, "IpAccessList", ipAccessListKey(&in))
		return dsc.NotFound(IpAccessListState{ListID: in.ListID, Label: in.Label}, "IpAccessList", ipAccessListKey(&in))
	}
	return ipAccessListToState(info), nil
}

func (h *IpAccessListHandler) Set(ctx context.Context, desired IpAccessListState) (IpAccessListState, error) {
	if err := requireAtLeastOne("list_id or label", desired.ListID, desired.Label); err != nil {
		return desired, err
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return desired, err
	}

	info, err := lookupIpAccessList(ctx, c, &desired)
	if err != nil {
		return desired, err
	}

	if info != nil {
		body := ipAccessListUpdateBody(&desired)
		if len(body) > 0 {
			logInfof(MsgUpdate, "IpAccessList", "list_id="+info.ListID)
			if err := c.do(ctx, http.MethodPatch, ipAccessListPath+"/"+info.ListID, nil, body, nil); err != nil {
				return desired, fmt.Errorf("failed to update IP access list: %w", err)
			}
		} else {
			logDebugf(MsgAlreadyExists, "IpAccessList", "list_id="+info.ListID)
		}
		return h.Get(ctx, IpAccessListState{ListID: info.ListID})
	}

	if err := validateIpAccessListCreate(&desired); err != nil {
		return desired, err
	}
	logInfof(MsgCreate, "IpAccessList", "label="+desired.Label)
	var created ipAccessListEnvelope
	if err := c.do(ctx, http.MethodPost, ipAccessListPath, nil, ipAccessListCreateBody(&desired), &created); err != nil {
		return desired, fmt.Errorf("failed to create IP access list: %w", err)
	}
	if created.IPAccessList == nil || created.IPAccessList.ListID == "" {
		// The response carried no id; fall back to the label lookup.
		return h.Get(ctx, IpAccessListState{Label: desired.Label})
	}
	listID := created.IPAccessList.ListID

	// The create endpoint always enables the list; disable it when asked.
	if desired.Enabled != nil && !*desired.Enabled {
		logInfof(MsgUpdate, "IpAccessList", "list_id="+listID)
		body := map[string]any{"enabled": false}
		if err := c.do(ctx, http.MethodPatch, ipAccessListPath+"/"+listID, nil, body, nil); err != nil {
			return desired, fmt.Errorf("failed to disable the new IP access list: %w", err)
		}
	}
	return h.Get(ctx, IpAccessListState{ListID: listID})
}

// projectIpAccessListCreate returns the state Set's create path would
// produce. list_id and the other server-computed fields stay empty; enabled
// defaults to true because the API enables a new list.
func projectIpAccessListCreate(desired *IpAccessListState) IpAccessListState {
	projected := IpAccessListState{
		Enabled:     new(true),
		Label:       desired.Label,
		ListType:    desired.ListType,
		IPAddresses: desired.IPAddresses,
	}
	if desired.Enabled != nil {
		projected.Enabled = new(*desired.Enabled)
	}
	projected.SetExist(true)
	return projected
}

// projectIpAccessListUpdate mirrors ipAccessListUpdateBody: non-empty desired
// values win, enabled wins whenever it is set, and the rest (list_id and the
// read-only fields) carries over from the current state. address_count
// follows a replaced address set.
func projectIpAccessListUpdate(desired, current *IpAccessListState) IpAccessListState {
	projected := *current
	if desired.Label != "" {
		projected.Label = desired.Label
	}
	if desired.ListType != "" {
		projected.ListType = desired.ListType
	}
	if len(desired.IPAddresses) > 0 {
		projected.IPAddresses = desired.IPAddresses
		projected.AddressCount = len(desired.IPAddresses)
	}
	if desired.Enabled != nil {
		projected.Enabled = new(*desired.Enabled)
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without creating or
// updating the list.
func (h *IpAccessListHandler) SetWhatIf(ctx context.Context, desired IpAccessListState) (IpAccessListState, error) {
	if err := requireAtLeastOne("list_id or label", desired.ListID, desired.Label); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "IpAccessList", "list_id="+current.ListID)
		return projectIpAccessListUpdate(&desired, &current), nil
	}

	if err := validateIpAccessListCreate(&desired); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "IpAccessList", "label="+desired.Label)
	return projectIpAccessListCreate(&desired), nil
}

// ipAccessListWithSortedAddresses returns a copy of the state whose address
// set is sorted, so two states can be compared without regard to order.
func ipAccessListWithSortedAddresses(state IpAccessListState) IpAccessListState {
	if len(state.IPAddresses) > 0 {
		state.IPAddresses = slices.Sorted(slices.Values(state.IPAddresses))
	}
	return state
}

// compareIpAccessList returns the properties of desired that differ from
// actual, treating ip_addresses as an unordered set.
func compareIpAccessList(desired, actual *IpAccessListState) []string {
	return dsc.CompareStates(ipAccessListWithSortedAddresses(*desired), ipAccessListWithSortedAddresses(*actual))
}

func (h *IpAccessListHandler) Test(ctx context.Context, desired IpAccessListState) (dsc.TestResult[IpAccessListState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[IpAccessListState]{}, err
	}

	result := dsc.TestResult[IpAccessListState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = compareIpAccessList(&desired, &actual)
	return result, nil
}

func (h *IpAccessListHandler) Delete(ctx context.Context, in IpAccessListState) error {
	if err := requireAtLeastOne("list_id or label", in.ListID, in.Label); err != nil {
		return err
	}

	c, err := newRawWorkspaceClient()
	if err != nil {
		return err
	}

	listID := in.ListID
	if listID == "" {
		info, err := lookupIpAccessList(ctx, c, &in)
		if err != nil {
			return err
		}
		if info == nil {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "IpAccessList", "label="+in.Label)
			return nil
		}
		listID = info.ListID
	}

	logDebugf(MsgDelete, "IpAccessList", "list_id="+listID)
	err = c.do(ctx, http.MethodDelete, ipAccessListPath+"/"+listID, nil, nil, nil)
	if isNotFound(err) {
		logInfof(MsgNotFound, "IpAccessList", "list_id="+listID)
		return nil
	}
	return err
}

// DeleteWhatIf reports what Delete would do without deleting the list.
func (h *IpAccessListHandler) DeleteWhatIf(ctx context.Context, in IpAccessListState) ([]string, error) {
	if err := requireAtLeastOne("list_id or label", in.ListID, in.Label); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "IpAccessList", ipAccessListKey(&in)), nil
	}
	// Name the list by both properties: the list_id is what Delete acts on,
	// the label is what a reader recognizes.
	label := ""
	if current.Label != "" {
		label = "label=" + current.Label
	}
	return whatIfDelete(true, "IpAccessList", joinNonEmpty(" ", "list_id="+current.ListID, label)), nil
}

func (h *IpAccessListHandler) Export(ctx context.Context, _ IpAccessListState) ([]IpAccessListState, error) {
	c, err := newRawWorkspaceClient()
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "IpAccessList")
	lists, err := listIpAccessLists(ctx, c)
	if err != nil {
		return nil, fmt.Errorf("failed to list IP access lists: %w", err)
	}

	var all []IpAccessListState
	for i := range lists {
		all = append(all, ipAccessListToState(&lists[i]))
	}
	return all, nil
}
