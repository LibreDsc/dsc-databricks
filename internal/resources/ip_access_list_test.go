package resources

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

func TestIpAccessListToState(t *testing.T) {
	info := ipAccessListInfo{
		ListID:       "0a1b2c3d",
		Label:        "office",
		ListType:     "ALLOW",
		IPAddresses:  []string{"192.0.2.0/24", "198.51.100.7"},
		AddressCount: 2,
		CreatedBy:    11,
		UpdatedBy:    12,
		Enabled:      false,
	}

	state := ipAccessListToState(&info)

	assertExistTrue(t, state.Exist)
	if state.ListID != "0a1b2c3d" || state.Label != "office" || state.ListType != "ALLOW" {
		t.Errorf("identity fields not carried: %+v", state)
	}
	if !slices.Equal(state.IPAddresses, info.IPAddresses) || state.AddressCount != 2 {
		t.Errorf("addresses not carried: %+v", state)
	}
	if state.CreatedBy != 11 || state.UpdatedBy != 12 {
		t.Errorf("read-only fields not carried: %+v", state)
	}
	// A disabled list must report enabled=false explicitly, not drop it.
	if state.Enabled == nil || *state.Enabled {
		t.Errorf("enabled = %v, want explicit false", state.Enabled)
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if !strings.Contains(string(raw), `"enabled":false`) {
		t.Errorf("marshaled state %s must contain enabled:false", raw)
	}
}

func TestIpAccessListEnvelopeDecoding(t *testing.T) {
	body := `{"ip_access_list":{"list_id":"id-1","label":"office","ip_addresses":["192.0.2.0/24"],"address_count":1,"list_type":"BLOCK","created_at":1,"created_by":42,"updated_at":2,"updated_by":43,"enabled":true}}`
	var envelope ipAccessListEnvelope
	if err := json.Unmarshal([]byte(body), &envelope); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	want := &ipAccessListInfo{
		ListID: "id-1", Label: "office", ListType: "BLOCK", IPAddresses: []string{"192.0.2.0/24"},
		AddressCount: 1, CreatedBy: 42, UpdatedBy: 43, Enabled: true,
	}
	if !reflect.DeepEqual(envelope.IPAccessList, want) {
		t.Errorf("decoded = %+v, want %+v", envelope.IPAccessList, want)
	}

	var list ipAccessListListResponse
	if err := json.Unmarshal([]byte(`{"ip_access_lists":[{"list_id":"a"},{"list_id":"b"}]}`), &list); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if len(list.IPAccessLists) != 2 || list.IPAccessLists[1].ListID != "b" {
		t.Errorf("decoded list = %+v", list.IPAccessLists)
	}
}

func TestIpAccessListCreateBody(t *testing.T) {
	desired := IpAccessListState{
		Label:       "office",
		ListType:    "BLOCK",
		IPAddresses: []string{"192.0.2.0/24"},
		Enabled:     new(false),
	}
	got := ipAccessListCreateBody(&desired)
	want := map[string]any{
		"label":        "office",
		"list_type":    "BLOCK",
		"ip_addresses": []string{"192.0.2.0/24"},
	}
	// The create endpoint has no enabled field.
	if !reflect.DeepEqual(got, want) {
		t.Errorf("create body = %v, want %v", got, want)
	}
}

func TestIpAccessListUpdateBody(t *testing.T) {
	tests := []struct {
		want    map[string]any
		name    string
		desired IpAccessListState
	}{
		{
			name:    "identity only sends nothing",
			desired: IpAccessListState{ListID: "id-1"},
			want:    map[string]any{},
		},
		{
			name:    "enabled false is sent",
			desired: IpAccessListState{ListID: "id-1", Enabled: new(false)},
			want:    map[string]any{"enabled": false},
		},
		{
			name:    "enabled true is sent",
			desired: IpAccessListState{ListID: "id-1", Enabled: new(true)},
			want:    map[string]any{"enabled": true},
		},
		{
			name: "all mutable fields",
			desired: IpAccessListState{
				ListID: "id-1", Label: "renamed", ListType: "ALLOW",
				IPAddresses: []string{"198.51.100.0/24"}, Enabled: new(true),
				AddressCount: 9, CreatedBy: 1, UpdatedBy: 2,
			},
			want: map[string]any{
				"label":        "renamed",
				"list_type":    "ALLOW",
				"ip_addresses": []string{"198.51.100.0/24"},
				"enabled":      true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ipAccessListUpdateBody(&tt.desired)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("update body = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestValidateIpAccessListCreate(t *testing.T) {
	tests := []struct {
		name        string
		wantMessage string
		desired     IpAccessListState
	}{
		{
			name:    "complete",
			desired: IpAccessListState{Label: "office", ListType: "BLOCK", IPAddresses: []string{"192.0.2.0/24"}},
		},
		{
			name:        "missing label and type",
			desired:     IpAccessListState{IPAddresses: []string{"192.0.2.0/24"}},
			wantMessage: "label, list_type",
		},
		{
			name:        "missing addresses",
			desired:     IpAccessListState{Label: "office", ListType: "BLOCK"},
			wantMessage: "ip_addresses",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateIpAccessListCreate(&tt.desired)
			if tt.wantMessage == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected an error mentioning %q", tt.wantMessage)
			}
			if !strings.Contains(err.Error(), tt.wantMessage) {
				t.Errorf("error = %q, want it to mention %q", err, tt.wantMessage)
			}
			var exitErr *dsc.ExitCodeError
			if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Errorf("error = %v, want invalid-input exit code", err)
			}
		})
	}
}

func TestFindIpAccessListByLabel(t *testing.T) {
	lists := []ipAccessListInfo{
		{ListID: "a", Label: "office"},
		{ListID: "b", Label: "vpn"},
		{ListID: "c", Label: "vpn"},
	}

	match, err := findIpAccessListByLabel(lists, "office")
	if err != nil || match == nil || match.ListID != "a" {
		t.Errorf("office: match = %+v, err = %v", match, err)
	}

	match, err = findIpAccessListByLabel(lists, "missing")
	if err != nil || match != nil {
		t.Errorf("missing: match = %+v, err = %v, want nil, nil", match, err)
	}

	match, err = findIpAccessListByLabel(lists, "vpn")
	if err == nil || match != nil {
		t.Errorf("vpn: match = %+v, err = %v, want an ambiguity error", match, err)
	}
}

func TestIpAccessListKey(t *testing.T) {
	if got := ipAccessListKey(&IpAccessListState{ListID: "id-1", Label: "office"}); got != "list_id=id-1" {
		t.Errorf("key = %q, want list_id to win", got)
	}
	if got := ipAccessListKey(&IpAccessListState{Label: "office"}); got != "label=office" {
		t.Errorf("key = %q, want label", got)
	}
}

func TestProjectIpAccessListCreate(t *testing.T) {
	t.Run("enabled defaults to true", func(t *testing.T) {
		desired := IpAccessListState{
			Label: "office", ListType: "BLOCK", IPAddresses: []string{"192.0.2.0/24"},
			ListID: "ignored", AddressCount: 5, CreatedBy: 1,
		}
		projected := projectIpAccessListCreate(&desired)

		assertExistTrue(t, projected.Exist)
		if projected.ListID != "" || projected.AddressCount != 0 || projected.CreatedBy != 0 || projected.UpdatedBy != 0 {
			t.Errorf("server-computed fields must stay empty on create: %+v", projected)
		}
		if projected.Label != "office" || projected.ListType != "BLOCK" || !slices.Equal(projected.IPAddresses, desired.IPAddresses) {
			t.Errorf("desired fields not carried: %+v", projected)
		}
		if projected.Enabled == nil || !*projected.Enabled {
			t.Errorf("enabled = %v, want true (API default for a new list)", projected.Enabled)
		}
		if desired.Exist != nil {
			t.Errorf("projection must not mutate desired")
		}
	})

	t.Run("explicit enabled false is kept", func(t *testing.T) {
		desired := IpAccessListState{Label: "office", ListType: "BLOCK", IPAddresses: []string{"192.0.2.0/24"}, Enabled: new(false)}
		projected := projectIpAccessListCreate(&desired)
		if projected.Enabled == nil || *projected.Enabled {
			t.Errorf("enabled = %v, want false", projected.Enabled)
		}
	})
}

func TestProjectIpAccessListUpdate(t *testing.T) {
	current := IpAccessListState{
		ListID: "id-1", Label: "office", ListType: "BLOCK",
		IPAddresses: []string{"192.0.2.0/24"}, AddressCount: 1,
		CreatedBy: 11, UpdatedBy: 12, Enabled: new(true),
	}
	current.SetExist(true)

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		desired := IpAccessListState{Label: "office"}
		projected := projectIpAccessListUpdate(&desired, &current)

		assertExistTrue(t, projected.Exist)
		if projected.ListID != "id-1" || projected.ListType != "BLOCK" || projected.AddressCount != 1 {
			t.Errorf("fallback to current failed: %+v", projected)
		}
		if projected.CreatedBy != 11 || projected.UpdatedBy != 12 {
			t.Errorf("read-only fields must carry over: %+v", projected)
		}
		if projected.Enabled == nil || !*projected.Enabled {
			t.Errorf("enabled = %v, want current true when desired omits it", projected.Enabled)
		}
	})

	t.Run("non-empty desired fields win", func(t *testing.T) {
		desired := IpAccessListState{
			ListID: "id-1", Label: "renamed", ListType: "ALLOW",
			IPAddresses: []string{"198.51.100.0/24", "203.0.113.5"},
		}
		projected := projectIpAccessListUpdate(&desired, &current)
		if projected.Label != "renamed" || projected.ListType != "ALLOW" {
			t.Errorf("desired overlay failed: %+v", projected)
		}
		if !slices.Equal(projected.IPAddresses, desired.IPAddresses) || projected.AddressCount != 2 {
			t.Errorf("addresses overlay failed: %+v", projected)
		}
	})

	t.Run("explicit enabled false wins", func(t *testing.T) {
		desired := IpAccessListState{ListID: "id-1", Enabled: new(false)}
		projected := projectIpAccessListUpdate(&desired, &current)
		if projected.Enabled == nil || *projected.Enabled {
			t.Errorf("enabled = %v, want false", projected.Enabled)
		}
		if current.Enabled == nil || !*current.Enabled {
			t.Errorf("projection must not mutate current")
		}
	})
}

func TestCompareIpAccessList(t *testing.T) {
	actual := IpAccessListState{
		ListID: "id-1", Label: "office", ListType: "BLOCK",
		IPAddresses: []string{"192.0.2.0/24", "198.51.100.7"}, AddressCount: 2, Enabled: new(false),
	}
	actual.SetExist(true)

	tests := []struct {
		name    string
		want    []string
		desired IpAccessListState
	}{
		{
			name:    "same addresses in another order",
			desired: IpAccessListState{Label: "office", IPAddresses: []string{"198.51.100.7", "192.0.2.0/24"}},
		},
		{
			name:    "different address set",
			desired: IpAccessListState{Label: "office", IPAddresses: []string{"192.0.2.0/24"}},
			want:    []string{"ip_addresses"},
		},
		{
			name:    "enabled drift",
			desired: IpAccessListState{Label: "office", Enabled: new(true)},
			want:    []string{"enabled"},
		},
		{
			name:    "omitted enabled is not compared",
			desired: IpAccessListState{Label: "office", ListType: "BLOCK"},
		},
		{
			name:    "list type drift",
			desired: IpAccessListState{Label: "office", ListType: "ALLOW"},
			want:    []string{"list_type"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := slices.Clone(tt.desired.IPAddresses)
			got := compareIpAccessList(&tt.desired, &actual)
			if len(got) != len(tt.want) || (len(got) > 0 && !slices.Equal(got, tt.want)) {
				t.Errorf("differing = %v, want %v", got, tt.want)
			}
			if !slices.Equal(tt.desired.IPAddresses, before) {
				t.Errorf("comparison must not reorder the desired addresses")
			}
		})
	}
}

func TestIpAccessListExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state IpAccessListState
	}{
		{name: "label wins", state: IpAccessListState{ListID: "id-1", Label: "office"}, want: "office"},
		{name: "list_id as fallback", state: IpAccessListState{ListID: "id-1"}, want: "id-1"},
		{name: "empty", state: IpAccessListState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestIpAccessListDeleteWhatIfValidation: the what-if delete rejects a state
// without identity like Delete does, before any client is created.
func TestIpAccessListDeleteWhatIfValidation(t *testing.T) {
	h := &IpAccessListHandler{}
	ctx := context.Background()
	state := IpAccessListState{ListType: "BLOCK", IPAddresses: []string{"192.0.2.0/24"}}

	messages, err := h.DeleteWhatIf(ctx, state)
	assertInvalidInputContains(t, err, "list_id or label")
	if messages != nil {
		t.Errorf("messages = %v, want none on a validation error", messages)
	}
	assertInvalidInputContains(t, h.Delete(ctx, state), "list_id or label")
}
