package resources

import (
	"reflect"
	"testing"

	"github.com/databricks/sdk-go/scim/v1"
)

func TestAccountGroupToState(t *testing.T) {
	tests := []struct {
		name string
		in   scim.AccountGroup
		want AccountGroupState
	}{
		{
			name: "full group",
			in: scim.AccountGroup{
				Id:          new("101"),
				DisplayName: new("data-engineers"),
				ExternalId:  new("entra-object-id"),
				Members: []scim.AccountComplexValue{
					{Value: new("7"), Display: new("Dana Lee"), Ref: new("Users/7")},
				},
				Roles: []scim.AccountComplexValue{{Value: new("account_admin")}},
				Meta:  &scim.AccountResourceMeta{ResourceType: new("Group")},
			},
			want: AccountGroupState{
				ID:          "101",
				DisplayName: "data-engineers",
				ExternalID:  "entra-object-id",
				Members:     []UserComplexValue{{Value: "7", Display: "Dana Lee"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
		},
		{
			name: "list item without members",
			in:   scim.AccountGroup{Id: new("102"), DisplayName: new("analysts")},
			want: AccountGroupState{ID: "102", DisplayName: "analysts"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := accountGroupToState(&tt.in)
			assertExistTrue(t, got.Exist)
			got.Exist = nil
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("accountGroupToState = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestAccountGroupListRequest(t *testing.T) {
	tests := []struct {
		name        string
		displayName string
		wantFilter  string // empty means no filter is sent
	}{
		{"plain name", "data-engineers", `displayName eq "data-engineers"`},
		{"name with spaces", "Data Engineers", `displayName eq "Data Engineers"`},
		{"double quote falls back to an unfiltered listing", `the "a" team`, ""},
		{"backslash falls back to an unfiltered listing", `corp\admins`, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := accountGroupListRequest(tt.displayName)
			if got := deref(req.Filter); got != tt.wantFilter {
				t.Errorf("filter = %q, want %q", got, tt.wantFilter)
			}
			if tt.wantFilter == "" && req.Filter != nil {
				t.Errorf("filter must be nil so the SDK omits it")
			}
		})
	}
}

func TestBuildAccountGroupCreateRequest(t *testing.T) {
	tests := []struct {
		name            string
		desired         AccountGroupState
		wantDisplayName string
		wantExternalID  *string
		wantMembers     []string
		wantRoles       []string
	}{
		{
			name:            "display name only",
			desired:         AccountGroupState{DisplayName: "analysts"},
			wantDisplayName: "analysts",
		},
		{
			name: "all properties",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				ExternalID:  "ext-1",
				Members:     []UserComplexValue{{Value: "7"}, {Value: "8"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
			wantDisplayName: "data-engineers",
			wantExternalID:  new("ext-1"),
			wantMembers:     []string{"7", "8"},
			wantRoles:       []string{"account_admin"},
		},
		{
			name: "input id is never sent on create",
			desired: AccountGroupState{
				ID:          "999",
				DisplayName: "analysts",
				Members:     []UserComplexValue{},
			},
			wantDisplayName: "analysts",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := buildAccountGroupCreateRequest(&tt.desired)
			if deref(req.DisplayName) != tt.wantDisplayName {
				t.Errorf("DisplayName = %q, want %q", deref(req.DisplayName), tt.wantDisplayName)
			}
			if !reflect.DeepEqual(req.ExternalId, tt.wantExternalID) {
				t.Errorf("ExternalId = %v, want %v", req.ExternalId, tt.wantExternalID)
			}
			if req.Id != nil || req.Meta != nil || req.AccountId != nil {
				t.Errorf("Id, Meta and AccountId must stay nil: %+v", req)
			}
			if got := accountComplexValues(req.Members); !reflect.DeepEqual(got, tt.wantMembers) {
				t.Errorf("Members = %v, want %v", got, tt.wantMembers)
			}
			if got := accountComplexValues(req.Roles); !reflect.DeepEqual(got, tt.wantRoles) {
				t.Errorf("Roles = %v, want %v", got, tt.wantRoles)
			}
		})
	}
}

func TestBuildAccountGroupUpdateRequest(t *testing.T) {
	full := func() *scim.AccountGroup {
		return &scim.AccountGroup{
			Id:          new("101"),
			DisplayName: new("data-engineers"),
			ExternalId:  new("ext-old"),
			Members: []scim.AccountComplexValue{
				{Value: new("7"), Display: new("Dana Lee")},
				{Value: new("8")},
			},
			Roles: []scim.AccountComplexValue{{Value: new("account_admin")}},
			Meta:  &scim.AccountResourceMeta{ResourceType: new("Group")},
		}
	}

	tests := []struct {
		name            string
		desired         AccountGroupState
		wantDisplayName string
		wantExternalID  string
		wantMembers     []string
		wantRoles       []string
	}{
		{
			name:            "empty desired carries the whole group over",
			desired:         AccountGroupState{ID: "101"},
			wantDisplayName: "data-engineers",
			wantExternalID:  "ext-old",
			wantMembers:     []string{"7", "8"},
			wantRoles:       []string{"account_admin"},
		},
		{
			name:            "rename keeps members and roles",
			desired:         AccountGroupState{ID: "101", DisplayName: "platform-engineers"},
			wantDisplayName: "platform-engineers",
			wantExternalID:  "ext-old",
			wantMembers:     []string{"7", "8"},
			wantRoles:       []string{"account_admin"},
		},
		{
			name: "desired members replace the current ones",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				Members:     []UserComplexValue{{Value: "9"}},
			},
			wantDisplayName: "data-engineers",
			wantExternalID:  "ext-old",
			wantMembers:     []string{"9"},
			wantRoles:       []string{"account_admin"},
		},
		{
			name: "empty desired slices keep the current ones",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				ExternalID:  "ext-new",
				Members:     []UserComplexValue{},
				Roles:       []UserComplexValue{},
			},
			wantDisplayName: "data-engineers",
			wantExternalID:  "ext-new",
			wantMembers:     []string{"7", "8"},
			wantRoles:       []string{"account_admin"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := buildAccountGroupUpdateRequest(&tt.desired, full())
			if deref(req.Id) != "101" {
				t.Errorf("Id = %q, want the id of the current group", deref(req.Id))
			}
			if req.DisplayName == nil || *req.DisplayName != tt.wantDisplayName {
				t.Errorf("DisplayName = %v, want %q always sent", req.DisplayName, tt.wantDisplayName)
			}
			if deref(req.ExternalId) != tt.wantExternalID {
				t.Errorf("ExternalId = %q, want %q", deref(req.ExternalId), tt.wantExternalID)
			}
			if req.Meta != nil || req.AccountId != nil {
				t.Errorf("Meta and AccountId must stay nil: %+v", req)
			}
			if got := accountComplexValues(req.Members); !reflect.DeepEqual(got, tt.wantMembers) {
				t.Errorf("Members = %v, want %v", got, tt.wantMembers)
			}
			if got := accountComplexValues(req.Roles); !reflect.DeepEqual(got, tt.wantRoles) {
				t.Errorf("Roles = %v, want %v", got, tt.wantRoles)
			}
		})
	}

	t.Run("a group without a display name still sends the field", func(t *testing.T) {
		req := buildAccountGroupUpdateRequest(&AccountGroupState{ID: "101"}, &scim.AccountGroup{Id: new("101")})
		if req.DisplayName == nil {
			t.Errorf("DisplayName must be a non-nil pointer so the PUT carries it")
		}
	})
}

func TestProjectAccountGroupCreate(t *testing.T) {
	tests := []struct {
		name    string
		desired AccountGroupState
		want    AccountGroupState
	}{
		{
			name:    "display name only",
			desired: AccountGroupState{DisplayName: "analysts"},
			want:    AccountGroupState{DisplayName: "analysts"},
		},
		{
			name: "server-assigned id stays empty",
			desired: AccountGroupState{
				ID:          "999",
				DisplayName: "data-engineers",
				ExternalID:  "ext-1",
				Members:     []UserComplexValue{{Value: "7"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
			want: AccountGroupState{
				DisplayName: "data-engineers",
				ExternalID:  "ext-1",
				Members:     []UserComplexValue{{Value: "7"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := tt.desired
			got := projectAccountGroupCreate(&desired)
			assertExistTrue(t, got.Exist)
			if desired.Exist != nil || desired.ID != tt.desired.ID {
				t.Errorf("the desired state must not be modified: %+v", desired)
			}
			got.Exist = nil
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("projectAccountGroupCreate = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestProjectAccountGroupUpdate(t *testing.T) {
	current := AccountGroupState{
		ID:          "101",
		DisplayName: "data-engineers",
		ExternalID:  "ext-old",
		Members:     []UserComplexValue{{Value: "7", Display: "Dana Lee"}},
		Roles:       []UserComplexValue{{Value: "account_admin"}},
	}

	tests := []struct {
		name    string
		desired AccountGroupState
		want    AccountGroupState
	}{
		{
			name:    "lookup by display name changes nothing",
			desired: AccountGroupState{DisplayName: "data-engineers"},
			want:    current,
		},
		{
			name:    "rename by id",
			desired: AccountGroupState{ID: "101", DisplayName: "platform-engineers"},
			want: AccountGroupState{
				ID:          "101",
				DisplayName: "platform-engineers",
				ExternalID:  "ext-old",
				Members:     []UserComplexValue{{Value: "7", Display: "Dana Lee"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
		},
		{
			name: "desired slices and external id win",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				ExternalID:  "ext-new",
				Members:     []UserComplexValue{{Value: "8"}, {Value: "9"}},
				Roles:       []UserComplexValue{{Value: "other_role"}},
			},
			want: AccountGroupState{
				ID:          "101",
				DisplayName: "data-engineers",
				ExternalID:  "ext-new",
				Members:     []UserComplexValue{{Value: "8"}, {Value: "9"}},
				Roles:       []UserComplexValue{{Value: "other_role"}},
			},
		},
		{
			name: "empty desired slices keep current",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				Members:     []UserComplexValue{},
				Roles:       []UserComplexValue{},
			},
			want: current,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := current
			got := projectAccountGroupUpdate(&tt.desired, &before)
			assertExistTrue(t, got.Exist)
			if before.Exist != nil {
				t.Errorf("the current state must not be modified")
			}
			got.Exist = nil
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("projectAccountGroupUpdate = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestProjectAccountGroupUpdateMatchesRequest guards against projection
// drift: what-if must predict exactly what the update request would send.
func TestProjectAccountGroupUpdateMatchesRequest(t *testing.T) {
	full := &scim.AccountGroup{
		Id:          new("101"),
		DisplayName: new("data-engineers"),
		ExternalId:  new("ext-old"),
		Members:     []scim.AccountComplexValue{{Value: new("7")}},
		Roles:       []scim.AccountComplexValue{{Value: new("account_admin")}},
	}
	current := accountGroupToState(full)

	desiredStates := []AccountGroupState{
		{ID: "101"},
		{DisplayName: "platform-engineers"},
		{DisplayName: "data-engineers", ExternalID: "ext-new"},
		{DisplayName: "data-engineers", Members: []UserComplexValue{{Value: "8"}, {Value: "9"}}},
		{DisplayName: "data-engineers", Roles: []UserComplexValue{{Value: "other_role"}}},
	}

	for _, desired := range desiredStates {
		req := buildAccountGroupUpdateRequest(&desired, full)
		sent := accountGroupToState(&scim.AccountGroup{
			Id:          req.Id,
			DisplayName: req.DisplayName,
			ExternalId:  req.ExternalId,
			Members:     req.Members,
			Roles:       req.Roles,
		})
		projected := projectAccountGroupUpdate(&desired, &current)
		if !reflect.DeepEqual(projected, sent) {
			t.Errorf("desired %+v: projection %+v differs from request %+v", desired, projected, sent)
		}
	}
}

func TestComplexValueSet(t *testing.T) {
	tests := []struct {
		name string
		in   []UserComplexValue
		want []UserComplexValue
	}{
		{"nil stays nil", nil, nil},
		{"empty becomes nil", []UserComplexValue{}, nil},
		{
			name: "sorted by value and reduced to value",
			in: []UserComplexValue{
				{Value: "9", Display: "Zed"},
				{Value: "7", Display: "Dana Lee", Type: "direct", Primary: true},
			},
			want: []UserComplexValue{{Value: "7"}, {Value: "9"}},
		},
		{
			name: "duplicates collapse",
			in:   []UserComplexValue{{Value: "7"}, {Value: "7", Display: "Dana Lee"}},
			want: []UserComplexValue{{Value: "7"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := append([]UserComplexValue(nil), tt.in...)
			got := complexValueSet(tt.in)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("complexValueSet = %+v, want %+v", got, tt.want)
			}
			if len(in) > 0 && !reflect.DeepEqual(tt.in, in) {
				t.Errorf("the input slice must not be reordered: %+v", tt.in)
			}
		})
	}
}

func TestAccountGroupDiff(t *testing.T) {
	actual := AccountGroupState{
		ID:          "101",
		DisplayName: "data-engineers",
		ExternalID:  "ext-1",
		Members: []UserComplexValue{
			{Value: "9", Display: "Zed"},
			{Value: "7", Display: "Dana Lee"},
		},
		Roles: []UserComplexValue{{Value: "account_admin", Display: "Account admin"}},
	}
	actual.SetExist(true)

	tests := []struct {
		name    string
		desired AccountGroupState
		want    []string
	}{
		{
			name:    "display name only",
			desired: AccountGroupState{DisplayName: "data-engineers"},
			want:    nil,
		},
		{
			name: "members match regardless of order and server-populated fields",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				Members:     []UserComplexValue{{Value: "7"}, {Value: "9"}},
				Roles:       []UserComplexValue{{Value: "account_admin"}},
			},
			want: nil,
		},
		{
			name: "unset members are not compared",
			desired: AccountGroupState{
				ID:          "101",
				DisplayName: "data-engineers",
				ExternalID:  "ext-1",
			},
			want: nil,
		},
		{
			name: "a missing member is drift",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				Members:     []UserComplexValue{{Value: "7"}, {Value: "8"}, {Value: "9"}},
			},
			want: []string{"members"},
		},
		{
			name: "an extra member is drift",
			desired: AccountGroupState{
				DisplayName: "data-engineers",
				Members:     []UserComplexValue{{Value: "7"}},
			},
			want: []string{"members"},
		},
		{
			name: "scalars and roles differ",
			desired: AccountGroupState{
				DisplayName: "platform-engineers",
				ExternalID:  "ext-2",
				Roles:       []UserComplexValue{{Value: "other_role"}},
			},
			want: []string{"display_name", "external_id", "roles"},
		},
		{
			name: "_exist is never part of the diff",
			desired: func() AccountGroupState {
				s := AccountGroupState{DisplayName: "data-engineers"}
				s.SetExist(false)
				return s
			}(),
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := accountGroupDiff(tt.desired, actual)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("accountGroupDiff = %v, want %v", got, tt.want)
			}
		})
	}

	if len(actual.Members) != 2 || actual.Members[0].Value != "9" || actual.Members[0].Display != "Zed" {
		t.Errorf("accountGroupDiff must not modify the actual state: %+v", actual.Members)
	}
}

// accountComplexValues returns the value sub-attributes of account SCIM
// complex values, or nil for an empty slice.
func accountComplexValues(vals []scim.AccountComplexValue) []string {
	if len(vals) == 0 {
		return nil
	}
	out := make([]string, len(vals))
	for i, v := range vals {
		out[i] = deref(v.Value)
	}
	return out
}
