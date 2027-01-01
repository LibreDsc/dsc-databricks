package resources

import (
	"reflect"
	"testing"

	"github.com/databricks/sdk-go/scim/v1"
)

func TestAccountServicePrincipalToState(t *testing.T) {
	sp := &scim.AccountServicePrincipal{
		Id:            new("123"),
		DisplayName:   new("ci-deployer"),
		ApplicationId: new("11111111-2222-3333-4444-555555555555"),
		ExternalId:    new("ext-1"),
		Active:        new(true),
		Roles:         []scim.AccountComplexValue{{Value: new("account_admin")}},
	}

	state := accountServicePrincipalToState(sp)

	want := AccountServicePrincipalState{
		ID:            "123",
		DisplayName:   "ci-deployer",
		ApplicationID: "11111111-2222-3333-4444-555555555555",
		ExternalID:    "ext-1",
		Active:        true,
		Roles:         []UserComplexValue{{Value: "account_admin"}},
	}
	want.SetExist(true)
	if !reflect.DeepEqual(state, want) {
		t.Errorf("state = %+v, want %+v", state, want)
	}
	assertExistTrue(t, state.Exist)
}

func TestAccountServicePrincipalToStateEmpty(t *testing.T) {
	state := accountServicePrincipalToState(&scim.AccountServicePrincipal{})
	if state.ID != "" || state.DisplayName != "" || state.Active || state.Roles != nil {
		t.Errorf("empty service principal must convert to zero values: %+v", state)
	}
	assertExistTrue(t, state.Exist)
}

func TestBuildAccountServicePrincipalCreateRequest(t *testing.T) {
	t.Run("zero values are omitted", func(t *testing.T) {
		req := buildAccountServicePrincipalCreateRequest(&AccountServicePrincipalState{DisplayName: "sp"})
		if deref(req.DisplayName) != "sp" {
			t.Errorf("DisplayName = %v, want sp", req.DisplayName)
		}
		if req.Active != nil || req.ApplicationId != nil || req.ExternalId != nil || req.Roles != nil || req.Id != nil {
			t.Errorf("unset fields must be nil so the server applies its defaults: %+v", req)
		}
	})

	t.Run("all fields are mapped", func(t *testing.T) {
		req := buildAccountServicePrincipalCreateRequest(&AccountServicePrincipalState{
			DisplayName:   "sp",
			ApplicationID: "app-id",
			ExternalID:    "ext-id",
			Active:        true,
			Roles:         []UserComplexValue{{Value: "account_admin"}},
		})
		if deref(req.ApplicationId) != "app-id" || deref(req.ExternalId) != "ext-id" || !deref(req.Active) {
			t.Errorf("fields not mapped: %+v", req)
		}
		if len(req.Roles) != 1 || deref(req.Roles[0].Value) != "account_admin" {
			t.Errorf("Roles = %+v, want one account_admin role", req.Roles)
		}
	})
}

func TestBuildAccountServicePrincipalUpdateRequest(t *testing.T) {
	full := &scim.AccountServicePrincipal{
		Id:            new("123"),
		DisplayName:   new("old-name"),
		ApplicationId: new("old-app"),
		ExternalId:    new("old-ext"),
		Active:        new(true),
		Roles:         []scim.AccountComplexValue{{Value: new("account_admin")}},
	}

	t.Run("empty desired fields keep the current representation", func(t *testing.T) {
		req := buildAccountServicePrincipalUpdateRequest(&AccountServicePrincipalState{Active: true}, full)
		if deref(req.Id) != "123" || deref(req.DisplayName) != "old-name" || deref(req.ApplicationId) != "old-app" || deref(req.ExternalId) != "old-ext" {
			t.Errorf("current values not carried over: %+v", req)
		}
		if len(req.Roles) != 1 || deref(req.Roles[0].Value) != "account_admin" {
			t.Errorf("Roles = %+v, want the current roles", req.Roles)
		}
	})

	t.Run("non-empty desired fields win", func(t *testing.T) {
		req := buildAccountServicePrincipalUpdateRequest(&AccountServicePrincipalState{
			DisplayName:   "new-name",
			ApplicationID: "new-app",
			ExternalID:    "new-ext",
			Active:        true,
			Roles:         []UserComplexValue{{Value: "other"}},
		}, full)
		if deref(req.DisplayName) != "new-name" || deref(req.ApplicationId) != "new-app" || deref(req.ExternalId) != "new-ext" {
			t.Errorf("desired overlay failed: %+v", req)
		}
		if len(req.Roles) != 1 || deref(req.Roles[0].Value) != "other" {
			t.Errorf("Roles = %+v, want the desired roles", req.Roles)
		}
	})

	t.Run("active false is always sent", func(t *testing.T) {
		req := buildAccountServicePrincipalUpdateRequest(&AccountServicePrincipalState{DisplayName: "old-name"}, full)
		if req.Active == nil || *req.Active {
			t.Errorf("Active = %v, want an explicit false", req.Active)
		}
	})

	t.Run("full is not mutated", func(t *testing.T) {
		buildAccountServicePrincipalUpdateRequest(&AccountServicePrincipalState{DisplayName: "new-name"}, full)
		if deref(full.DisplayName) != "old-name" || !deref(full.Active) {
			t.Errorf("builder must not mutate the object read from the API: %+v", full)
		}
	})
}

func TestProjectAccountServicePrincipalCreate(t *testing.T) {
	desired := AccountServicePrincipalState{
		ID:          "should-be-dropped",
		DisplayName: "sp",
		Active:      true,
		Roles:       []UserComplexValue{{Value: "account_admin"}},
	}

	projected := projectAccountServicePrincipalCreate(&desired)

	if projected.ID != "" {
		t.Errorf("ID = %q, want empty (server-assigned)", projected.ID)
	}
	if projected.ApplicationID != "" {
		t.Errorf("ApplicationID = %q, want empty (generated by Databricks)", projected.ApplicationID)
	}
	if projected.DisplayName != "sp" || !projected.Active || len(projected.Roles) != 1 {
		t.Errorf("desired fields not carried: %+v", projected)
	}
	assertExistTrue(t, projected.Exist)
	if desired.Exist != nil || desired.ID != "should-be-dropped" {
		t.Errorf("projection must not mutate desired: %+v", desired)
	}
}

func TestProjectAccountServicePrincipalUpdate(t *testing.T) {
	current := AccountServicePrincipalState{
		ID:            "123",
		DisplayName:   "old-name",
		ApplicationID: "old-app",
		ExternalID:    "old-ext",
		Active:        true,
		Roles:         []UserComplexValue{{Value: "account_admin"}},
	}
	current.SetExist(true)

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		desired := AccountServicePrincipalState{DisplayName: "old-name", Active: true}
		projected := projectAccountServicePrincipalUpdate(&desired, &current)
		if !reflect.DeepEqual(projected, current) {
			t.Errorf("projected = %+v, want %+v", projected, current)
		}
	})

	t.Run("non-empty desired fields win", func(t *testing.T) {
		desired := AccountServicePrincipalState{
			DisplayName:   "new-name",
			ApplicationID: "new-app",
			ExternalID:    "new-ext",
			Active:        true,
			Roles:         []UserComplexValue{{Value: "other"}},
		}
		projected := projectAccountServicePrincipalUpdate(&desired, &current)
		if projected.DisplayName != "new-name" || projected.ApplicationID != "new-app" || projected.ExternalID != "new-ext" {
			t.Errorf("desired overlay failed: %+v", projected)
		}
		if len(projected.Roles) != 1 || projected.Roles[0].Value != "other" {
			t.Errorf("Roles = %+v, want the desired roles", projected.Roles)
		}
		if projected.ID != "123" {
			t.Errorf("ID = %q, want the current id", projected.ID)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("active always comes from desired", func(t *testing.T) {
		desired := AccountServicePrincipalState{DisplayName: "old-name"}
		projected := projectAccountServicePrincipalUpdate(&desired, &current)
		if projected.Active {
			t.Errorf("Active = true, want false (Set always sends active)")
		}
	})
}
