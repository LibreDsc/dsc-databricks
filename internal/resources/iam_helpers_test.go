package resources

import (
	"reflect"
	"slices"
	"testing"

	"github.com/databricks/sdk-go/scim/v1"
)

func TestComplexValueRoundTrip(t *testing.T) {
	in := []UserComplexValue{
		{Value: "workspace-access", Display: "Workspace", Type: "entitlement", Primary: true},
		{Value: "databricks-sql-access"},
	}

	converted := toScimComplexValues(in)
	if len(converted) != len(in) {
		t.Fatalf("toScimComplexValues length = %d, want %d", len(converted), len(in))
	}
	// Zero values become nil pointers so the SDK omits them on the wire.
	if converted[1].Display != nil || converted[1].Type != nil || converted[1].Primary != nil {
		t.Errorf("zero fields must map to nil pointers: %+v", converted[1])
	}

	back := fromScimComplexValues(converted)
	if !reflect.DeepEqual(back, in) {
		t.Errorf("round trip mismatch: got %+v, want %+v", back, in)
	}
}

func TestComplexValueEmptyToNil(t *testing.T) {
	if got := toScimComplexValues(nil); got != nil {
		t.Errorf("toScimComplexValues(nil) = %v, want nil", got)
	}
	if got := toScimComplexValues([]UserComplexValue{}); got != nil {
		t.Errorf("toScimComplexValues(empty) = %v, want nil", got)
	}
	if got := fromScimComplexValues(nil); got != nil {
		t.Errorf("fromScimComplexValues(nil) = %v, want nil", got)
	}
	if got := fromScimComplexValues([]scim.ComplexValue{}); got != nil {
		t.Errorf("fromScimComplexValues(empty) = %v, want nil", got)
	}
}

func TestAccountComplexValueRoundTrip(t *testing.T) {
	in := []UserComplexValue{
		{Value: "user@example.com", Primary: true},
		{Value: "arn:aws:iam::123:instance-profile/x", Type: "role"},
	}

	converted := toScimAccountComplexValues(in)
	if len(converted) != len(in) || deref(converted[0].Value) != "user@example.com" {
		t.Fatalf("toScimAccountComplexValues = %+v", converted)
	}

	back := fromScimAccountComplexValues(converted)
	if !reflect.DeepEqual(back, in) {
		t.Errorf("round trip mismatch: got %+v, want %+v", back, in)
	}
	if toScimAccountComplexValues(nil) != nil || fromScimAccountComplexValues(nil) != nil {
		t.Error("empty input must map to nil")
	}
}

func TestScimFilterEq(t *testing.T) {
	if got := deref(scimFilterEq("userName", "u@example.com")); got != `userName eq "u@example.com"` {
		t.Errorf("scimFilterEq = %q", got)
	}
}

func TestUserToUpdateRequest(t *testing.T) {
	user := &scim.User{
		Id:          new("123"),
		UserName:    new("user@example.com"),
		DisplayName: new("Test User"),
		Active:      new(false),
		ExternalId:  new("ext-1"),
		Schemas:     []scim.UserSchema{"urn:ietf:params:scim:schemas:core:2.0:User"},
		Emails:      []scim.ComplexValue{{Value: new("user@example.com"), Primary: new(true)}},
	}

	req := userToUpdateRequest(user)

	if deref(req.Id) != "123" || deref(req.UserName) != "user@example.com" || deref(req.DisplayName) != "Test User" {
		t.Errorf("identity fields not copied: %+v", req)
	}
	if deref(req.ExternalId) != "ext-1" {
		t.Errorf("ExternalId = %v, want ext-1", req.ExternalId)
	}
	if !reflect.DeepEqual(req.Emails, user.Emails) {
		t.Errorf("Emails not copied")
	}
	// Active=false must survive JSON serialization on the SCIM PUT.
	if req.Active == nil || *req.Active {
		t.Errorf("Active = %v, want explicit false", req.Active)
	}

	// A user without an active flag still sends an explicit value.
	if req := userToUpdateRequest(&scim.User{Id: new("1")}); req.Active == nil {
		t.Error("Active must always be sent on update")
	}
}

func TestAccountUserToUpdateRequest(t *testing.T) {
	user := &scim.AccountUser{
		Id:          new("456"),
		UserName:    new("acct@example.com"),
		DisplayName: new("Account User"),
		Active:      new(false),
	}

	req := accountUserToUpdateRequest(user)

	if deref(req.Id) != "456" || deref(req.UserName) != "acct@example.com" || deref(req.DisplayName) != "Account User" {
		t.Errorf("identity fields not copied: %+v", req)
	}
	if req.Active == nil || *req.Active {
		t.Errorf("Active = %v, want explicit false", req.Active)
	}
}

func TestUserToCreateRequestOmitsZeroValues(t *testing.T) {
	state := UserState{UserName: "u@example.com"}

	req := state.toCreateRequest()

	if deref(req.UserName) != "u@example.com" {
		t.Errorf("UserName = %v", req.UserName)
	}
	if req.Id != nil || req.DisplayName != nil || req.Active != nil || req.Emails != nil {
		t.Errorf("zero values must be omitted: %+v", req)
	}
}

func TestSetNestedEnum(t *testing.T) {
	props := map[string]any{
		"entitlements": map[string]any{
			"items": map[string]any{
				"properties": map[string]any{
					"value": map[string]any{"type": "string"},
				},
			},
		},
	}

	setNestedEnum(props, "entitlements", "value", []string{"a", "b"})

	value := props["entitlements"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)["value"].(map[string]any)
	enum, ok := value["enum"].([]string)
	if !ok || !slices.Equal(enum, []string{"a", "b"}) {
		t.Errorf("enum = %v, want [a b]", value["enum"])
	}

	// Missing property paths must be a no-op, not a panic.
	setNestedEnum(props, "missing", "value", []string{"a"})
	setNestedEnum(props, "entitlements", "missing", []string{"a"})
}
