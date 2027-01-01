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
	if _, closed := value["enum"]; closed {
		t.Errorf("the value list must be open, but the field has a closed enum: %v", value["enum"])
	}
	if value["type"] != "string" {
		t.Errorf("type = %v, want string", value["type"])
	}
	assertOpenEnum(t, value["anyOf"], []string{"a", "b"})

	// Missing property paths must be a no-op, not a panic.
	setNestedEnum(props, "missing", "value", []string{"a"})
	setNestedEnum(props, "entitlements", "missing", []string{"a"})
}

// assertOpenEnum checks that anyOf is the open enumeration openEnum builds:
// the known values next to a branch that accepts any string.
func assertOpenEnum(t *testing.T, anyOf any, want []string) {
	t.Helper()
	branches, ok := anyOf.([]any)
	if !ok || len(branches) != 2 {
		t.Fatalf("anyOf = %v, want two branches", anyOf)
	}
	known, ok := branches[0].(map[string]any)
	if !ok {
		t.Fatalf("first branch = %v, want the known values", branches[0])
	}
	if enum, ok := known["enum"].([]string); !ok || !slices.Equal(enum, want) {
		t.Errorf("known values = %v, want %v", known["enum"], want)
	}
	if open, ok := branches[1].(map[string]any); !ok || open["type"] != "string" || len(open) != 1 {
		t.Errorf("second branch = %v, want any string", branches[1])
	}
}

func TestSetNestedEnumReplacesClosedEnum(t *testing.T) {
	value := map[string]any{"type": "string", "enum": []string{"stale"}}
	props := map[string]any{
		"entitlements": map[string]any{
			"items": map[string]any{"properties": map[string]any{"value": value}},
		},
	}

	setNestedEnum(props, "entitlements", "value", []string{"a"})

	if _, closed := value["enum"]; closed {
		t.Errorf("a closed enum must not survive: %v", value)
	}
	assertOpenEnum(t, value["anyOf"], []string{"a"})
}

func TestIdentityKey(t *testing.T) {
	tests := []struct{ name, id, want string }{
		{name: "alice@example.com", id: "42", want: "user_name=alice@example.com"},
		{name: "alice@example.com", want: "user_name=alice@example.com"},
		{id: "42", want: "id=42"},
	}
	for _, tt := range tests {
		if got := identityKey("user_name", tt.name, tt.id); got != tt.want {
			t.Errorf("identityKey(%q, %q) = %q, want %q", tt.name, tt.id, got, tt.want)
		}
	}
}

func TestWildcardMatch(t *testing.T) {
	tests := []struct {
		pattern, text string
		want          bool
	}{
		{"github", "gitHub", true},
		{"gitHub", "gitHubEnterprise", false},
		{"git*", "gitHubEnterprise", true},
		{"*Enterprise", "gitHubEnterprise", true},
		{"*hub*", "gitHubEnterprise", true},
		{"g*t*b", "gitHub", true},
		{"*", "", true},
		{"*", "anything", true},
		{"**", "anything", true},
		{"", "", true},
		{"", "x", false},
		{"a*b", "axyz", false},
		{"data-*", "DATA-engineers", true},
		{"*@example.com", "alice@example.com", true},
		{"*@example.com", "alice@example.org", false},
		{"ünï*", "ÜNÏcode", true},
	}
	for _, tt := range tests {
		if got := wildcardMatch(tt.pattern, tt.text); got != tt.want {
			t.Errorf("wildcardMatch(%q, %q) = %v, want %v", tt.pattern, tt.text, got, tt.want)
		}
	}
}

func TestMatchesExportFilter(t *testing.T) {
	type nested struct {
		Kind string `json:"kind,omitempty"`
		Size int64  `json:"size,omitempty"`
	}
	type state struct {
		Nested  *nested  `json:"nested,omitempty"`
		Name    string   `json:"name,omitempty"`
		Secret  string   `json:"secret,omitempty"`
		Tags    []string `json:"tags,omitempty"`
		Items   []nested `json:"items,omitempty"`
		ID      int64    `json:"id,omitempty"`
		Enabled bool     `json:"enabled,omitempty"`
	}
	actual := state{
		Name:    "Data-Engineers",
		ID:      9007199254740993, // beyond float64 precision: numbers must compare exactly
		Enabled: true,
		Tags:    []string{"prod", "eu-west"},
		Items:   []nested{{Kind: "a", Size: 1}, {Kind: "b", Size: 2}},
		Nested:  &nested{Kind: "inner", Size: 7},
	}

	tests := []struct {
		name   string
		skip   []string
		filter state
		want   bool
	}{
		{name: "empty filter matches everything", want: true},
		{name: "string is case-insensitive", filter: state{Name: "data-engineers"}, want: true},
		{name: "string wildcard", filter: state{Name: "data-*"}, want: true},
		{name: "string mismatch", filter: state{Name: "analysts"}},
		{name: "exact number", filter: state{ID: 9007199254740993}, want: true},
		{name: "neighbouring number does not match", filter: state{ID: 9007199254740992}},
		{name: "boolean", filter: state{Enabled: true}, want: true},
		{name: "properties combine with AND", filter: state{Name: "data-*", ID: 1}},
		{name: "every array element must be present", filter: state{Tags: []string{"PROD", "eu-*"}}, want: true},
		{name: "a missing array element fails", filter: state{Tags: []string{"prod", "us-east"}}},
		{name: "array of objects matches partially", filter: state{Items: []nested{{Kind: "b"}}}, want: true},
		{name: "array of objects mismatch", filter: state{Items: []nested{{Kind: "b", Size: 1}}}},
		{name: "nested object matches partially", filter: state{Nested: &nested{Kind: "INNER"}}, want: true},
		{name: "nested object mismatch", filter: state{Nested: &nested{Size: 8}}},
		{name: "a property the state does not carry fails", filter: state{Secret: "x"}},
		{name: "skipped properties are not compared", filter: state{Secret: "x", Name: "data-*"}, skip: []string{"secret"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchesExportFilter(&tt.filter, &actual, tt.skip...); got != tt.want {
				t.Errorf("matchesExportFilter() = %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("values that are not JSON objects never match", func(t *testing.T) {
		if matchesExportFilter("not an object", &actual) || matchesExportFilter(&state{}, 42) {
			t.Errorf("a non-object filter or state must not match")
		}
	})
}
