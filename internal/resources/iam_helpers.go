package resources

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/databricks/sdk-go/scim/v1"
)

// UserComplexValue represents a SCIM complex value (used for emails, entitlements, roles).
type UserComplexValue struct {
	Value   string `json:"value" description:"The value of the entry."`
	Display string `json:"display,omitempty" description:"The display name of the entry."`
	Type    string `json:"type,omitempty" description:"The type of the entry."`
	Primary bool   `json:"primary,omitempty" description:"Indicates if this is the primary entry."`
}

// scimFilterEq renders a SCIM equality filter for a single attribute.
func scimFilterEq(attribute, value string) *string {
	return new(attribute + " eq \"" + value + "\"")
}

// toScimComplexValues converts UserComplexValue slices to scim.ComplexValue
// slices. Zero values become nil pointers so they are omitted on the wire.
func toScimComplexValues(vals []UserComplexValue) []scim.ComplexValue {
	if len(vals) == 0 {
		return nil
	}
	out := make([]scim.ComplexValue, len(vals))
	for i, v := range vals {
		out[i] = scim.ComplexValue{
			Value:   optional(v.Value),
			Display: optional(v.Display),
			Type:    optional(v.Type),
			Primary: optional(v.Primary),
		}
	}
	return out
}

// fromScimComplexValues converts scim.ComplexValue slices to UserComplexValue slices.
func fromScimComplexValues(vals []scim.ComplexValue) []UserComplexValue {
	if len(vals) == 0 {
		return nil
	}
	out := make([]UserComplexValue, len(vals))
	for i, v := range vals {
		out[i] = UserComplexValue{
			Value:   deref(v.Value),
			Display: deref(v.Display),
			Type:    deref(v.Type),
			Primary: deref(v.Primary),
		}
	}
	return out
}

// toScimAccountComplexValues is toScimComplexValues for the account SCIM API,
// whose AccountComplexValue type is structurally identical to ComplexValue.
func toScimAccountComplexValues(vals []UserComplexValue) []scim.AccountComplexValue {
	converted := toScimComplexValues(vals)
	if converted == nil {
		return nil
	}
	out := make([]scim.AccountComplexValue, len(converted))
	for i, v := range converted {
		out[i] = scim.AccountComplexValue(v)
	}
	return out
}

// fromScimAccountComplexValues converts account SCIM complex values to
// UserComplexValue slices.
func fromScimAccountComplexValues(vals []scim.AccountComplexValue) []UserComplexValue {
	if len(vals) == 0 {
		return nil
	}
	converted := make([]scim.ComplexValue, len(vals))
	for i, v := range vals {
		converted[i] = scim.ComplexValue(v)
	}
	return fromScimComplexValues(converted)
}

// identityKey renders how a SCIM principal is identified in log and what-if
// messages: by its readable name when there is one, otherwise by its ID.
// nameProperty is the property the name comes from, such as "user_name".
func identityKey(nameProperty, name, id string) string {
	if name != "" {
		return nameProperty + "=" + name
	}
	return "id=" + id
}

// openEnum returns the anyOf branches of an open string enumeration: the
// known values, for tooling to suggest, next to a branch that accepts any
// string.
//
// The DSC engine validates the state a resource returns against the instance
// schema, not just its input. A closed enum on a value the service hands back
// would make get and export fail as soon as the service returns a value this
// list does not know yet, so such lists only document the values.
func openEnum(values []string) []any {
	return []any{
		map[string]any{"enum": values},
		map[string]any{"type": "string"},
	}
}

// setNestedEnum documents the known values of a field inside an
// array-of-objects schema property as an open enumeration (see openEnum).
func setNestedEnum(props map[string]any, arrayProp, fieldName string, enumValues []string) {
	arraySchema, ok := props[arrayProp].(map[string]any)
	if !ok {
		return
	}
	items, ok := arraySchema["items"].(map[string]any)
	if !ok {
		return
	}
	itemProps, ok := items["properties"].(map[string]any)
	if !ok {
		return
	}
	fieldSchema, ok := itemProps[fieldName].(map[string]any)
	if !ok {
		return
	}
	delete(fieldSchema, "enum")
	fieldSchema["anyOf"] = openEnum(enumValues)
}

// matchesExportFilter reports whether an exported state matches an export
// filter. Resources whose Export filters natively (dsc.ExportFilterNative)
// use it for the filter properties the API cannot apply, so that a native
// filter behaves like the filtering the DSC engine does itself for every
// other resource:
//
//   - every property the filter sets has to match (AND);
//   - strings compare case-insensitively and * matches any run of characters;
//   - an object matches when every property it sets matches;
//   - an array matches when each of its elements matches some element of the
//     state's array;
//   - numbers, booleans and null have to be equal.
//
// A property counts as set when it appears in the JSON form of the filter, so
// the zero value of an omitempty field is not compared. Properties named in
// skip are left out; use it for write-only properties, which no state
// carries.
func matchesExportFilter(filter, state any, skip ...string) bool {
	want, ok := jsonObject(filter)
	if !ok {
		return false
	}
	got, ok := jsonObject(state)
	if !ok {
		return false
	}
	for _, name := range skip {
		delete(want, name)
	}
	return filterObjectMatches(got, want)
}

// jsonObject returns the JSON object form of v, keeping numbers exact.
func jsonObject(v any) (map[string]any, bool) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		return nil, false
	}
	return object, true
}

func filterObjectMatches(actual, expected map[string]any) bool {
	for name, want := range expected {
		got, ok := actual[name]
		if !ok || !filterValueMatches(got, want) {
			return false
		}
	}
	return true
}

func filterValueMatches(actual, expected any) bool {
	switch want := expected.(type) {
	case string:
		got, ok := actual.(string)
		return ok && wildcardMatch(want, got)
	case map[string]any:
		got, ok := actual.(map[string]any)
		return ok && filterObjectMatches(got, want)
	case []any:
		got, ok := actual.([]any)
		if !ok {
			return false
		}
		for _, element := range want {
			if !slices.ContainsFunc(got, func(candidate any) bool { return filterValueMatches(candidate, element) }) {
				return false
			}
		}
		return true
	default:
		// json.Number, bool and nil are comparable.
		return actual == expected
	}
}

// wildcardMatch reports whether text matches pattern, ignoring case; * in the
// pattern matches any run of characters, including none.
func wildcardMatch(pattern, text string) bool {
	p := []rune(strings.ToLower(pattern))
	t := []rune(strings.ToLower(text))

	pi, ti := 0, 0
	star, starText := -1, 0
	for ti < len(t) {
		switch {
		case pi < len(p) && p[pi] == '*':
			star, starText = pi, ti
			pi++
		case pi < len(p) && p[pi] == t[ti]:
			pi++
			ti++
		case star >= 0:
			// Let the last * take one more character and try again.
			starText++
			pi, ti = star+1, starText
		default:
			return false
		}
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}
