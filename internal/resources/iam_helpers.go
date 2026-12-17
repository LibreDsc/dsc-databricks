package resources

import (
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

// setNestedEnum sets an enum constraint on a value property inside an array-of-objects schema property.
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
	fieldSchema["enum"] = enumValues
}
