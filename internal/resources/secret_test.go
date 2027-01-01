package resources

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/secrets/v1"
)

func TestBuildPutSecretRequest(t *testing.T) {
	t.Run("string value", func(t *testing.T) {
		req, err := buildPutSecretRequest(&SecretState{Scope: "s", Key: "k", StringValue: "v"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deref(req.Scope) != "s" || deref(req.Key) != "k" {
			t.Errorf("identity fields not mapped: %+v", req)
		}
		value, ok := req.Value.(*secrets.PutSecretRequest_Value_StringValue)
		if !ok || value.StringValue != "v" {
			t.Errorf("Value = %#v, want string_value v", req.Value)
		}
	})

	t.Run("bytes value is decoded from base64", func(t *testing.T) {
		req, err := buildPutSecretRequest(&SecretState{Scope: "s", Key: "k", BytesValue: "aGVsbG8="})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		value, ok := req.Value.(*secrets.PutSecretRequest_Value_BytesValue)
		if !ok || string(value.BytesValue) != "hello" {
			t.Errorf("Value = %#v, want decoded bytes_value", req.Value)
		}
	})

	t.Run("string wins over bytes", func(t *testing.T) {
		req, err := buildPutSecretRequest(&SecretState{Scope: "s", Key: "k", StringValue: "v", BytesValue: "aGVsbG8="})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if _, ok := req.Value.(*secrets.PutSecretRequest_Value_StringValue); !ok {
			t.Errorf("Value = %#v, want string_value", req.Value)
		}
	})

	t.Run("invalid base64 is an input error", func(t *testing.T) {
		_, err := buildPutSecretRequest(&SecretState{Scope: "s", Key: "k", BytesValue: "not base64!"})
		var exitErr *dsc.ExitCodeError
		if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
			t.Errorf("err = %v, want exit code %d", err, dsc.ExitInvalidInput)
		}
	})
}

// TestSecretStateAcceptsSecureInput: both value properties take a plain
// string or the engine's secure wrapper, and the put request carries the
// secret either way.
func TestSecretStateAcceptsSecureInput(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantBytes string
		wantText  string
	}{
		{name: "plain string_value", input: `{"scope":"s","key":"k","string_value":"v"}`, wantText: "v"},
		{name: "wrapped string_value", input: `{"scope":"s","key":"k","string_value":{"secureString":"v"}}`, wantText: "v"},
		{name: "plain bytes_value", input: `{"scope":"s","key":"k","bytes_value":"aGVsbG8="}`, wantBytes: "hello"},
		{name: "wrapped bytes_value", input: `{"scope":"s","key":"k","bytes_value":{"secureString":"aGVsbG8="}}`, wantBytes: "hello"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var state SecretState
			if err := json.Unmarshal([]byte(tt.input), &state); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			req, err := buildPutSecretRequest(&state)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			switch value := req.Value.(type) {
			case *secrets.PutSecretRequest_Value_StringValue:
				if value.StringValue != tt.wantText || tt.wantBytes != "" {
					t.Errorf("string_value = %q, want %q", value.StringValue, tt.wantText)
				}
			case *secrets.PutSecretRequest_Value_BytesValue:
				if string(value.BytesValue) != tt.wantBytes || tt.wantText != "" {
					t.Errorf("bytes_value = %q, want %q", value.BytesValue, tt.wantBytes)
				}
			default:
				t.Errorf("Value = %#v, want a value", req.Value)
			}
		})
	}
}

// TestSecretSchemaMarksValuesWriteOnly: the value properties are secure
// strings in the schema, so the engine masks them and accepts the wrapper a
// secureString parameter produces.
func TestSecretSchemaMarksValuesWriteOnly(t *testing.T) {
	schema, err := dsc.GenerateSchema[SecretState](secretConfig().SchemaOptions)
	if err != nil {
		t.Fatalf("GenerateSchema: %v", err)
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	var doc struct {
		Properties map[string]struct {
			AnyOf     []json.RawMessage `json:"anyOf"`
			WriteOnly bool              `json:"writeOnly"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal schema: %v", err)
	}
	for _, name := range []string{"string_value", "bytes_value"} {
		prop, ok := doc.Properties[name]
		if !ok {
			t.Errorf("%s missing from the schema", name)
			continue
		}
		if !prop.WriteOnly {
			t.Errorf("%s must be writeOnly", name)
		}
		if len(prop.AnyOf) != 2 || !strings.Contains(string(prop.AnyOf[1]), "secureString") {
			t.Errorf("%s must accept a string or the secureString wrapper, got %s", name, prop.AnyOf)
		}
	}
	for _, name := range []string{"scope", "key"} {
		if doc.Properties[name].WriteOnly {
			t.Errorf("%s must not be writeOnly", name)
		}
	}
}

// TestSecretConfigDeclaresPretest guards the deliberate exception documented
// in secretConfig: without it the engine's pre-test would stop Set from ever
// rewriting an existing secret.
func TestSecretConfigDeclaresPretest(t *testing.T) {
	if !secretConfig().ImplementsPretest {
		t.Error("secretConfig must set ImplementsPretest so every set writes the secret")
	}
	for name, cfg := range map[string]dsc.ResourceConfig{"SecretScope": secretScopeConfig(), "SecretAcl": secretAclConfig()} {
		if cfg.ImplementsPretest {
			t.Errorf("%s must leave the pre-test to the engine", name)
		}
	}
}

// TestSecretSetWhatIf covers the prediction, which needs no client: the same
// input validation as Set, and a projected state that never carries the
// secret (it looks like the state Set returns from Get).
func TestSecretSetWhatIf(t *testing.T) {
	h := &SecretHandler{}
	ctx := context.Background()

	t.Run("projection drops the secret", func(t *testing.T) {
		for _, desired := range []SecretState{
			{Scope: "s", Key: "k", StringValue: "super-secret"},
			{Scope: "s", Key: "k", BytesValue: "aGVsbG8="},
		} {
			projected, err := h.SetWhatIf(ctx, desired)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if projected.Scope != "s" || projected.Key != "k" {
				t.Errorf("projected = %+v", projected)
			}
			if !projected.StringValue.IsEmpty() || !projected.BytesValue.IsEmpty() {
				t.Error("the projected state must not carry the secret value")
			}
			assertExistTrue(t, projected.Exist)
			raw, err := json.Marshal(projected)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if strings.Contains(string(raw), "super-secret") || strings.Contains(string(raw), "secureString") {
				t.Errorf("projected output leaks a value: %s", raw)
			}
		}
	})

	invalid := []struct {
		name    string
		state   SecretState
		message string
	}{
		{name: "missing scope", state: SecretState{Key: "k", StringValue: "v"}, message: "scope"},
		{name: "missing key", state: SecretState{Scope: "s", StringValue: "v"}, message: "key"},
		{name: "missing value", state: SecretState{Scope: "s", Key: "k"}, message: "string_value or bytes_value"},
		{name: "bytes_value not base64", state: SecretState{Scope: "s", Key: "k", BytesValue: "not base64!"}, message: "base64"},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			_, err := h.SetWhatIf(ctx, tt.state)
			assertInvalidInputContains(t, err, tt.message)
		})
	}
}

func TestSecretExportNames(t *testing.T) {
	tests := []struct {
		name  string
		namer dsc.ExportNamer
		want  string
	}{
		{name: "secret", namer: SecretState{Scope: "app", Key: "api-key"}, want: "app/api-key"},
		{name: "secret without key", namer: SecretState{Scope: "app"}, want: "app"},
		{name: "secret pointer", namer: &SecretState{Scope: "app", Key: "api-key"}, want: "app/api-key"},
		{name: "scope", namer: SecretScopeState{Scope: "app", BackendType: "DATABRICKS"}, want: "app"},
		{name: "acl", namer: SecretAclState{Scope: "app", Principal: "data-engineers", Permission: "READ"}, want: "app/data-engineers"},
		{name: "acl for a user", namer: SecretAclState{Scope: "app", Principal: "user@example.com"}, want: "app/user@example.com"},
		{name: "empty acl", namer: SecretAclState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.namer.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestSecretDeleteWhatIfValidation: the what-if delete rejects the same
// incomplete identities as Delete, before any client is created.
func TestSecretDeleteWhatIfValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("secret", func(t *testing.T) {
		h := &SecretHandler{}
		for message, state := range map[string]SecretState{
			"scope": {Key: "k"},
			"key":   {Scope: "s"},
		} {
			messages, err := h.DeleteWhatIf(ctx, state)
			assertInvalidInputContains(t, err, message)
			if messages != nil {
				t.Errorf("messages = %v, want none on a validation error", messages)
			}
			assertInvalidInputContains(t, h.Delete(ctx, state), message)
		}
	})

	t.Run("scope", func(t *testing.T) {
		h := &SecretScopeHandler{}
		messages, err := h.DeleteWhatIf(ctx, SecretScopeState{})
		assertInvalidInputContains(t, err, "scope")
		if messages != nil {
			t.Errorf("messages = %v, want none on a validation error", messages)
		}
		assertInvalidInputContains(t, h.Delete(ctx, SecretScopeState{}), "scope")
	})

	t.Run("acl", func(t *testing.T) {
		h := &SecretAclHandler{}
		for message, state := range map[string]SecretAclState{
			"scope":     {Principal: "p"},
			"principal": {Scope: "s"},
		} {
			messages, err := h.DeleteWhatIf(ctx, state)
			assertInvalidInputContains(t, err, message)
			if messages != nil {
				t.Errorf("messages = %v, want none on a validation error", messages)
			}
			assertInvalidInputContains(t, h.Delete(ctx, state), message)
		}
	})
}
