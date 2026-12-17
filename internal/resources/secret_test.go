package resources

import (
	"errors"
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
