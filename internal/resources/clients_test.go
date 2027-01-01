package resources

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/databricks/sdk-go/core/apierr"
	"github.com/databricks/sdk-go/scim/v1"
)

// useTestProfile points the SDK's profile resolution at an empty config
// file (so the developer's ~/.databrickscfg never leaks into tests) and
// configures PAT authentication against host through the environment.
func useTestProfile(t *testing.T, host string) {
	t.Helper()
	cfg := filepath.Join(t.TempDir(), "databrickscfg")
	if err := os.WriteFile(cfg, []byte("[DEFAULT]\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	t.Setenv("DATABRICKS_CONFIG_FILE", cfg)
	t.Setenv("DATABRICKS_CONFIG_PROFILE", "")
	t.Setenv("DATABRICKS_HOST", host)
	t.Setenv("DATABRICKS_TOKEN", "test-token")
	t.Setenv("DATABRICKS_ACCOUNT_ID", "")
	t.Setenv("DATABRICKS_ACCOUNT_HOST", "")
}

func TestAccountClientOptions(t *testing.T) {
	useTestProfile(t, "https://adb-123.azuredatabricks.net")

	t.Run("no account host means default resolution", func(t *testing.T) {
		opts, err := accountClientOptions()
		if err != nil || opts != nil {
			t.Errorf("accountClientOptions() = (%v, %v), want (nil, nil)", opts, err)
		}
	})

	t.Run("account host overrides host and credential chain", func(t *testing.T) {
		t.Setenv("DATABRICKS_ACCOUNT_HOST", "https://accounts.azuredatabricks.net")
		t.Setenv("DATABRICKS_ACCOUNT_ID", "acc-1")

		opts, err := accountClientOptions()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(opts) != 2 {
			t.Fatalf("got %d options, want host + credentials", len(opts))
		}
		// The options must apply cleanly to a real client constructor.
		if _, err := accountClient(t.Context(), scim.NewClient); err != nil {
			t.Errorf("accountClient() error = %v", err)
		}
	})
}

func TestWorkspaceClientResolvesFromEnvironment(t *testing.T) {
	useTestProfile(t, "https://adb-123.azuredatabricks.net")

	if _, err := workspaceClient(t.Context(), scim.NewClient); err != nil {
		t.Errorf("workspaceClient() error = %v", err)
	}
}

func TestIsNotFound(t *testing.T) {
	notFound := apierr.FromHTTP(apierr.HTTPInput{StatusCode: http.StatusNotFound, Body: []byte(`{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"gone"}`)})
	if !isNotFound(notFound) {
		t.Error("404 API error must be reported as not found")
	}
	if !isNotFound(errors.Join(errors.New("wrapped"), notFound)) {
		t.Error("wrapped 404 must be reported as not found")
	}
	if isNotFound(apierr.FromHTTP(apierr.HTTPInput{StatusCode: http.StatusForbidden})) {
		t.Error("403 must not be reported as not found")
	}
	if isNotFound(errors.New("plain")) || isNotFound(nil) {
		t.Error("non-API errors and nil must not be reported as not found")
	}
}

func TestIsNotFoundBadRequest(t *testing.T) {
	apiError := func(status int, body string) error {
		return apierr.FromHTTP(apierr.HTTPInput{StatusCode: status, Body: []byte(body)})
	}
	tests := []struct {
		err  error
		name string
		want bool
	}{
		{apiError(http.StatusBadRequest, `{"error_code":"INVALID_PARAMETER_VALUE","message":"Cluster 0123-456789-abcdefgh does not exist"}`), "400 naming a missing cluster", true},
		{apiError(http.StatusBadRequest, `{"error_code":"BAD_REQUEST","message":"Policy not found"}`), "400 not found wording", true},
		{apiError(http.StatusBadRequest, `{"error_code":"INVALID_PARAMETER_VALUE","message":"Invalid node type"}`), "400 for an invalid value", false},
		{apiError(http.StatusUnauthorized, `{"message":"Credential was not sent or was of an unsupported type"}`), "401", false},
		{apiError(http.StatusForbidden, `{"error_code":"PERMISSION_DENIED","message":"User does not have USE CATALOG or the catalog does not exist"}`), "403 mentioning a missing object", false},
		{apiError(http.StatusTooManyRequests, `{"message":"Too many requests"}`), "429", false},
		{apiError(http.StatusInternalServerError, `{"message":"backend not found"}`), "500 not found wording", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isNotFound(tt.err); got != tt.want {
				t.Errorf("isNotFound() = %v, want %v", got, tt.want)
			}
		})
	}
}
