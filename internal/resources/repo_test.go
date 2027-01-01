package resources

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/databricks/sdk-go/core/apierr"
)

func TestRepoAliasPath(t *testing.T) {
	tests := []struct {
		path string
		want string
	}{
		{"/Repos/user@example.com/my-repo", "/Workspace/Repos/user@example.com/my-repo"},
		{"/Workspace/Repos/user@example.com/my-repo", "/Repos/user@example.com/my-repo"},
		{"/Workspace/Users/user@example.com/repo", "/Users/user@example.com/repo"},
	}

	for _, tt := range tests {
		if got := repoAliasPath(tt.path); got != tt.want {
			t.Errorf("repoAliasPath(%q) = %q, want %q", tt.path, got, tt.want)
		}
	}
}

// TestNotARepo pins which repos/get failures mean "this object is not a Git
// folder" and which leave the question open.
func TestNotARepo(t *testing.T) {
	apiError := func(status int, body string) error {
		return apierr.FromHTTP(apierr.HTTPInput{StatusCode: status, Body: []byte(body)})
	}
	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "404", err: apiError(http.StatusNotFound, `{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"Repo could not be found"}`), want: true},
		{name: "400 for an object that is not a repo", err: apiError(http.StatusBadRequest, `{"error_code":"INVALID_PARAMETER_VALUE","message":"Invalid repo ID"}`), want: true},
		{name: "wrapped 404", err: fmt.Errorf("lookup: %w", apiError(http.StatusNotFound, `{"message":"gone"}`)), want: true},
		{name: "401", err: apiError(http.StatusUnauthorized, `{"message":"no credentials"}`), want: false},
		{name: "403", err: apiError(http.StatusForbidden, `{"error_code":"PERMISSION_DENIED","message":"denied"}`), want: false},
		{name: "429", err: apiError(http.StatusTooManyRequests, `{"message":"slow down"}`), want: false},
		{name: "500", err: apiError(http.StatusInternalServerError, `{"message":"boom"}`), want: false},
		{name: "network error", err: errors.New("dial tcp: connection refused"), want: false},
		{name: "nil", err: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := notARepo(tt.err); got != tt.want {
				t.Errorf("notARepo() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRepoExportName(t *testing.T) {
	tests := []struct {
		want  string
		state RepoState
	}{
		{state: RepoState{Path: "/Repos/user@example.com/my-repo", URL: "https://github.com/org/my-repo", ID: 42}, want: "/Repos/user@example.com/my-repo"},
		{state: RepoState{Path: "/Workspace/Users/user@example.com/repo"}, want: "/Workspace/Users/user@example.com/repo"},
		{state: RepoState{}, want: ""},
	}
	for _, tt := range tests {
		if got := tt.state.ExportName(); got != tt.want {
			t.Errorf("ExportName() = %q, want %q", got, tt.want)
		}
	}
}

// TestRepoDeleteWhatIfValidation: the what-if delete rejects a missing path
// like Delete does, before any client is created.
func TestRepoDeleteWhatIfValidation(t *testing.T) {
	h := &RepoHandler{}
	ctx := context.Background()

	messages, err := h.DeleteWhatIf(ctx, RepoState{URL: "https://github.com/org/repo"})
	assertInvalidInputContains(t, err, "path")
	if messages != nil {
		t.Errorf("messages = %v, want none on a validation error", messages)
	}
	assertInvalidInputContains(t, h.Delete(ctx, RepoState{}), "path")
}
