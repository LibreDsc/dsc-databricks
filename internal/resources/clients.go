package resources

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/databricks/sdk-go/auth/credentials"
	"github.com/databricks/sdk-go/core/apierr"
	"github.com/databricks/sdk-go/core/apierr/codes"
	"github.com/databricks/sdk-go/core/profiles"
	"github.com/databricks/sdk-go/options/client"
)

// clientConstructor is the NewClient signature shared by every module of the
// modular Databricks SDK (github.com/databricks/sdk-go/<api>/vN).
type clientConstructor[T any] func(context.Context, ...client.Option) (*T, error)

// workspaceClient creates a client for a workspace-level API module, e.g.
// workspaceClient(ctx, clusters.NewClient). Authentication and the host are
// resolved by the SDK (environment variables, .databrickscfg, or provider
// auth).
func workspaceClient[T any](ctx context.Context, newClient clientConstructor[T]) (*T, error) {
	logDebug(MsgCreatingWorkspaceClient)
	c, err := newClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create Databricks client: %w", err)
	}
	return c, nil
}

// accountClient creates a client for an account-level API module, honoring
// DATABRICKS_ACCOUNT_HOST when set. The account ID comes from
// DATABRICKS_ACCOUNT_ID or the .databrickscfg profile.
func accountClient[T any](ctx context.Context, newClient clientConstructor[T]) (*T, error) {
	logDebug(MsgCreatingAccountClient)
	opts, err := accountClientOptions()
	if err != nil {
		return nil, fmt.Errorf("failed to create Databricks account client: %w", err)
	}
	a, err := newClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create Databricks account client: %w", err)
	}
	return a, nil
}

// accountClientOptions returns the client options for the account console.
// When DATABRICKS_ACCOUNT_HOST is set, both the API calls and the credential
// chain (OAuth token endpoints are host-specific) are pointed at it; the
// remaining profile values (account ID, client ID/secret, token) still come
// from the usual profile and environment resolution.
func accountClientOptions() ([]client.Option, error) {
	host := os.Getenv("DATABRICKS_ACCOUNT_HOST")
	if host == "" {
		return nil, nil
	}
	profile, err := profiles.Resolve(profiles.WithDefaultProfile(), profiles.WithEnv())
	if err != nil {
		return nil, err
	}
	profile.Host = host
	return []client.Option{
		client.WithHost(host),
		client.WithCredentials(credentials.NewDefaultCredentials(credentials.DefaultCredentialsOptions{Profile: profile})),
	}, nil
}

// isNotFound reports whether err is the Databricks API saying that the
// requested object does not exist. Only an answer from the API counts: a
// failure to reach or authenticate to the workspace, a permission error, a
// throttled request, or a server error says nothing about whether the object
// exists, and must be returned to the caller as an error instead of being
// reported as _exist:false.
//
// Both the canonical error code and the raw HTTP status are checked:
// Databricks APIs answer 404 with service-specific error codes
// (RESOURCE_DOES_NOT_EXIST, ...) that the SDK does not map to codes.NotFound.
// A few get-by-ID endpoints answer 400 for an ID that does not exist (for
// example clusters/get: INVALID_PARAMETER_VALUE "Cluster 0123 does not
// exist"); those count when the message says so.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	if apierr.Code(err) == codes.NotFound {
		return true
	}
	var apiErr *apierr.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.HTTPStatusCode() {
	case http.StatusNotFound:
		return true
	case http.StatusBadRequest:
		return messageSaysMissing(apiErr.Message())
	default:
		return false
	}
}

// missingPhrases are the wordings Databricks APIs use in a 400 answer for an
// object that does not exist.
var missingPhrases = []string{"does not exist", "doesn't exist", "not found", "cannot find", "can't find", "no such"}

func messageSaysMissing(message string) bool {
	lower := strings.ToLower(message)
	for _, phrase := range missingPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}
