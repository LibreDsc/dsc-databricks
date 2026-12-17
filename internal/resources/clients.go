package resources

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"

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

// isNotFound reports whether err is a Databricks API not-found error. Both
// the canonical error code and the raw HTTP status are checked: Databricks
// APIs answer 404 with service-specific error codes (RESOURCE_DOES_NOT_EXIST,
// ...) that the SDK does not map to codes.NotFound.
func isNotFound(err error) bool {
	if apierr.Code(err) == codes.NotFound {
		return true
	}
	var apiErr *apierr.APIError
	return errors.As(err, &apiErr) && apiErr.HTTPStatusCode() == http.StatusNotFound
}
