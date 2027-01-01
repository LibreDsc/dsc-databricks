package resources

import (
	"errors"
	"net/http"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/auth/credentials"
	"github.com/databricks/sdk-go/core/apierr"
)

// Exit codes for failures of the Databricks API, on top of the codes the rdk
// defines (0-6). They are advertised in every manifest. The engine shows the
// description of the exit code next to the failure, and it is the only detail
// it shows when it hides the resource's own messages because the input
// carries a secret.
const (
	exitAuthentication   dsc.ExitCode = 10
	exitPermissionDenied dsc.ExitCode = 11
	exitConflict         dsc.ExitCode = 12
	exitBadRequest       dsc.ExitCode = 13
	exitRateLimited      dsc.ExitCode = 14
	exitServerError      dsc.ExitCode = 15
	exitAPINotFound      dsc.ExitCode = 16
)

// databricksExitCodes returns the exit code rules shared by every resource,
// extension, and action in this binary.
func databricksExitCodes() []dsc.ExitCodeRule {
	return []dsc.ExitCodeRule{
		{
			Code:        exitAuthentication,
			Description: "Databricks authentication failed or no credentials are configured",
			Matches: func(err error) bool {
				return errors.Is(err, credentials.ErrNoAuthConfigured) || apiStatusIs(err, http.StatusUnauthorized)
			},
		},
		{
			Code:        exitPermissionDenied,
			Description: "The Databricks API denied permission for the request",
			Matches:     func(err error) bool { return apiStatusIs(err, http.StatusForbidden) },
		},
		{
			Code:        exitConflict,
			Description: "The Databricks object already exists or is in a conflicting state",
			Matches:     func(err error) bool { return apiStatusIs(err, http.StatusConflict) },
		},
		{
			Code:        exitRateLimited,
			Description: "The Databricks API rate limit was reached",
			Matches:     func(err error) bool { return apiStatusIs(err, http.StatusTooManyRequests) },
		},
		{
			Code:        exitAPINotFound,
			Description: "The Databricks API did not find an object the request depends on",
			Matches:     func(err error) bool { return apiStatusIs(err, http.StatusNotFound) },
		},
		{
			Code:        exitBadRequest,
			Description: "The Databricks API rejected the request as invalid",
			Matches: func(err error) bool {
				status, ok := apiStatus(err)
				return ok && status >= 400 && status < 500
			},
		},
		{
			Code:        exitServerError,
			Description: "The Databricks API is unavailable or returned a server error",
			Matches: func(err error) bool {
				status, ok := apiStatus(err)
				return ok && status >= 500
			},
		},
	}
}

// apiStatus returns the HTTP status of a Databricks API error.
func apiStatus(err error) (int, bool) {
	var apiErr *apierr.APIError
	if !errors.As(err, &apiErr) {
		return 0, false
	}
	return apiErr.HTTPStatusCode(), true
}

func apiStatusIs(err error, status int) bool {
	got, ok := apiStatus(err)
	return ok && got == status
}
