package resources

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/auth/credentials"
	"github.com/databricks/sdk-go/core/apierr"
)

// matchExitCode returns the code of the first rule matching err, or 0.
func matchExitCode(err error) dsc.ExitCode {
	for _, rule := range databricksExitCodes() {
		if rule.Matches(err) {
			return rule.Code
		}
	}
	return 0
}

func TestDatabricksExitCodes(t *testing.T) {
	apiError := func(status int) error {
		return apierr.FromHTTP(apierr.HTTPInput{StatusCode: status, Body: []byte(`{"message":"x"}`)})
	}
	tests := []struct {
		err  error
		name string
		want dsc.ExitCode
	}{
		{fmt.Errorf("failed to list: %w", credentials.ErrNoAuthConfigured), "no credentials", exitAuthentication},
		{apiError(http.StatusUnauthorized), "401", exitAuthentication},
		{apiError(http.StatusForbidden), "403", exitPermissionDenied},
		{apiError(http.StatusConflict), "409", exitConflict},
		{apiError(http.StatusTooManyRequests), "429", exitRateLimited},
		{apiError(http.StatusNotFound), "404", exitAPINotFound},
		{apiError(http.StatusBadRequest), "400", exitBadRequest},
		{apiError(http.StatusUnprocessableEntity), "422", exitBadRequest},
		{apiError(http.StatusInternalServerError), "500", exitServerError},
		{fmt.Errorf("failed: %w", apiError(http.StatusServiceUnavailable)), "503 wrapped", exitServerError},
		{errors.New("boom"), "plain error", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchExitCode(tt.err); got != tt.want {
				t.Errorf("exit code = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestDatabricksExitCodesAreDescribedAndDistinct(t *testing.T) {
	seen := map[dsc.ExitCode]bool{}
	for _, rule := range databricksExitCodes() {
		if rule.Description == "" {
			t.Errorf("exit code %d has no description", rule.Code)
		}
		if rule.Code <= dsc.ExitNotFound {
			t.Errorf("exit code %d collides with the codes the rdk reserves", rule.Code)
		}
		if seen[rule.Code] {
			t.Errorf("exit code %d is defined twice", rule.Code)
		}
		seen[rule.Code] = true
	}
}
