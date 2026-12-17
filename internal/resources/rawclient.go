package resources

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/databricks/sdk-go/auth"
	"github.com/databricks/sdk-go/auth/credentials"
	"github.com/databricks/sdk-go/core/apierr"
	"github.com/databricks/sdk-go/core/clientinfo"
	"github.com/databricks/sdk-go/core/profiles"
)

// rawWorkspaceClient issues JSON requests against workspace REST endpoints
// that have no module in the modular Databricks SDK yet (currently only
// /api/2.0/workspace-conf). The host and credentials are resolved through the
// same profile and environment chain the generated clients use.
type rawWorkspaceClient struct {
	httpClient  *http.Client
	credentials auth.Credentials
	host        string
}

func newRawWorkspaceClient() (*rawWorkspaceClient, error) {
	logDebug(MsgCreatingWorkspaceClient)
	profile, err := profiles.Resolve(profiles.WithDefaultProfile(), profiles.WithEnv())
	if err != nil {
		return nil, fmt.Errorf("failed to create Databricks client: %w", err)
	}
	host := profile.Host
	if host == "" {
		return nil, fmt.Errorf("failed to create Databricks client: no host configured (set DATABRICKS_HOST or a .databrickscfg profile)")
	}
	if !strings.Contains(host, "://") {
		host = "https://" + host
	}
	return &rawWorkspaceClient{
		httpClient:  &http.Client{Transport: http.DefaultTransport},
		credentials: credentials.NewDefaultCredentials(credentials.DefaultCredentialsOptions{Profile: profile}),
		host:        host,
	}, nil
}

// do performs one request. query is appended to the URL, body (when non-nil)
// is marshaled as JSON, and out (when non-nil) receives the decoded response.
// Non-2xx responses surface as *apierr.APIError, so isNotFound works on them.
func (c *rawWorkspaceClient) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	base, err := url.Parse(c.host)
	if err != nil {
		return err
	}
	base.Path = path
	base.RawQuery = query.Encode()

	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, base.String(), payload)
	if err != nil {
		return err
	}
	headers, err := c.credentials.AuthHeaders(ctx)
	if err != nil {
		return err
	}
	for _, h := range headers {
		req.Header.Set(h.Key, h.Value)
	}
	req.Header.Set("User-Agent", clientinfo.Default().String())
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	// Passing the request records its method and path on the APIError, like
	// the generated clients do.
	if apiErr := apierr.FromHTTP(apierr.HTTPInput{
		Request:    req,
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
		Body:       data,
	}); apiErr != nil {
		return apiErr
	}
	if out == nil {
		return nil
	}
	return decodeRawJSONResponse(data, out)
}

// errRawHTMLResponse is returned for a successful response whose body is an
// HTML page, such as a login page that a proxy serves in place of the API.
var errRawHTMLResponse = errors.New("received HTML response instead of JSON")

// decodeRawJSONResponse decodes a successful response body into out, mirroring
// the generated clients: an empty body (e.g. a 204) leaves out untouched, and a
// body that is not JSON and starts with "<" is reported as HTML.
func decodeRawJSONResponse(body []byte, out any) error {
	if len(body) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		if _, ok := errors.AsType[*json.SyntaxError](err); ok && body[0] == '<' {
			return errRawHTMLResponse
		}
		return fmt.Errorf("failed to unmarshal response body: %w", err)
	}
	return nil
}
