package resources

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/databricks/sdk-go/core/apierr"
)

func TestRawWorkspaceClientDo(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotAuth, gotContentType string
	var gotBody map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotQuery = r.Method, r.URL.Path, r.URL.RawQuery
		gotAuth, gotContentType = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		gotBody = nil
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
		}
		switch r.URL.Path {
		case "/api/2.0/workspace-conf":
			if r.Method == http.MethodPatch {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			_, _ = w.Write([]byte(`{"enableWebTerminal":"true"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"nope"}`))
		}
	}))
	defer server.Close()
	useTestProfile(t, server.URL)

	c, err := newRawWorkspaceClient()
	if err != nil {
		t.Fatalf("newRawWorkspaceClient: %v", err)
	}

	t.Run("get decodes the response and authenticates", func(t *testing.T) {
		result, err := getWorkspaceConf(t.Context(), c, []string{"enableWebTerminal"})
		if err != nil {
			t.Fatalf("getWorkspaceConf: %v", err)
		}
		if result["enableWebTerminal"] != "true" {
			t.Errorf("result = %v", result)
		}
		if gotMethod != http.MethodGet || gotPath != workspaceConfPath || gotQuery != "keys=enableWebTerminal" {
			t.Errorf("request = %s %s?%s", gotMethod, gotPath, gotQuery)
		}
		if gotAuth != "Bearer test-token" {
			t.Errorf("Authorization = %q, want the PAT from the environment", gotAuth)
		}
	})

	t.Run("patch sends a JSON body", func(t *testing.T) {
		err := c.do(t.Context(), http.MethodPatch, workspaceConfPath, nil, map[string]string{"enableWebTerminal": "false"}, nil)
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		if gotMethod != http.MethodPatch || gotContentType != "application/json" || gotBody["enableWebTerminal"] != "false" {
			t.Errorf("request = %s content-type=%q body=%v", gotMethod, gotContentType, gotBody)
		}
	})

	t.Run("error responses surface as API errors", func(t *testing.T) {
		err := c.do(t.Context(), http.MethodGet, "/api/2.0/missing", url.Values{}, nil, nil)
		if !isNotFound(err) {
			t.Errorf("err = %v, want not-found API error", err)
		}
		apiErr, ok := errors.AsType[*apierr.APIError](err)
		if !ok {
			t.Fatalf("err = %T, want *apierr.APIError", err)
		}
		if apiErr.HTTPMethod() != http.MethodGet || apiErr.HTTPPath() != "/api/2.0/missing" {
			t.Errorf("request = %s %s, want the failed request recorded", apiErr.HTTPMethod(), apiErr.HTTPPath())
		}
	})
}

func TestDecodeRawJSONResponse(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr error
		wantMsg string
		want    string
	}{
		{name: "empty body leaves out untouched", body: ""},
		{name: "json body is decoded", body: `{"k":"v"}`, want: "v"},
		{name: "html body is reported as html", body: "<html>login</html>", wantErr: errRawHTMLResponse},
		{name: "other garbage keeps the decode error", body: "not json", wantMsg: "failed to unmarshal response body"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out map[string]string
			err := decodeRawJSONResponse([]byte(tt.body), &out)
			switch {
			case tt.wantErr != nil:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
			case tt.wantMsg != "":
				if err == nil || !strings.Contains(err.Error(), tt.wantMsg) {
					t.Fatalf("err = %v, want it to contain %q", err, tt.wantMsg)
				}
			case err != nil:
				t.Fatalf("unexpected error: %v", err)
			}
			if out["k"] != tt.want {
				t.Errorf("out[k] = %q, want %q", out["k"], tt.want)
			}
		})
	}
}

func TestNewRawWorkspaceClientAddsScheme(t *testing.T) {
	useTestProfile(t, "adb-123.azuredatabricks.net")

	c, err := newRawWorkspaceClient()
	if err != nil {
		t.Fatalf("newRawWorkspaceClient: %v", err)
	}
	if c.host != "https://adb-123.azuredatabricks.net" {
		t.Errorf("host = %q, want https scheme added", c.host)
	}
}
