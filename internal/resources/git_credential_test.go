package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/gitcredentials/v1"
)

func gitCredentialFixture(id int64, provider, name string, isDefault bool) gitcredentials.Credential {
	return gitcredentials.Credential{
		CredentialId:         new(id),
		GitProvider:          new(provider),
		Name:                 optional(name),
		IsDefaultForProvider: new(isDefault),
	}
}

func TestValidateGitCredentialIdentity(t *testing.T) {
	tests := []struct {
		name    string
		state   GitCredentialState
		wantErr bool
	}{
		{name: "credential id", state: GitCredentialState{CredentialID: 42}},
		{name: "git provider", state: GitCredentialState{GitProvider: "gitHub"}},
		{name: "both", state: GitCredentialState{CredentialID: 42, GitProvider: "gitHub"}},
		{name: "name alone does not identify", state: GitCredentialState{Name: "ci"}, wantErr: true},
		{name: "empty", state: GitCredentialState{}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGitCredentialIdentity(&tt.state)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil {
				return
			}
			var exitErr *dsc.ExitCodeError
			if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
				t.Errorf("err = %v, want an invalid-input exit code error", err)
			}
		})
	}
}

func TestGitCredentialKey(t *testing.T) {
	tests := []struct {
		want  string
		state GitCredentialState
	}{
		{want: "credential_id=42", state: GitCredentialState{CredentialID: 42, GitProvider: "gitHub", Name: "ci"}},
		{want: "git_provider=gitHub", state: GitCredentialState{GitProvider: "gitHub"}},
		{want: "git_provider=gitHub name=ci", state: GitCredentialState{GitProvider: "gitHub", Name: "ci"}},
	}
	for _, tt := range tests {
		if got := gitCredentialKey(&tt.state); got != tt.want {
			t.Errorf("gitCredentialKey(%+v) = %q, want %q", tt.state, got, tt.want)
		}
	}
}

func TestGitCredentialToState(t *testing.T) {
	c := &gitcredentials.Credential{
		CredentialId:         new(int64(42)),
		GitProvider:          new("gitHub"),
		GitUsername:          new("octocat"),
		GitEmail:             new("octocat@example.com"),
		Name:                 new("ci"),
		IsDefaultForProvider: new(true),
	}

	state := gitCredentialToState(c, 7)

	want := GitCredentialState{
		CredentialID:         42,
		GitProvider:          "gitHub",
		GitUsername:          "octocat",
		GitEmail:             "octocat@example.com",
		Name:                 "ci",
		IsDefaultForProvider: true,
		PrincipalID:          7,
	}
	want.SetExist(true)
	if !reflect.DeepEqual(state, want) {
		t.Errorf("state = %+v, want %+v", state, want)
	}
	if state.PersonalAccessToken != "" {
		t.Errorf("the write-only token must never be populated")
	}
}

func TestFindGitCredential(t *testing.T) {
	creds := []gitcredentials.Credential{
		gitCredentialFixture(1, "gitHub", "personal", false),
		gitCredentialFixture(2, "gitHub", "work", true),
		gitCredentialFixture(3, "gitLab", "", true),
		gitCredentialFixture(4, "bitbucketCloud", "a", false),
		gitCredentialFixture(5, "bitbucketCloud", "b", false),
	}

	tests := []struct {
		name     string
		provider string
		credName string
		wantID   int64 // 0 means no match
		wantErr  bool
	}{
		{name: "single credential for provider", provider: "gitLab", wantID: 3},
		{name: "provider is case-insensitive", provider: "GITLAB", wantID: 3},
		{name: "several credentials pick the default", provider: "gitHub", wantID: 2},
		{name: "name narrows the provider", provider: "gitHub", credName: "personal", wantID: 1},
		{name: "name of another provider does not match", provider: "gitLab", credName: "work"},
		{name: "unknown name", provider: "gitHub", credName: "nope"},
		{name: "unknown provider", provider: "awsCodeCommit"},
		{name: "several credentials without a default are ambiguous", provider: "bitbucketCloud", wantErr: true},
		{name: "name resolves the ambiguity", provider: "bitbucketCloud", credName: "b", wantID: 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := findGitCredential(creds, tt.provider, tt.credName)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			var gotID int64
			if got != nil {
				gotID = deref(got.CredentialId)
			}
			if gotID != tt.wantID {
				t.Errorf("credential id = %d, want %d", gotID, tt.wantID)
			}
		})
	}

	t.Run("empty list", func(t *testing.T) {
		got, err := findGitCredential(nil, "gitHub", "")
		if got != nil || err != nil {
			t.Errorf("got %+v, %v; want nil, nil", got, err)
		}
	})
}

func TestBuildGitCredentialCreateRequest(t *testing.T) {
	t.Run("empty values are omitted", func(t *testing.T) {
		req := buildGitCredentialCreateRequest(&GitCredentialState{GitProvider: "gitHub"})
		if deref(req.GitProvider) != "gitHub" {
			t.Errorf("GitProvider = %v, want gitHub", req.GitProvider)
		}
		if req.GitUsername != nil || req.GitEmail != nil || req.PersonalAccessToken != nil ||
			req.Name != nil || req.IsDefaultForProvider != nil || req.PrincipalId != nil {
			t.Errorf("unset fields must be nil: %+v", req)
		}
	})

	t.Run("all fields are mapped", func(t *testing.T) {
		req := buildGitCredentialCreateRequest(&GitCredentialState{
			GitProvider:          "gitHub",
			GitUsername:          "octocat",
			GitEmail:             "octocat@example.com",
			PersonalAccessToken:  "token",
			Name:                 "ci",
			IsDefaultForProvider: true,
			PrincipalID:          7,
		})
		if deref(req.GitUsername) != "octocat" || deref(req.GitEmail) != "octocat@example.com" ||
			deref(req.PersonalAccessToken) != "token" || deref(req.Name) != "ci" ||
			!deref(req.IsDefaultForProvider) || deref(req.PrincipalId) != 7 {
			t.Errorf("fields not mapped: %+v", req)
		}
	})
}

func TestBuildGitCredentialUpdateRequest(t *testing.T) {
	current := GitCredentialState{CredentialID: 42, GitProvider: "gitHub", Name: "ci", IsDefaultForProvider: true}

	t.Run("id and provider come from the current state", func(t *testing.T) {
		req := buildGitCredentialUpdateRequest(&GitCredentialState{GitProvider: "GITHUB"}, &current)
		if deref(req.Id) != 42 {
			t.Errorf("Id = %v, want 42", req.Id)
		}
		if deref(req.GitProvider) != "gitHub" {
			t.Errorf("GitProvider = %v, want the current provider", req.GitProvider)
		}
		if req.GitUsername != nil || req.GitEmail != nil || req.PersonalAccessToken != nil ||
			req.Name != nil || req.PrincipalId != nil {
			t.Errorf("unset fields must be nil so they keep their server-side value: %+v", req)
		}
	})

	t.Run("is_default_for_provider false is never sent", func(t *testing.T) {
		req := buildGitCredentialUpdateRequest(&GitCredentialState{GitProvider: "gitHub"}, &current)
		if req.IsDefaultForProvider != nil {
			t.Errorf("IsDefaultForProvider = %v, want nil (the API rejects false)", *req.IsDefaultForProvider)
		}
	})

	t.Run("desired fields are mapped", func(t *testing.T) {
		req := buildGitCredentialUpdateRequest(&GitCredentialState{
			GitProvider:          "gitHub",
			GitUsername:          "octocat",
			GitEmail:             "octocat@example.com",
			PersonalAccessToken:  "rotated",
			Name:                 "renamed",
			IsDefaultForProvider: true,
			PrincipalID:          7,
		}, &current)
		if deref(req.GitUsername) != "octocat" || deref(req.GitEmail) != "octocat@example.com" ||
			deref(req.PersonalAccessToken) != "rotated" || deref(req.Name) != "renamed" ||
			!deref(req.IsDefaultForProvider) || deref(req.PrincipalId) != 7 {
			t.Errorf("fields not mapped: %+v", req)
		}
	})
}

func TestProjectGitCredentialCreate(t *testing.T) {
	desired := GitCredentialState{
		CredentialID:        99,
		GitProvider:         "gitHub",
		GitUsername:         "octocat",
		PersonalAccessToken: "token",
		Name:                "ci",
	}

	t.Run("first credential for the provider becomes the default", func(t *testing.T) {
		projected := projectGitCredentialCreate(&desired, true)
		if projected.CredentialID != 0 {
			t.Errorf("CredentialID = %d, want 0 (server-computed)", projected.CredentialID)
		}
		if projected.PersonalAccessToken != "" {
			t.Errorf("the write-only token must not be projected")
		}
		if !projected.IsDefaultForProvider {
			t.Errorf("IsDefaultForProvider = false, want true for the first credential")
		}
		if projected.GitProvider != "gitHub" || projected.GitUsername != "octocat" || projected.Name != "ci" {
			t.Errorf("desired fields not carried: %+v", projected)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("additional credential keeps the desired default flag", func(t *testing.T) {
		if projected := projectGitCredentialCreate(&desired, false); projected.IsDefaultForProvider {
			t.Errorf("IsDefaultForProvider = true, want false")
		}
		withDefault := desired
		withDefault.IsDefaultForProvider = true
		if projected := projectGitCredentialCreate(&withDefault, false); !projected.IsDefaultForProvider {
			t.Errorf("IsDefaultForProvider = false, want true")
		}
	})

	if desired.Exist != nil || desired.CredentialID != 99 || desired.PersonalAccessToken != "token" {
		t.Errorf("projection must not mutate desired: %+v", desired)
	}
}

func TestProjectGitCredentialUpdate(t *testing.T) {
	current := GitCredentialState{
		CredentialID: 42,
		GitProvider:  "gitHub",
		GitUsername:  "old-user",
		GitEmail:     "old@example.com",
		Name:         "old-name",
		PrincipalID:  7,
	}
	current.SetExist(true)

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		desired := GitCredentialState{GitProvider: "GITHUB", PersonalAccessToken: "rotated"}
		projected := projectGitCredentialUpdate(&desired, &current)
		if !reflect.DeepEqual(projected, current) {
			t.Errorf("projected = %+v, want %+v", projected, current)
		}
	})

	t.Run("non-empty desired fields win", func(t *testing.T) {
		desired := GitCredentialState{
			GitProvider:          "gitHub",
			GitUsername:          "new-user",
			GitEmail:             "new@example.com",
			Name:                 "new-name",
			IsDefaultForProvider: true,
		}
		projected := projectGitCredentialUpdate(&desired, &current)
		if projected.GitUsername != "new-user" || projected.GitEmail != "new@example.com" ||
			projected.Name != "new-name" || !projected.IsDefaultForProvider {
			t.Errorf("desired overlay failed: %+v", projected)
		}
		if projected.CredentialID != 42 || projected.GitProvider != "gitHub" || projected.PrincipalID != 7 {
			t.Errorf("identity must carry over from current: %+v", projected)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("default flag is never projected back to false", func(t *testing.T) {
		isDefault := current
		isDefault.IsDefaultForProvider = true
		projected := projectGitCredentialUpdate(&GitCredentialState{GitProvider: "gitHub"}, &isDefault)
		if !projected.IsDefaultForProvider {
			t.Errorf("IsDefaultForProvider = false, want true (false is never sent)")
		}
	})
}

func TestNormalizeGitCredentialDesired(t *testing.T) {
	actual := GitCredentialState{CredentialID: 42, GitProvider: "gitHub", GitUsername: "octocat", Name: "ci"}
	actual.SetExist(true)

	t.Run("token and provider casing are not drift", func(t *testing.T) {
		desired := GitCredentialState{GitProvider: "GITHUB", GitUsername: "octocat", PersonalAccessToken: "token"}
		norm := normalizeGitCredentialDesired(&desired, &actual)
		if diff := dsc.CompareStates(norm, actual); len(diff) != 0 {
			t.Errorf("diff = %v, want none", diff)
		}
		if desired.PersonalAccessToken != "token" || desired.GitProvider != "GITHUB" {
			t.Errorf("normalization must not mutate desired: %+v", desired)
		}
	})

	t.Run("real drift is still reported", func(t *testing.T) {
		desired := GitCredentialState{GitProvider: "gitHub", GitUsername: "someone-else", PersonalAccessToken: "token"}
		norm := normalizeGitCredentialDesired(&desired, &actual)
		diff := dsc.CompareStates(norm, actual)
		if !reflect.DeepEqual(diff, []string{"git_username"}) {
			t.Errorf("diff = %v, want [git_username]", diff)
		}
	})

	t.Run("a different provider is drift", func(t *testing.T) {
		desired := GitCredentialState{CredentialID: 42, GitProvider: "gitLab"}
		norm := normalizeGitCredentialDesired(&desired, &actual)
		diff := dsc.CompareStates(norm, actual)
		if !reflect.DeepEqual(diff, []string{"git_provider"}) {
			t.Errorf("diff = %v, want [git_provider]", diff)
		}
	})
}

func TestGitCredentialExportName(t *testing.T) {
	tests := []struct {
		want  string
		state GitCredentialState
	}{
		{want: "gitHub/ci", state: GitCredentialState{CredentialID: 42, GitProvider: "gitHub", Name: "ci"}},
		{want: "gitHub", state: GitCredentialState{CredentialID: 42, GitProvider: "gitHub"}},
		{want: "42", state: GitCredentialState{CredentialID: 42}},
		{want: "", state: GitCredentialState{}},
	}
	for _, tt := range tests {
		if got := tt.state.ExportName(); got != tt.want {
			t.Errorf("ExportName(%+v) = %q, want %q", tt.state, got, tt.want)
		}
	}
}

// TestGitCredentialTokenIsSecure pins the handling of the token as a secure
// value: both input forms are accepted, and the value never leaves in the
// clear through JSON output or formatting.
func TestGitCredentialTokenIsSecure(t *testing.T) {
	const token = "ghp_super-secret-canary"

	for name, input := range map[string]string{
		"plain string":   `{"git_provider":"gitHub","personal_access_token":"` + token + `"}`,
		"secure wrapper": `{"git_provider":"gitHub","personal_access_token":{"secureString":"` + token + `"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var state GitCredentialState
			if err := json.Unmarshal([]byte(input), &state); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			if state.PersonalAccessToken.Value() != token {
				t.Errorf("token = %q, want the input value", state.PersonalAccessToken.Value())
			}
			if req := buildGitCredentialCreateRequest(&state); deref(req.PersonalAccessToken) != token {
				t.Errorf("the create request must carry the token")
			}
		})
	}

	state := GitCredentialState{GitProvider: "gitHub", PersonalAccessToken: token}

	t.Run("output uses the secure wrapper", func(t *testing.T) {
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatalf("marshal failed: %v", err)
		}
		if !strings.Contains(string(raw), `"personal_access_token":{"secureString":"`+token+`"}`) {
			t.Errorf("json = %s, want the token in the wrapper form the engine redacts", raw)
		}
	})

	t.Run("an empty token is omitted", func(t *testing.T) {
		raw, err := json.Marshal(GitCredentialState{GitProvider: "gitHub"})
		if err != nil {
			t.Fatalf("marshal failed: %v", err)
		}
		if strings.Contains(string(raw), "personal_access_token") {
			t.Errorf("json = %s, want no token property", raw)
		}
	})

	t.Run("formatting does not print the token", func(t *testing.T) {
		for _, text := range []string{fmt.Sprintf("%v", state), fmt.Sprintf("%+v", state), fmt.Sprint(state.PersonalAccessToken)} {
			if strings.Contains(text, token) {
				t.Errorf("formatted state leaks the token: %s", text)
			}
		}
	})

	t.Run("projections never carry the token", func(t *testing.T) {
		current := GitCredentialState{CredentialID: 42, GitProvider: "gitHub"}
		current.SetExist(true)
		if projected := projectGitCredentialCreate(&state, true); !projected.PersonalAccessToken.IsEmpty() {
			t.Errorf("create projection carries the token")
		}
		if projected := projectGitCredentialUpdate(&state, &current); !projected.PersonalAccessToken.IsEmpty() {
			t.Errorf("update projection carries the token")
		}
	})
}

func TestGitCredentialSchemaTokenIsWriteOnly(t *testing.T) {
	schema, err := dsc.GenerateSchema[GitCredentialState](gitCredentialConfig().SchemaOptions)
	if err != nil {
		t.Fatalf("schema generation failed: %v", err)
	}
	props, _ := schema["properties"].(map[string]any)
	token, ok := props["personal_access_token"].(map[string]any)
	if !ok {
		t.Fatalf("personal_access_token missing from the schema: %v", props)
	}
	if token["writeOnly"] != true {
		t.Errorf("personal_access_token must be writeOnly: %v", token)
	}
	// Either a plain string or the engine's secure wrapper object validates.
	if branches, ok := token["anyOf"].([]any); !ok || len(branches) != 2 {
		t.Errorf("personal_access_token must accept a string or a secure string: %v", token)
	}
	if _, required := schema["required"]; required {
		t.Errorf("no property is required, so an export filter is a valid instance: %v", schema["required"])
	}
}

// TestGitCredentialExportFilter pins what Export does with the filter
// properties the API cannot apply: they narrow the listed credentials the way
// the engine filters an export.
func TestGitCredentialExportFilter(t *testing.T) {
	credentials := []GitCredentialState{
		gitCredentialToState(new(gitCredentialFixture(1, "gitHub", "personal", false)), 0),
		gitCredentialToState(new(gitCredentialFixture(2, "gitHub", "work", true)), 0),
		gitCredentialToState(new(gitCredentialFixture(3, "gitLab", "", true)), 0),
		gitCredentialToState(new(gitCredentialFixture(4, "gitHubEnterprise", "work-ghe", false)), 0),
	}

	tests := []struct {
		name   string
		want   []int64
		filter GitCredentialState
	}{
		{name: "no filter keeps everything", want: []int64{1, 2, 3, 4}},
		{name: "provider is case-insensitive and exact", filter: GitCredentialState{GitProvider: "GITHUB"}, want: []int64{1, 2}},
		{name: "provider wildcard", filter: GitCredentialState{GitProvider: "gitHub*"}, want: []int64{1, 2, 4}},
		{name: "name", filter: GitCredentialState{Name: "work"}, want: []int64{2}},
		{name: "name wildcard", filter: GitCredentialState{Name: "work*"}, want: []int64{2, 4}},
		{name: "a name filter skips unnamed credentials", filter: GitCredentialState{Name: "*"}, want: []int64{1, 2, 4}},
		{name: "credential id", filter: GitCredentialState{CredentialID: 3}, want: []int64{3}},
		{name: "default for provider", filter: GitCredentialState{IsDefaultForProvider: true}, want: []int64{2, 3}},
		{name: "properties combine", filter: GitCredentialState{GitProvider: "gitHub", IsDefaultForProvider: true}, want: []int64{2}},
		{name: "the token is never compared", filter: GitCredentialState{GitProvider: "gitLab", PersonalAccessToken: "token"}, want: []int64{3}},
		{name: "nothing matches", filter: GitCredentialState{GitProvider: "awsCodeCommit"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []int64
			for i := range credentials {
				if matchesExportFilter(&tt.filter, &credentials[i], "personal_access_token") {
					got = append(got, credentials[i].CredentialID)
				}
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("matched credential ids = %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("the owning principal of the request matches its own results", func(t *testing.T) {
		filter := GitCredentialState{PrincipalID: 7, GitProvider: "gitLab"}
		state := gitCredentialToState(new(gitCredentialFixture(3, "gitLab", "", true)), filter.PrincipalID)
		if !matchesExportFilter(&filter, &state, "personal_access_token") {
			t.Errorf("a credential listed for principal 7 must match a filter for principal 7")
		}
	})
}
