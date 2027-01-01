package resources

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/gitcredentials/v1"
)

// GitCredentialState represents the state of one Git credential: the token
// Databricks uses on behalf of a user (or a service principal) to reach a Git
// provider. credential_id is computed on create; git_provider, optionally
// narrowed by name, is the human-readable identifier used for lookup — both
// are optional so inputs supplying only one of the two pass schema
// validation.
type GitCredentialState struct {
	dsc.ExistProperty
	GitProvider          string           `json:"git_provider,omitempty" description:"Git provider, case-insensitive: gitHub, bitbucketCloud, gitLab, azureDevOpsServices, gitHubEnterprise, bitbucketServer, gitLabEnterpriseEdition, or awsCodeCommit. Cannot be changed on an existing credential."`
	Name                 string           `json:"name,omitempty" description:"Name of the Git credential, at most 100 characters. Tells credentials for the same provider apart."`
	GitUsername          string           `json:"git_username,omitempty" description:"Username of the Git provider account. Required for AWS CodeCommit."`
	GitEmail             string           `json:"git_email,omitempty" description:"Email address of the Git provider account. Sets the author and committer identity for commits."`
	PersonalAccessToken  dsc.SecureString `json:"personal_access_token,omitempty" description:"Personal access token used to authenticate to the Git provider. Accepts a plain string or a secure string, such as a secureString parameter (write-only; never returned)."`
	CredentialID         int64            `json:"credential_id,omitempty" description:"ID of the Git credential. Computed on create."`
	PrincipalID          int64            `json:"principal_id,omitempty" description:"ID of the service principal that owns the credential. Omit to manage the credential of the calling identity."`
	IsDefaultForProvider bool             `json:"is_default_for_provider,omitempty" description:"Whether the credential is the default for its Git provider. The first credential for a provider is always the default; it cannot be set back to false."`
}

// ExportName names an exported credential after its provider and name, as
// "<git_provider>/<name>". A credential without a name is named after its
// provider alone, and one without a provider after its ID.
func (s GitCredentialState) ExportName() string {
	if name := joinNonEmpty("/", s.GitProvider, s.Name); name != "" {
		return name
	}
	if s.CredentialID != 0 {
		return strconv.FormatInt(s.CredentialID, 10)
	}
	return ""
}

func gitCredentialConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/GitCredential",
		Version:     resourceVersion(),
		Description: "Manage Databricks Git credentials.",
		Tags:        []string{"databricks", "git", "credential", "repos", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		// Export needs principal_id from the filter to list the credentials
		// of a service principal, so the resource filters itself. No property
		// is required, so a filter is a valid instance and needs no schema of
		// its own.
		ExportFilter: dsc.ExportFilterNative,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks Git credentials.",
			AllowAdditionalProperties: true,
		},
	}
}

// GitCredentialHandler handles GitCredential resource operations. It
// implements Testable because personal_access_token is write-only and
// git_provider is case-insensitive.
type GitCredentialHandler struct{}

// gitCredentialKey renders the identifying properties of a state for log and
// not-found messages.
func gitCredentialKey(in *GitCredentialState) string {
	if in.CredentialID != 0 {
		return "credential_id=" + strconv.FormatInt(in.CredentialID, 10)
	}
	key := "git_provider=" + in.GitProvider
	if in.Name != "" {
		key += " name=" + in.Name
	}
	return key
}

// validateGitCredentialIdentity checks that the state names a credential,
// either by id or by provider.
func validateGitCredentialIdentity(in *GitCredentialState) error {
	if in.CredentialID != 0 {
		return nil
	}
	return requireAtLeastOne("credential_id or git_provider", in.GitProvider)
}

// gitCredentialToState converts a listed credential into a state. The API
// does not echo the owning principal, so it is carried over from the request.
func gitCredentialToState(c *gitcredentials.Credential, principalID int64) GitCredentialState {
	state := GitCredentialState{
		CredentialID:         deref(c.CredentialId),
		GitProvider:          deref(c.GitProvider),
		GitUsername:          deref(c.GitUsername),
		GitEmail:             deref(c.GitEmail),
		Name:                 deref(c.Name),
		IsDefaultForProvider: deref(c.IsDefaultForProvider),
		PrincipalID:          principalID,
	}
	state.SetExist(true)
	return state
}

// gitCredentialsForProvider returns the credentials of one provider. The
// provider name is compared case-insensitively, like the API does.
func gitCredentialsForProvider(creds []gitcredentials.Credential, provider string) []*gitcredentials.Credential {
	var matches []*gitcredentials.Credential
	for i := range creds {
		if strings.EqualFold(deref(creds[i].GitProvider), provider) {
			matches = append(matches, &creds[i])
		}
	}
	return matches
}

// findGitCredential picks the credential a state refers to out of a list. A
// name narrows the provider's credentials to the one with that name. Without
// a name the provider's only credential matches, or its default when there
// are several. It returns nil when nothing matches and an error when the
// choice is ambiguous.
func findGitCredential(creds []gitcredentials.Credential, provider, name string) (*gitcredentials.Credential, error) {
	matches := gitCredentialsForProvider(creds, provider)
	if name != "" {
		for _, c := range matches {
			if deref(c.Name) == name {
				return c, nil
			}
		}
		return nil, nil
	}
	switch len(matches) {
	case 0:
		return nil, nil
	case 1:
		return matches[0], nil
	}
	for _, c := range matches {
		if deref(c.IsDefaultForProvider) {
			return c, nil
		}
	}
	return nil, fmt.Errorf("there are %d Git credentials for provider %q and none is the default; set name or credential_id", len(matches), provider)
}

// buildGitCredentialCreateRequest maps the desired state onto the create
// request. Empty values are omitted.
func buildGitCredentialCreateRequest(desired *GitCredentialState) gitcredentials.CreateCredentialsRequest {
	return gitcredentials.CreateCredentialsRequest{
		GitProvider:          new(desired.GitProvider),
		GitUsername:          optional(desired.GitUsername),
		GitEmail:             optional(desired.GitEmail),
		PersonalAccessToken:  optional(desired.PersonalAccessToken.Value()),
		Name:                 optional(desired.Name),
		IsDefaultForProvider: optional(desired.IsDefaultForProvider),
		PrincipalId:          optional(desired.PrincipalID),
	}
}

// buildGitCredentialUpdateRequest maps the desired state onto the update
// request for an existing credential. git_provider is required by the API and
// cannot change, so it always comes from the current state. Empty values are
// omitted and keep their server-side value; is_default_for_provider is only
// sent when true because the API rejects false.
func buildGitCredentialUpdateRequest(desired, current *GitCredentialState) gitcredentials.UpdateCredentialsRequest {
	return gitcredentials.UpdateCredentialsRequest{
		Id:                   new(current.CredentialID),
		GitProvider:          new(current.GitProvider),
		GitUsername:          optional(desired.GitUsername),
		GitEmail:             optional(desired.GitEmail),
		PersonalAccessToken:  optional(desired.PersonalAccessToken.Value()),
		Name:                 optional(desired.Name),
		IsDefaultForProvider: optional(desired.IsDefaultForProvider),
		PrincipalId:          optional(desired.PrincipalID),
	}
}

func (h *GitCredentialHandler) Get(ctx context.Context, in GitCredentialState) (GitCredentialState, error) {
	if err := validateGitCredentialIdentity(&in); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, gitcredentials.NewClient)
	if err != nil {
		return in, err
	}

	key := gitCredentialKey(&in)
	notFound := GitCredentialState{
		CredentialID: in.CredentialID,
		GitProvider:  in.GitProvider,
		Name:         in.Name,
		PrincipalID:  in.PrincipalID,
	}

	logDebugf(MsgLookup, "GitCredential", key)
	if in.CredentialID != 0 {
		c, err := w.GetCredentials(ctx, gitcredentials.GetCredentialsRequest{
			Id:          new(in.CredentialID),
			PrincipalId: optional(in.PrincipalID),
		})
		if err != nil {
			if isNotFound(err) {
				logInfof(MsgNotFound, "GitCredential", key)
				return dsc.NotFound(notFound, "GitCredential", key)
			}
			return in, fmt.Errorf("failed to get Git credential: %w", err)
		}
		// GetCredentialsResponse is field-for-field identical to Credential.
		cred := gitcredentials.Credential(*c)
		return gitCredentialToState(&cred, in.PrincipalID), nil
	}

	resp, err := w.ListCredentials(ctx, gitcredentials.ListCredentialsRequest{PrincipalId: optional(in.PrincipalID)})
	if err != nil {
		return in, fmt.Errorf("failed to list Git credentials: %w", err)
	}
	c, err := findGitCredential(resp.Credentials, in.GitProvider, in.Name)
	if err != nil {
		return in, err
	}
	if c == nil {
		logInfof(MsgNotFound, "GitCredential", key)
		return dsc.NotFound(notFound, "GitCredential", key)
	}
	return gitCredentialToState(c, in.PrincipalID), nil
}

func (h *GitCredentialHandler) Set(ctx context.Context, desired GitCredentialState) (GitCredentialState, error) {
	if err := validateGitCredentialIdentity(&desired); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, gitcredentials.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "GitCredential", gitCredentialKey(&current))
		if _, err := w.UpdateCredentials(ctx, buildGitCredentialUpdateRequest(&desired, &current)); err != nil {
			return desired, fmt.Errorf("failed to update Git credential: %w", err)
		}
		return h.Get(ctx, GitCredentialState{CredentialID: current.CredentialID, PrincipalID: desired.PrincipalID})
	}

	// A credential_id only ever names a credential that exists, so creating
	// needs the provider.
	if err := requireFields(field{"git_provider", desired.GitProvider}); err != nil {
		return desired, err
	}
	logInfof(MsgCreate, "GitCredential", gitCredentialKey(&desired))
	created, err := w.CreateCredentials(ctx, buildGitCredentialCreateRequest(&desired))
	if err != nil {
		return desired, fmt.Errorf("failed to create Git credential: %w", err)
	}
	return h.Get(ctx, GitCredentialState{CredentialID: deref(created.CredentialId), PrincipalID: desired.PrincipalID})
}

// projectGitCredentialCreate returns the state Set's create path would
// produce. credential_id is computed by the server and stays empty, and the
// write-only token is never part of a returned state. The first credential
// for a provider becomes its default whatever the request says.
func projectGitCredentialCreate(desired *GitCredentialState, firstForProvider bool) GitCredentialState {
	projected := *desired
	projected.CredentialID = 0
	projected.PersonalAccessToken = ""
	if firstForProvider {
		projected.IsDefaultForProvider = true
	}
	projected.SetExist(true)
	return projected
}

// projectGitCredentialUpdate mirrors buildGitCredentialUpdateRequest: empty
// values are omitted, so non-empty desired fields win and the rest carry over
// from the current state (which keeps credential_id and git_provider).
func projectGitCredentialUpdate(desired, current *GitCredentialState) GitCredentialState {
	projected := *current
	if desired.GitUsername != "" {
		projected.GitUsername = desired.GitUsername
	}
	if desired.GitEmail != "" {
		projected.GitEmail = desired.GitEmail
	}
	if desired.Name != "" {
		projected.Name = desired.Name
	}
	if desired.IsDefaultForProvider {
		projected.IsDefaultForProvider = true
	}
	projected.PersonalAccessToken = ""
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the
// credential. The lookups are read-only.
func (h *GitCredentialHandler) SetWhatIf(ctx context.Context, desired GitCredentialState) (GitCredentialState, error) {
	if err := validateGitCredentialIdentity(&desired); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "GitCredential", gitCredentialKey(&current))
		return projectGitCredentialUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"git_provider", desired.GitProvider}); err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, gitcredentials.NewClient)
	if err != nil {
		return desired, err
	}
	resp, err := w.ListCredentials(ctx, gitcredentials.ListCredentialsRequest{PrincipalId: optional(desired.PrincipalID)})
	if err != nil {
		return desired, fmt.Errorf("failed to list Git credentials: %w", err)
	}
	firstForProvider := len(gitCredentialsForProvider(resp.Credentials, desired.GitProvider)) == 0

	logInfof(MsgWhatIfCreate, "GitCredential", gitCredentialKey(&desired))
	return projectGitCredentialCreate(&desired, firstForProvider), nil
}

// normalizeGitCredentialDesired prepares a desired state for comparison
// against the actual state: personal_access_token is never returned by the
// API, and git_provider is case-insensitive, so both would otherwise report
// permanent drift.
func normalizeGitCredentialDesired(desired, actual *GitCredentialState) GitCredentialState {
	norm := *desired
	norm.PersonalAccessToken = ""
	if strings.EqualFold(norm.GitProvider, actual.GitProvider) {
		norm.GitProvider = actual.GitProvider
	}
	return norm
}

// Test compares desired against actual, leaving out the write-only token and
// comparing the provider case-insensitively. A rotated token is therefore not
// detected as drift; run set to apply one.
func (h *GitCredentialHandler) Test(ctx context.Context, desired GitCredentialState) (dsc.TestResult[GitCredentialState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[GitCredentialState]{}, err
	}

	result := dsc.TestResult[GitCredentialState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(normalizeGitCredentialDesired(&desired, &actual), actual)
	return result, nil
}

func (h *GitCredentialHandler) Delete(ctx context.Context, in GitCredentialState) error {
	if err := validateGitCredentialIdentity(&in); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil // deleting an absent instance succeeds
	}

	w, err := workspaceClient(ctx, gitcredentials.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "GitCredential", gitCredentialKey(&current))
	_, err = w.DeleteCredentials(ctx, gitcredentials.DeleteCredentialsRequest{
		Id:          new(current.CredentialID),
		PrincipalId: optional(in.PrincipalID),
	})
	if isNotFound(err) {
		return nil
	}
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the
// credential. The lookup is read-only.
func (h *GitCredentialHandler) DeleteWhatIf(ctx context.Context, in GitCredentialState) ([]string, error) {
	if err := validateGitCredentialIdentity(&in); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "GitCredential", gitCredentialKey(&in)), nil
}

// Export lists the Git credentials of the calling identity. The API has no
// endpoint that lists credentials across principals; pass principal_id as the
// filter to export the credentials of one service principal instead.
//
// principal_id is the only filter the API takes. Any other property in the
// filter (git_provider, name, git_username, git_email, credential_id, or
// is_default_for_provider set to true) narrows the result here, with the
// matching rules the engine uses when it filters an export itself; see
// matchesExportFilter. The write-only token is never compared.
func (h *GitCredentialHandler) Export(ctx context.Context, filter GitCredentialState) ([]GitCredentialState, error) {
	w, err := workspaceClient(ctx, gitcredentials.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "GitCredential")
	resp, err := w.ListCredentials(ctx, gitcredentials.ListCredentialsRequest{PrincipalId: optional(filter.PrincipalID)})
	if err != nil {
		return nil, fmt.Errorf("failed to list Git credentials: %w", err)
	}

	var all []GitCredentialState
	for i := range resp.Credentials {
		state := gitCredentialToState(&resp.Credentials[i], filter.PrincipalID)
		if matchesExportFilter(&filter, &state, "personal_access_token") {
			all = append(all, state)
		}
	}
	return all, nil
}
