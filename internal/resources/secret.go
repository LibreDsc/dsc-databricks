package resources

import (
	"context"
	"encoding/base64"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/secrets/v1"
)

// SecretState represents the state of a Databricks secret. The secret value is
// write-only: the Databricks API never returns it, so Get only reports existence.
// Both value properties are secure strings: they accept a plain string or the
// engine's {"secureString": "..."} wrapper and are never written to output.
type SecretState struct {
	dsc.ExistProperty
	Scope       string           `json:"scope" description:"The name of the scope to which the secret will be associated with."`
	Key         string           `json:"key" description:"A unique name to identify the secret."`
	StringValue dsc.SecureString `json:"string_value,omitempty" description:"If specified, note that the value will be stored in UTF-8 (MB4) form. Write-only: never returned."`
	BytesValue  dsc.SecureString `json:"bytes_value,omitempty" description:"If specified, value will be stored as bytes. Must be base64-encoded. Write-only: never returned."`
}

// ExportName names an exported secret "<scope>/<key>".
func (s SecretState) ExportName() string {
	return joinNonEmpty("/", s.Scope, s.Key)
}

func secretConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/Secret",
		Version:     resourceVersion(),
		Description: "Manage Databricks secrets",
		Tags:        []string{"databricks", "secret", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		// Deliberate exception to the repo rule "never set ImplementsPretest".
		// The secret value is write-only, and the engine cannot compare a
		// write-only value: its diff skips secure values and writeOnly
		// properties. With the engine's pre-test an existing secret would
		// therefore always look in the desired state and Set would never run
		// again, so a changed value would never be written. Declaring the
		// pre-test as ours makes the engine call Set on every set, which keeps
		// the behaviour that every set writes the secret.
		ImplementsPretest: true,
		ExitCodes:         databricksExitCodes(),
		// Export lists every secret and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks secrets.",
			AllowAdditionalProperties: true,
		},
	}
}

// SecretHandler handles Secret resource operations. Value equality cannot be
// tested — the API never returns the secret value — so no Testable is
// implemented and the DSC engine synthesizes test from Get, which only reports
// whether the secret exists. Set is not gated on that test (see the
// ImplementsPretest note in secretConfig): every set writes the value.
type SecretHandler struct{}

// buildPutSecretRequest maps the desired secret onto the put request. The
// value is a oneof: string_value is preferred, otherwise bytes_value is
// decoded from base64 (the SDK re-encodes it on the wire).
func buildPutSecretRequest(desired *SecretState) (secrets.PutSecretRequest, error) {
	req := secrets.PutSecretRequest{Scope: new(desired.Scope), Key: new(desired.Key)}
	if !desired.StringValue.IsEmpty() {
		req.Value = &secrets.PutSecretRequest_Value_StringValue{StringValue: desired.StringValue.Value()}
		return req, nil
	}
	raw, err := base64.StdEncoding.DecodeString(desired.BytesValue.Value())
	if err != nil {
		return req, dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "bytes_value must be base64-encoded: %v", err)
	}
	req.Value = &secrets.PutSecretRequest_Value_BytesValue{BytesValue: raw}
	return req, nil
}

func (h *SecretHandler) Get(ctx context.Context, in SecretState) (SecretState, error) {
	if err := requireFields(field{"scope", in.Scope}, field{"key", in.Key}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "Secret", "key="+in.Key+" scope="+in.Scope)
	resp, err := w.ListSecrets(ctx, secrets.ListSecretsRequest{Scope: new(in.Scope)})
	if err != nil {
		// A scope that does not exist holds no secrets; any other failure
		// says nothing about whether the secret exists.
		if !isNotFound(err) {
			return in, fmt.Errorf("failed to list secrets in scope %q: %w", in.Scope, err)
		}
	} else {
		for i := range resp.Secrets {
			if deref(resp.Secrets[i].Key) == in.Key {
				state := SecretState{Scope: in.Scope, Key: in.Key}
				state.SetExist(true)
				return state, nil
			}
		}
	}
	logInfof(MsgNotFound, "Secret", "key="+in.Key+" scope="+in.Scope)
	return dsc.NotFound(SecretState{Scope: in.Scope, Key: in.Key}, "Secret", "key="+in.Key, "scope="+in.Scope)
}

func (h *SecretHandler) Set(ctx context.Context, desired SecretState) (SecretState, error) {
	if err := requireFields(field{"scope", desired.Scope}, field{"key", desired.Key}); err != nil {
		return desired, err
	}
	if err := requireAtLeastOne("string_value or bytes_value", desired.StringValue.Value(), desired.BytesValue.Value()); err != nil {
		return desired, err
	}

	req, err := buildPutSecretRequest(&desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return desired, err
	}

	logInfof(MsgPut, "Secret", "key="+desired.Key+" scope="+desired.Scope)
	if _, err := w.PutSecret(ctx, req); err != nil {
		return desired, err
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without storing the secret.
func (h *SecretHandler) SetWhatIf(_ context.Context, desired SecretState) (SecretState, error) {
	if err := requireFields(field{"scope", desired.Scope}, field{"key", desired.Key}); err != nil {
		return desired, err
	}
	if err := requireAtLeastOne("string_value or bytes_value", desired.StringValue.Value(), desired.BytesValue.Value()); err != nil {
		return desired, err
	}
	if _, err := buildPutSecretRequest(&desired); err != nil {
		return desired, err
	}

	logInfof(MsgWhatIfPut, "Secret", "key="+desired.Key+" scope="+desired.Scope)
	// The secret value is write-only and never echoed back.
	projected := SecretState{Scope: desired.Scope, Key: desired.Key}
	projected.SetExist(true)
	return projected, nil
}

func (h *SecretHandler) Delete(ctx context.Context, in SecretState) error {
	if err := requireFields(field{"scope", in.Scope}, field{"key", in.Key}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "Secret", "key="+in.Key+" scope="+in.Scope)
	_, err = w.DeleteSecret(ctx, secrets.DeleteSecretRequest{Scope: new(in.Scope), Key: new(in.Key)})
	return err
}

// DeleteWhatIf reports what Delete would do without deleting the secret.
func (h *SecretHandler) DeleteWhatIf(ctx context.Context, in SecretState) ([]string, error) {
	if err := requireFields(field{"scope", in.Scope}, field{"key", in.Key}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Secret", "key="+in.Key+" scope="+in.Scope), nil
}

func (h *SecretHandler) Export(ctx context.Context, _ SecretState) ([]SecretState, error) {
	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Secret")
	var allSecrets []SecretState

	scopes, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
	if err != nil {
		return nil, err
	}
	for i := range scopes.Scopes {
		scopeName := deref(scopes.Scopes[i].Name)
		resp, err := w.ListSecrets(ctx, secrets.ListSecretsRequest{Scope: new(scopeName)})
		if err != nil {
			// A scope deleted since it was listed is simply gone; any other
			// failure leaves the export incomplete and is worth a warning.
			if !isNotFound(err) {
				logWarnf(MsgExportSkipped, "Secret", "scope="+scopeName, err.Error())
			}
			continue
		}
		for j := range resp.Secrets {
			state := SecretState{Scope: scopeName, Key: deref(resp.Secrets[j].Key)}
			state.SetExist(true)
			allSecrets = append(allSecrets, state)
		}
	}

	return allSecrets, nil
}

// SecretScopeState represents the state of a Databricks secret scope.
type SecretScopeState struct {
	dsc.ExistProperty
	Scope       string `json:"scope" description:"A unique name to identify the scope."`
	BackendType string `json:"backend_type,omitempty" dsc:"readOnly" description:"The backend type the scope was created with (read-only)."`
}

// ExportName names an exported scope after the scope itself.
func (s SecretScopeState) ExportName() string {
	return s.Scope
}

func secretScopeConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/SecretScope",
		Version:     resourceVersion(),
		Description: "Manage Databricks secret scopes",
		Tags:        []string{"databricks", "secret", "scope", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every scope and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks secret scopes.",
			AllowAdditionalProperties: true,
		},
	}
}

// SecretScopeHandler handles SecretScope resource operations.
type SecretScopeHandler struct{}

func secretScopeToState(scope *secrets.SecretScope) SecretScopeState {
	state := SecretScopeState{Scope: deref(scope.Name), BackendType: string(scope.BackendType)}
	state.SetExist(true)
	return state
}

func (h *SecretScopeHandler) Get(ctx context.Context, in SecretScopeState) (SecretScopeState, error) {
	if err := requireFields(field{"scope", in.Scope}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "SecretScope", "scope="+in.Scope)
	// The lookup lists every scope, so a failure here never means "this scope
	// does not exist": it is always an error.
	resp, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
	if err != nil {
		return in, fmt.Errorf("failed to list secret scopes: %w", err)
	}
	for i := range resp.Scopes {
		if deref(resp.Scopes[i].Name) == in.Scope {
			return secretScopeToState(&resp.Scopes[i]), nil
		}
	}
	logInfof(MsgNotFound, "SecretScope", "scope="+in.Scope)
	return dsc.NotFound(SecretScopeState{Scope: in.Scope}, "SecretScope", "scope="+in.Scope)
}

func (h *SecretScopeHandler) Set(ctx context.Context, desired SecretScopeState) (SecretScopeState, error) {
	if err := requireFields(field{"scope", desired.Scope}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if !current.ShouldExist() {
		w, err := workspaceClient(ctx, secrets.NewClient)
		if err != nil {
			return desired, err
		}
		logInfof(MsgCreate, "SecretScope", "scope="+desired.Scope)
		if _, err := w.CreateScope(ctx, secrets.CreateScopeRequest{Scope: new(desired.Scope)}); err != nil {
			return desired, err
		}
	} else {
		logDebugf(MsgAlreadyExists, "SecretScope", "scope="+desired.Scope)
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without creating the scope.
func (h *SecretScopeHandler) SetWhatIf(ctx context.Context, desired SecretScopeState) (SecretScopeState, error) {
	if err := requireFields(field{"scope", desired.Scope}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}
	if current.ShouldExist() {
		logDebugf(MsgAlreadyExists, "SecretScope", "scope="+desired.Scope)
		return current, nil
	}

	logInfof(MsgWhatIfCreate, "SecretScope", "scope="+desired.Scope)
	// CreateScope without a backend always produces a DATABRICKS-backed scope.
	projected := SecretScopeState{Scope: desired.Scope, BackendType: string(secrets.ScopeBackendType_Databricks)}
	projected.SetExist(true)
	return projected, nil
}

func (h *SecretScopeHandler) Test(ctx context.Context, desired SecretScopeState) (dsc.TestResult[SecretScopeState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[SecretScopeState]{}, err
	}

	result := dsc.TestResult[SecretScopeState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *SecretScopeHandler) Delete(ctx context.Context, in SecretScopeState) error {
	if err := requireFields(field{"scope", in.Scope}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "SecretScope", "scope="+in.Scope)
	_, err = w.DeleteScope(ctx, secrets.DeleteScopeRequest{Scope: new(in.Scope)})
	return err
}

// DeleteWhatIf reports what Delete would do without deleting the scope.
func (h *SecretScopeHandler) DeleteWhatIf(ctx context.Context, in SecretScopeState) ([]string, error) {
	if err := requireFields(field{"scope", in.Scope}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "SecretScope", "scope="+in.Scope), nil
}

func (h *SecretScopeHandler) Export(ctx context.Context, _ SecretScopeState) ([]SecretScopeState, error) {
	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "SecretScope")
	resp, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
	if err != nil {
		return nil, err
	}

	var allScopes []SecretScopeState
	for i := range resp.Scopes {
		allScopes = append(allScopes, secretScopeToState(&resp.Scopes[i]))
	}

	return allScopes, nil
}

// SecretAclState represents the state of a Databricks secret ACL. Permission is
// optional because get and delete operations only require scope and principal.
type SecretAclState struct {
	dsc.ExistProperty
	Scope      string `json:"scope" description:"The name of the scope to apply permissions to."`
	Principal  string `json:"principal" description:"The principal (user or group) to apply permissions to."`
	Permission string `json:"permission,omitempty" dsc:"openEnum" description:"The permission level applied to the principal (READ, WRITE, or MANAGE)." enum:"READ,WRITE,MANAGE"`
}

// ExportName names an exported ACL "<scope>/<principal>".
func (s SecretAclState) ExportName() string {
	return joinNonEmpty("/", s.Scope, s.Principal)
}

func secretAclConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/SecretAcl",
		Version:     resourceVersion(),
		Description: "Manage Databricks secret ACLs",
		Tags:        []string{"databricks", "secret", "acl", "permissions", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every ACL and ignores its filter argument, so the
		// engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks secret ACLs.",
			AllowAdditionalProperties: true,
		},
	}
}

// SecretAclHandler handles SecretAcl resource operations.
type SecretAclHandler struct{}

func (h *SecretAclHandler) Get(ctx context.Context, in SecretAclState) (SecretAclState, error) {
	if err := requireFields(field{"scope", in.Scope}, field{"principal", in.Principal}); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "SecretAcl", "scope="+in.Scope+" principal="+in.Principal)
	acl, err := w.GetAcl(ctx, secrets.GetAclRequest{Scope: new(in.Scope), Principal: new(in.Principal)})
	if err != nil {
		// The API answers "does not exist" both for a principal without an
		// ACL and for a scope that does not exist; neither has an ACL.
		if isNotFound(err) {
			logInfof(MsgNotFound, "SecretAcl", "scope="+in.Scope+" principal="+in.Principal)
			return dsc.NotFound(SecretAclState{Scope: in.Scope, Principal: in.Principal}, "SecretAcl",
				"scope="+in.Scope, "principal="+in.Principal)
		}
		return in, fmt.Errorf("failed to get the secret ACL of %q on scope %q: %w", in.Principal, in.Scope, err)
	}

	state := SecretAclState{Scope: in.Scope, Principal: deref(acl.Principal), Permission: string(acl.Permission)}
	state.SetExist(true)
	return state, nil
}

func (h *SecretAclHandler) Set(ctx context.Context, desired SecretAclState) (SecretAclState, error) {
	if err := requireFields(
		field{"scope", desired.Scope},
		field{"principal", desired.Principal},
		field{"permission", desired.Permission},
	); err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return desired, err
	}

	logInfof(MsgPut, "SecretAcl", "scope="+desired.Scope+" principal="+desired.Principal+" permission="+desired.Permission)
	if _, err := w.PutAcl(ctx, secrets.PutAclRequest{
		Scope:      new(desired.Scope),
		Principal:  new(desired.Principal),
		Permission: secrets.AclPermission(desired.Permission),
	}); err != nil {
		return desired, err
	}

	return h.Get(ctx, desired)
}

// SetWhatIf predicts the state Set would produce without writing the ACL.
func (h *SecretAclHandler) SetWhatIf(_ context.Context, desired SecretAclState) (SecretAclState, error) {
	if err := requireFields(
		field{"scope", desired.Scope},
		field{"principal", desired.Principal},
		field{"permission", desired.Permission},
	); err != nil {
		return desired, err
	}

	logInfof(MsgWhatIfPut, "SecretAcl", "scope="+desired.Scope+" principal="+desired.Principal+" permission="+desired.Permission)
	projected := SecretAclState{Scope: desired.Scope, Principal: desired.Principal, Permission: desired.Permission}
	projected.SetExist(true)
	return projected, nil
}

func (h *SecretAclHandler) Test(ctx context.Context, desired SecretAclState) (dsc.TestResult[SecretAclState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[SecretAclState]{}, err
	}

	result := dsc.TestResult[SecretAclState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *SecretAclHandler) Delete(ctx context.Context, in SecretAclState) error {
	if err := requireFields(field{"scope", in.Scope}, field{"principal", in.Principal}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "SecretAcl", "scope="+in.Scope+" principal="+in.Principal)
	_, err = w.DeleteAcl(ctx, secrets.DeleteAclRequest{Scope: new(in.Scope), Principal: new(in.Principal)})
	return err
}

// DeleteWhatIf reports what Delete would do without removing the ACL.
func (h *SecretAclHandler) DeleteWhatIf(ctx context.Context, in SecretAclState) ([]string, error) {
	if err := requireFields(field{"scope", in.Scope}, field{"principal", in.Principal}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "SecretAcl", "scope="+in.Scope+" principal="+in.Principal), nil
}

func (h *SecretAclHandler) Export(ctx context.Context, _ SecretAclState) ([]SecretAclState, error) {
	w, err := workspaceClient(ctx, secrets.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "SecretAcl")
	var allAcls []SecretAclState

	scopes, err := w.ListScopes(ctx, secrets.ListScopesRequest{})
	if err != nil {
		return nil, err
	}
	for i := range scopes.Scopes {
		scopeName := deref(scopes.Scopes[i].Name)
		resp, err := w.ListAcls(ctx, secrets.ListAclsRequest{Scope: new(scopeName)})
		if err != nil {
			// A scope deleted since it was listed is simply gone; any other
			// failure leaves the export incomplete and is worth a warning.
			if !isNotFound(err) {
				logWarnf(MsgExportSkipped, "SecretAcl", "scope="+scopeName, err.Error())
			}
			continue
		}
		for j := range resp.Items {
			acl := &resp.Items[j]
			state := SecretAclState{Scope: scopeName, Principal: deref(acl.Principal), Permission: string(acl.Permission)}
			state.SetExist(true)
			allAcls = append(allAcls, state)
		}
	}

	return allAcls, nil
}
