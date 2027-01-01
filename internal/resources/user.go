package resources

import (
	"cmp"
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/scim/v1"
)

// UserState represents the state of a Databricks workspace user.
type UserState struct {
	dsc.ExistProperty
	ID           string             `json:"id,omitempty" description:"Databricks user ID. This is the unique identifier for the user."`
	UserName     string             `json:"user_name" description:"Email address of the Databricks user. This is used as the primary identifier."`
	DisplayName  string             `json:"display_name,omitempty" description:"String that represents a concatenation of given and family names."`
	Emails       []UserComplexValue `json:"emails,omitempty" description:"All the emails associated with the Databricks user."`
	Entitlements []UserComplexValue `json:"entitlements,omitempty" description:"Entitlements assigned to the user."`
	Roles        []UserComplexValue `json:"roles,omitempty" description:"Corresponds to AWS instance profile/arn role."`
	Active       bool               `json:"active" dsc:"optional" description:"If this user is active."`
}

// ExportName names an exported user after its user name.
func (u UserState) ExportName() string {
	return cmp.Or(u.UserName, u.ID)
}

func (u *UserState) toCreateRequest() scim.CreateUserRequest {
	return scim.CreateUserRequest{
		Id:           optional(u.ID),
		UserName:     optional(u.UserName),
		DisplayName:  optional(u.DisplayName),
		Active:       optional(u.Active),
		Emails:       toScimComplexValues(u.Emails),
		Entitlements: toScimComplexValues(u.Entitlements),
		Roles:        toScimComplexValues(u.Roles),
	}
}

func userConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/User",
		Version:      resourceVersion(),
		Description:  "Manage Databricks workspace users",
		Tags:         []string{"databricks", "user", "iam", "workspace"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks workspace users.",
			AllowAdditionalProperties: true,
			Overrides:                 userSchemaOverrides,
		},
	}
}

// userSchemaOverrides documents the known entitlement values in the generated
// schema.
func userSchemaOverrides(schema map[string]any) {
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		return
	}

	// The list is open: a value Databricks adds later still validates.
	entitlementEnum := []string{
		"workspace-consume",
		"workspace-access",
		"databricks-sql-access",
		"allow-cluster-create",
		"allow-instance-pool-create",
	}
	setNestedEnum(props, "entitlements", "value", entitlementEnum)
}

// UserHandler handles User resource operations.
type UserHandler struct{}

func (h *UserHandler) Get(ctx context.Context, in UserState) (UserState, error) {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "User", "id="+in.ID)
		user, err := w.GetUser(ctx, scim.GetUserRequest{Id: new(in.ID)})
		if err != nil {
			if isNotFound(err) {
				logInfof(MsgNotFound, "User", "id="+in.ID)
				return dsc.NotFound(UserState{ID: in.ID, UserName: in.UserName}, "User", "id="+in.ID)
			}
			return in, fmt.Errorf("failed to get user: %w", err)
		}
		return userToState(user), nil
	}

	logDebugf(MsgLookup, "User", "user_name="+in.UserName)
	user, err := firstOf(w.ListUsersIter(ctx, scim.ListUsersRequest{
		Filter: scimFilterEq("userName", in.UserName),
	}))
	if err != nil {
		// A failed lookup says nothing about whether the user exists.
		return in, fmt.Errorf("failed to list users: %w", err)
	}
	if user == nil {
		logInfof(MsgNotFound, "User", "user_name="+in.UserName)
		return dsc.NotFound(UserState{UserName: in.UserName}, "User", "user_name="+in.UserName)
	}
	return userToState(user), nil
}

func (h *UserHandler) Set(ctx context.Context, desired UserState) (UserState, error) {
	if err := requireAtLeastOne("id or user_name", desired.ID, desired.UserName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "User", "id="+current.ID)
		// User already exists — GET the full user, overlay desired fields, then PUT back.
		// SCIM PUT requires the complete user representation including schemas, emails, etc.
		fullUser, err := w.GetUser(ctx, scim.GetUserRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to get user for update: %w", err)
		}
		if desired.DisplayName != "" {
			fullUser.DisplayName = new(desired.DisplayName)
		}
		fullUser.Active = new(desired.Active)
		if len(desired.Emails) > 0 {
			fullUser.Emails = toScimComplexValues(desired.Emails)
		}
		if len(desired.Entitlements) > 0 {
			fullUser.Entitlements = toScimComplexValues(desired.Entitlements)
		}
		if len(desired.Roles) > 0 {
			fullUser.Roles = toScimComplexValues(desired.Roles)
		}
		if err := w.UpdateUser(ctx, userToUpdateRequest(fullUser)); err != nil {
			return desired, fmt.Errorf("failed to update user: %w", err)
		}
		desired.ID = current.ID
	} else {
		logInfof(MsgCreate, "User", "user_name="+desired.UserName)
		// User doesn't exist — create it.
		if err := requireFields(field{"user_name", desired.UserName}); err != nil {
			return desired, err
		}
		if _, err := w.CreateUser(ctx, desired.toCreateRequest()); err != nil {
			return desired, err
		}
	}

	return h.Get(ctx, desired)
}

// projectUserUpdate mirrors Set's SCIM overlay: non-empty desired strings and
// non-empty slices win, active is always taken from desired (Set always sends
// it), and the id carries over from the current state.
func projectUserUpdate(desired, current *UserState) UserState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	projected.Active = desired.Active
	if len(desired.Emails) > 0 {
		projected.Emails = desired.Emails
	}
	if len(desired.Entitlements) > 0 {
		projected.Entitlements = desired.Entitlements
	}
	if len(desired.Roles) > 0 {
		projected.Roles = desired.Roles
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the user.
func (h *UserHandler) SetWhatIf(ctx context.Context, desired UserState) (UserState, error) {
	if err := requireAtLeastOne("id or user_name", desired.ID, desired.UserName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "User", "id="+current.ID)
		return projectUserUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"user_name", desired.UserName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "User", "user_name="+desired.UserName)
	// The server-assigned id is unknown before creation.
	projected := desired
	projected.ID = ""
	projected.SetExist(true)
	return projected, nil
}

func (h *UserHandler) Test(ctx context.Context, desired UserState) (dsc.TestResult[UserState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[UserState]{}, err
	}

	result := dsc.TestResult[UserState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *UserHandler) Delete(ctx context.Context, in UserState) error {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return err
	}

	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return err
	}

	id, key := in.ID, "id="+in.ID
	if id == "" {
		key = "user_name=" + in.UserName
		user, err := firstOf(w.ListUsersIter(ctx, scim.ListUsersRequest{
			Filter: scimFilterEq("userName", in.UserName),
		}))
		if err != nil {
			return fmt.Errorf("failed to list users: %w", err)
		}
		if user == nil {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "User", key)
			return nil
		}
		id = deref(user.Id)
	}

	logDebugf(MsgDelete, "User", key)
	if err := w.DeleteUser(ctx, scim.DeleteUserRequest{Id: new(id)}); err != nil {
		if isNotFound(err) {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "User", key)
			return nil
		}
		return fmt.Errorf("failed to delete user: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without touching the user.
func (h *UserHandler) DeleteWhatIf(ctx context.Context, in UserState) ([]string, error) {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "User", identityKey("user_name", current.UserName, current.ID)), nil
}

func (h *UserHandler) Export(ctx context.Context, _ UserState) ([]UserState, error) {
	w, err := workspaceClient(ctx, scim.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "User")
	users, err := collectAll(w.ListUsersIter(ctx, scim.ListUsersRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list users: %w", err)
	}

	var allUsers []UserState
	for _, user := range users {
		allUsers = append(allUsers, userToState(user))
	}

	return allUsers, nil
}

func userToState(user *scim.User) UserState {
	state := UserState{
		ID:           deref(user.Id),
		UserName:     deref(user.UserName),
		DisplayName:  deref(user.DisplayName),
		Active:       deref(user.Active),
		Emails:       fromScimComplexValues(user.Emails),
		Entitlements: fromScimComplexValues(user.Entitlements),
		Roles:        fromScimComplexValues(user.Roles),
	}
	state.SetExist(true)
	return state
}

// userToUpdateRequest converts a full scim.User (from Get) to an
// UpdateUserRequest for PUT. active is always sent so a false value survives
// the round trip.
func userToUpdateRequest(user *scim.User) scim.UpdateUserRequest {
	return scim.UpdateUserRequest{
		Id:           user.Id,
		Active:       new(deref(user.Active)),
		DisplayName:  user.DisplayName,
		Emails:       user.Emails,
		Entitlements: user.Entitlements,
		ExternalId:   user.ExternalId,
		Groups:       user.Groups,
		Name:         user.Name,
		Roles:        user.Roles,
		Schemas:      user.Schemas,
		UserName:     user.UserName,
	}
}
