package resources

import (
	"cmp"
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/scim/v1"
)

// AccountUserState represents the full state of a Databricks account-level user.
type AccountUserState struct {
	dsc.ExistProperty
	UserName    string             `json:"user_name" description:"Email address of the Databricks account user. This is used as the primary identifier."`
	DisplayName string             `json:"display_name,omitempty" description:"String that represents a concatenation of given and family names."`
	ID          string             `json:"id,omitempty" description:"Databricks account user ID."`
	Emails      []UserComplexValue `json:"emails,omitempty" description:"All the emails associated with the Databricks account user."`
	Roles       []UserComplexValue `json:"roles,omitempty" description:"Corresponds to AWS instance profile/ARN role."`
	Active      bool               `json:"active" dsc:"optional" description:"If this user is active."`
}

// ExportName names an exported account user after its user name.
func (u AccountUserState) ExportName() string {
	return cmp.Or(u.UserName, u.ID)
}

func (u *AccountUserState) toCreateRequest() scim.CreateAccountUserRequest {
	return scim.CreateAccountUserRequest{
		UserName:    optional(u.UserName),
		DisplayName: optional(u.DisplayName),
		Active:      optional(u.Active),
		Emails:      toScimAccountComplexValues(u.Emails),
		Roles:       toScimAccountComplexValues(u.Roles),
	}
}

func accountUserConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/AccountUser",
		Version:      resourceVersion(),
		Description:  "Manage Databricks account-level users",
		Tags:         []string{"databricks", "user", "iam", "account"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		TestReturn:   dsc.TestReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks account-level users.",
			AllowAdditionalProperties: true,
		},
	}
}

// AccountUserHandler handles AccountUser resource operations.
type AccountUserHandler struct{}

func (h *AccountUserHandler) Get(ctx context.Context, in AccountUserState) (AccountUserState, error) {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return in, err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return in, err
	}

	if in.ID != "" {
		logDebugf(MsgLookup, "AccountUser", "id="+in.ID)
		user, err := a.GetAccountUser(ctx, scim.GetAccountUserRequest{Id: new(in.ID)})
		if err != nil {
			if isNotFound(err) {
				logInfof(MsgNotFound, "AccountUser", "id="+in.ID)
				return dsc.NotFound(AccountUserState{ID: in.ID, UserName: in.UserName}, "AccountUser", "id="+in.ID)
			}
			return in, fmt.Errorf("failed to get account user: %w", err)
		}
		return accountUserToState(user), nil
	}

	logDebugf(MsgLookup, "AccountUser", "user_name="+in.UserName)
	user, err := firstOf(a.ListAccountUsersIter(ctx, scim.ListAccountUsersRequest{
		Filter: scimFilterEq("userName", in.UserName),
	}))
	if err != nil {
		// A failed lookup says nothing about whether the user exists.
		return in, fmt.Errorf("failed to list account users: %w", err)
	}
	if user == nil {
		logInfof(MsgNotFound, "AccountUser", "user_name="+in.UserName)
		return dsc.NotFound(AccountUserState{UserName: in.UserName}, "AccountUser", "user_name="+in.UserName)
	}
	return accountUserToState(user), nil
}

func (h *AccountUserHandler) Set(ctx context.Context, desired AccountUserState) (AccountUserState, error) {
	if err := requireAtLeastOne("id or user_name", desired.ID, desired.UserName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgUpdate, "AccountUser", "id="+current.ID)
		// User already exists — GET the full user, overlay desired fields, then PUT back.
		fullUser, err := a.GetAccountUser(ctx, scim.GetAccountUserRequest{Id: new(current.ID)})
		if err != nil {
			return desired, fmt.Errorf("failed to get account user for update: %w", err)
		}
		if desired.DisplayName != "" {
			fullUser.DisplayName = new(desired.DisplayName)
		}
		fullUser.Active = new(desired.Active)
		if len(desired.Emails) > 0 {
			fullUser.Emails = toScimAccountComplexValues(desired.Emails)
		}
		if len(desired.Roles) > 0 {
			fullUser.Roles = toScimAccountComplexValues(desired.Roles)
		}
		if err := a.UpdateAccountUser(ctx, accountUserToUpdateRequest(fullUser)); err != nil {
			return desired, fmt.Errorf("failed to update account user: %w", err)
		}
		desired.ID = current.ID
	} else {
		logInfof(MsgCreate, "AccountUser", "user_name="+desired.UserName)
		// User doesn't exist — create it.
		if err := requireFields(field{"user_name", desired.UserName}); err != nil {
			return desired, err
		}
		if _, err := a.CreateAccountUser(ctx, desired.toCreateRequest()); err != nil {
			return desired, err
		}
	}

	return h.Get(ctx, desired)
}

// projectAccountUserUpdate mirrors Set's SCIM overlay: non-empty desired
// strings and non-empty slices win, active is always taken from desired (Set
// always sends it), and the id carries over from the current state.
func projectAccountUserUpdate(desired, current *AccountUserState) AccountUserState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	projected.Active = desired.Active
	if len(desired.Emails) > 0 {
		projected.Emails = desired.Emails
	}
	if len(desired.Roles) > 0 {
		projected.Roles = desired.Roles
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the user.
func (h *AccountUserHandler) SetWhatIf(ctx context.Context, desired AccountUserState) (AccountUserState, error) {
	if err := requireAtLeastOne("id or user_name", desired.ID, desired.UserName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "AccountUser", "id="+current.ID)
		return projectAccountUserUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"user_name", desired.UserName}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "AccountUser", "user_name="+desired.UserName)
	// The server-assigned id is unknown before creation.
	projected := desired
	projected.ID = ""
	projected.SetExist(true)
	return projected, nil
}

func (h *AccountUserHandler) Test(ctx context.Context, desired AccountUserState) (dsc.TestResult[AccountUserState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[AccountUserState]{}, err
	}

	result := dsc.TestResult[AccountUserState]{ActualState: actual}
	// CompareStates skips canonical properties; settle existence first.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = dsc.CompareStates(desired, actual)
	return result, nil
}

func (h *AccountUserHandler) Delete(ctx context.Context, in AccountUserState) error {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return err
	}

	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return err
	}

	id, key := in.ID, "id="+in.ID
	if id == "" {
		key = "user_name=" + in.UserName
		user, err := firstOf(a.ListAccountUsersIter(ctx, scim.ListAccountUsersRequest{
			Filter: scimFilterEq("userName", in.UserName),
		}))
		if err != nil {
			return fmt.Errorf("failed to list account users: %w", err)
		}
		if user == nil {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "AccountUser", key)
			return nil
		}
		id = deref(user.Id)
	}

	logDebugf(MsgDelete, "AccountUser", key)
	if err := a.DeleteAccountUser(ctx, scim.DeleteAccountUserRequest{Id: new(id)}); err != nil {
		if isNotFound(err) {
			// Already absent — deleting a missing instance succeeds.
			logInfof(MsgNotFound, "AccountUser", key)
			return nil
		}
		return fmt.Errorf("failed to delete account user: %w", err)
	}
	return nil
}

// DeleteWhatIf predicts what Delete would do without touching the user.
func (h *AccountUserHandler) DeleteWhatIf(ctx context.Context, in AccountUserState) ([]string, error) {
	if err := requireAtLeastOne("id or user_name", in.ID, in.UserName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "AccountUser", identityKey("user_name", current.UserName, current.ID)), nil
}

func (h *AccountUserHandler) Export(ctx context.Context, _ AccountUserState) ([]AccountUserState, error) {
	a, err := accountClient(ctx, scim.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "AccountUser")
	users, err := collectAll(a.ListAccountUsersIter(ctx, scim.ListAccountUsersRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list account users: %w", err)
	}

	var allUsers []AccountUserState
	for _, user := range users {
		allUsers = append(allUsers, accountUserToState(user))
	}

	return allUsers, nil
}

func accountUserToState(user *scim.AccountUser) AccountUserState {
	state := AccountUserState{
		ID:          deref(user.Id),
		UserName:    deref(user.UserName),
		DisplayName: deref(user.DisplayName),
		Active:      deref(user.Active),
		Emails:      fromScimAccountComplexValues(user.Emails),
		Roles:       fromScimAccountComplexValues(user.Roles),
	}
	state.SetExist(true)
	return state
}

// accountUserToUpdateRequest converts a full scim.AccountUser (from Get) to an
// UpdateAccountUserRequest for PUT. active is always sent so a false value
// survives the round trip.
func accountUserToUpdateRequest(user *scim.AccountUser) scim.UpdateAccountUserRequest {
	return scim.UpdateAccountUserRequest{
		Id:          user.Id,
		Active:      new(deref(user.Active)),
		DisplayName: user.DisplayName,
		Emails:      user.Emails,
		ExternalId:  user.ExternalId,
		Name:        user.Name,
		Roles:       user.Roles,
		UserName:    user.UserName,
	}
}
