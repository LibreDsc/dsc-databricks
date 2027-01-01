package resources

import (
	"context"
	"fmt"
	"slices"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/notificationdestinations/v1"
)

// NotificationDestinationEmail is the configuration of an email destination.
type NotificationDestinationEmail struct {
	Addresses []string `json:"addresses,omitempty" description:"Email addresses to notify. At least one address is required."`
}

// The values a destination authenticates with — webhook URLs, the PagerDuty
// integration key, and the Basic authentication pair of a generic webhook —
// are secure strings: they accept a plain string or the engine's
// {"secureString": "..."} wrapper, and the API never returns them (it only
// reports the matching *_set flag).

// NotificationDestinationSlack is the configuration of a Slack destination.
type NotificationDestinationSlack struct {
	URL    dsc.SecureString `json:"url,omitempty" description:"Slack incoming webhook URL. Write-only: never returned by the API."`
	URLSet bool             `json:"url_set,omitempty" dsc:"readOnly" description:"Whether the URL is set (read-only)."`
}

// NotificationDestinationMicrosoftTeams is the configuration of a Microsoft
// Teams destination.
type NotificationDestinationMicrosoftTeams struct {
	URL    dsc.SecureString `json:"url,omitempty" description:"Microsoft Teams incoming webhook URL. Write-only: never returned by the API."`
	URLSet bool             `json:"url_set,omitempty" dsc:"readOnly" description:"Whether the URL is set (read-only)."`
}

// NotificationDestinationPagerduty is the configuration of a PagerDuty
// destination.
type NotificationDestinationPagerduty struct {
	IntegrationKey    dsc.SecureString `json:"integration_key,omitempty" description:"Integration key of the PagerDuty service. Write-only: never returned by the API."`
	IntegrationKeySet bool             `json:"integration_key_set,omitempty" dsc:"readOnly" description:"Whether the integration key is set (read-only)."`
}

// NotificationDestinationGenericWebhook is the configuration of a generic
// webhook destination.
type NotificationDestinationGenericWebhook struct {
	URL         dsc.SecureString `json:"url,omitempty" description:"HTTPS URL notifications are posted to. Write-only: never returned by the API."`
	Username    dsc.SecureString `json:"username,omitempty" description:"Username for HTTP Basic authentication. Write-only: never returned by the API."`
	Password    dsc.SecureString `json:"password,omitempty" description:"Password for HTTP Basic authentication. Write-only: never returned by the API."`
	URLSet      bool             `json:"url_set,omitempty" dsc:"readOnly" description:"Whether the URL is set (read-only)."`
	UsernameSet bool             `json:"username_set,omitempty" dsc:"readOnly" description:"Whether the username is set (read-only)."`
	PasswordSet bool             `json:"password_set,omitempty" dsc:"readOnly" description:"Whether the password is set (read-only)."`
}

// NotificationDestinationConfig holds exactly one configuration block; the
// block that is set determines the destination type.
type NotificationDestinationConfig struct {
	Email          *NotificationDestinationEmail          `json:"email,omitempty" description:"Email destination configuration."`
	Slack          *NotificationDestinationSlack          `json:"slack,omitempty" description:"Slack destination configuration."`
	MicrosoftTeams *NotificationDestinationMicrosoftTeams `json:"microsoft_teams,omitempty" description:"Microsoft Teams destination configuration."`
	Pagerduty      *NotificationDestinationPagerduty      `json:"pagerduty,omitempty" description:"PagerDuty destination configuration."`
	GenericWebhook *NotificationDestinationGenericWebhook `json:"generic_webhook,omitempty" description:"Generic webhook destination configuration."`
}

// NotificationDestinationState represents the full state of a Databricks
// notification destination. id is computed on create; display_name is the
// human-readable identifier used for lookup — both are optional so inputs
// supplying only one of the two pass schema validation.
type NotificationDestinationState struct {
	dsc.ExistProperty
	Config          *NotificationDestinationConfig `json:"config,omitempty" description:"The configuration of the destination. Exactly one nested block must be set; it determines the destination type, which cannot be changed afterwards."`
	ID              string                         `json:"id,omitempty" description:"UUID identifying the notification destination. Computed on create."`
	DisplayName     string                         `json:"display_name,omitempty" description:"The display name of the notification destination. Used for lookup when id is not given."`
	DestinationType string                         `json:"destination_type,omitempty" dsc:"readOnly" description:"The type of the notification destination, determined by the configuration block (read-only)."`
}

// ExportName names an exported destination after its display name, falling
// back to the id for a destination without one.
func (s NotificationDestinationState) ExportName() string {
	if s.DisplayName != "" {
		return s.DisplayName
	}
	return s.ID
}

func notificationDestinationConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/NotificationDestination",
		Version:     resourceVersion(),
		Description: "Manage Databricks notification destinations.",
		Tags:        []string{"databricks", "notification", "destination", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		TestReturn:  dsc.TestReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export lists every destination and ignores its filter argument, so
		// the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks notification destinations.",
			AllowAdditionalProperties: true,
		},
	}
}

// NotificationDestinationHandler handles NotificationDestination resource
// operations. It implements Testable because the secrets of a destination are
// write-only: the API only reports whether each one is set, so a literal
// comparison would report drift forever.
type NotificationDestinationHandler struct{}

// notificationDestinationConfigType returns the destination type the set
// block of a configuration stands for and how many blocks are set.
func notificationDestinationConfigType(cfg *NotificationDestinationConfig) (destinationType string, blocks int) {
	if cfg == nil {
		return "", 0
	}
	if cfg.Email != nil {
		destinationType = string(notificationdestinations.DestinationType_Email)
		blocks++
	}
	if cfg.Slack != nil {
		destinationType = string(notificationdestinations.DestinationType_Slack)
		blocks++
	}
	if cfg.MicrosoftTeams != nil {
		destinationType = string(notificationdestinations.DestinationType_MicrosoftTeams)
		blocks++
	}
	if cfg.Pagerduty != nil {
		destinationType = string(notificationdestinations.DestinationType_Pagerduty)
		blocks++
	}
	if cfg.GenericWebhook != nil {
		destinationType = string(notificationdestinations.DestinationType_Webhook)
		blocks++
	}
	return destinationType, blocks
}

// validateNotificationDestinationConfig checks a configuration that is about
// to be written: exactly one block, with the value that block cannot do
// without.
func validateNotificationDestinationConfig(cfg *NotificationDestinationConfig) error {
	_, blocks := notificationDestinationConfigType(cfg)
	if blocks != 1 {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
			"config must set exactly one of email, slack, microsoft_teams, pagerduty, or generic_webhook")
	}
	switch {
	case cfg.Email != nil:
		if len(cfg.Email.Addresses) == 0 {
			return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): config.email.addresses")
		}
		return nil
	case cfg.Slack != nil:
		return requireFields(field{"config.slack.url", cfg.Slack.URL.Value()})
	case cfg.MicrosoftTeams != nil:
		return requireFields(field{"config.microsoft_teams.url", cfg.MicrosoftTeams.URL.Value()})
	case cfg.Pagerduty != nil:
		return requireFields(field{"config.pagerduty.integration_key", cfg.Pagerduty.IntegrationKey.Value()})
	default:
		return requireFields(field{"config.generic_webhook.url", cfg.GenericWebhook.URL.Value()})
	}
}

// validateNotificationDestinationUpdate checks the desired state against the
// destination it would update: a given configuration must be complete and of
// the type the destination already has, because the type cannot be changed.
func validateNotificationDestinationUpdate(desired, current *NotificationDestinationState) error {
	if desired.Config == nil {
		return nil
	}
	if err := validateNotificationDestinationConfig(desired.Config); err != nil {
		return err
	}
	desiredType, _ := notificationDestinationConfigType(desired.Config)
	if current.DestinationType != "" && desiredType != current.DestinationType {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput,
			"the type of a notification destination cannot be changed (is %s, desired %s); delete and recreate it",
			current.DestinationType, desiredType)
	}
	return nil
}

// validateNotificationDestinationCreate checks what the create path needs on
// top of the identity: a display name and a complete configuration.
func validateNotificationDestinationCreate(desired *NotificationDestinationState) error {
	if err := requireFields(field{"display_name", desired.DisplayName}); err != nil {
		return err
	}
	if desired.Config == nil {
		return dsc.NewExitCodeErrorf(dsc.ExitInvalidInput, "missing required field(s): config")
	}
	return validateNotificationDestinationConfig(desired.Config)
}

// buildNotificationDestinationConfig converts a configuration block into the
// SDK oneof. Empty secrets become nil pointers and are omitted.
func buildNotificationDestinationConfig(cfg *NotificationDestinationConfig) *notificationdestinations.Config {
	if cfg == nil {
		return nil
	}
	switch {
	case cfg.Email != nil:
		return &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_Email{
			Email: notificationdestinations.EmailConfig{Addresses: cfg.Email.Addresses},
		}}
	case cfg.Slack != nil:
		return &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_Slack{
			Slack: notificationdestinations.SlackConfig{Url: optional(cfg.Slack.URL.Value())},
		}}
	case cfg.MicrosoftTeams != nil:
		return &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_MicrosoftTeams{
			MicrosoftTeams: notificationdestinations.MicrosoftTeamsConfig{Url: optional(cfg.MicrosoftTeams.URL.Value())},
		}}
	case cfg.Pagerduty != nil:
		return &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_Pagerduty{
			Pagerduty: notificationdestinations.PagerdutyConfig{IntegrationKey: optional(cfg.Pagerduty.IntegrationKey.Value())},
		}}
	case cfg.GenericWebhook != nil:
		return &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_GenericWebhook{
			GenericWebhook: notificationdestinations.GenericWebhookConfig{
				Url:      optional(cfg.GenericWebhook.URL.Value()),
				Username: optional(cfg.GenericWebhook.Username.Value()),
				Password: optional(cfg.GenericWebhook.Password.Value()),
			},
		}}
	}
	return nil
}

// notificationDestinationConfigFromSDK converts the SDK oneof into a
// configuration block. Secrets are never returned, only their *_set flags.
// Destination types this resource does not model yield nil.
func notificationDestinationConfigFromSDK(cfg *notificationdestinations.Config) *NotificationDestinationConfig {
	if cfg == nil {
		return nil
	}
	switch c := cfg.Config.(type) {
	case *notificationdestinations.Config_Config_Email:
		return &NotificationDestinationConfig{Email: &NotificationDestinationEmail{Addresses: c.Email.Addresses}}
	case *notificationdestinations.Config_Config_Slack:
		return &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URLSet: deref(c.Slack.UrlSet)}}
	case *notificationdestinations.Config_Config_MicrosoftTeams:
		return &NotificationDestinationConfig{MicrosoftTeams: &NotificationDestinationMicrosoftTeams{URLSet: deref(c.MicrosoftTeams.UrlSet)}}
	case *notificationdestinations.Config_Config_Pagerduty:
		return &NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{IntegrationKeySet: deref(c.Pagerduty.IntegrationKeySet)}}
	case *notificationdestinations.Config_Config_GenericWebhook:
		return &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{
			URLSet:      deref(c.GenericWebhook.UrlSet),
			UsernameSet: deref(c.GenericWebhook.UsernameSet),
			PasswordSet: deref(c.GenericWebhook.PasswordSet),
		}}
	}
	return nil
}

// notificationDestinationToState converts an API destination into a state.
func notificationDestinationToState(d *notificationdestinations.NotificationDestination) NotificationDestinationState {
	state := NotificationDestinationState{
		ID:              deref(d.Id),
		DisplayName:     deref(d.DisplayName),
		DestinationType: string(d.DestinationType),
		Config:          notificationDestinationConfigFromSDK(d.Config),
	}
	state.SetExist(true)
	return state
}

// notificationDestinationConfigAsRead returns the configuration as the API
// reports it after it was written: secrets blanked, their *_set flags derived
// from whether a value was sent.
func notificationDestinationConfigAsRead(cfg *NotificationDestinationConfig) *NotificationDestinationConfig {
	if cfg == nil {
		return nil
	}
	switch {
	case cfg.Email != nil:
		return &NotificationDestinationConfig{Email: &NotificationDestinationEmail{Addresses: slices.Clone(cfg.Email.Addresses)}}
	case cfg.Slack != nil:
		return &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URLSet: !cfg.Slack.URL.IsEmpty()}}
	case cfg.MicrosoftTeams != nil:
		return &NotificationDestinationConfig{MicrosoftTeams: &NotificationDestinationMicrosoftTeams{URLSet: !cfg.MicrosoftTeams.URL.IsEmpty()}}
	case cfg.Pagerduty != nil:
		return &NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{IntegrationKeySet: !cfg.Pagerduty.IntegrationKey.IsEmpty()}}
	case cfg.GenericWebhook != nil:
		return &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{
			URLSet:      !cfg.GenericWebhook.URL.IsEmpty(),
			UsernameSet: !cfg.GenericWebhook.Username.IsEmpty(),
			PasswordSet: !cfg.GenericWebhook.Password.IsEmpty(),
		}}
	}
	return nil
}

// notificationDestinationUpdateConfig returns the configuration an update
// sends: the desired one, or — when none is desired — the current addresses
// of an email destination, so a rename resends a complete configuration.
// Other types cannot be resent (their secrets are write-only) and yield nil.
func notificationDestinationUpdateConfig(desired, current *NotificationDestinationState) *NotificationDestinationConfig {
	if desired.Config != nil {
		return desired.Config
	}
	if current.Config != nil && current.Config.Email != nil {
		return &NotificationDestinationConfig{Email: current.Config.Email}
	}
	return nil
}

// notificationDestinationNeedsUpdate reports whether Set has anything to send
// for an existing destination. A desired configuration is always sent,
// because write-only secrets cannot be compared.
func notificationDestinationNeedsUpdate(desired, current *NotificationDestinationState) bool {
	if desired.Config != nil {
		return true
	}
	return desired.DisplayName != "" && desired.DisplayName != current.DisplayName
}

// buildNotificationDestinationCreateRequest builds the create request.
func buildNotificationDestinationCreateRequest(desired *NotificationDestinationState) notificationdestinations.CreateNotificationDestinationRequest {
	return notificationdestinations.CreateNotificationDestinationRequest{
		DisplayName: new(desired.DisplayName),
		Config:      buildNotificationDestinationConfig(desired.Config),
	}
}

// buildNotificationDestinationUpdateRequest builds the update request: an
// empty display name is omitted and keeps the current one.
func buildNotificationDestinationUpdateRequest(desired, current *NotificationDestinationState) notificationdestinations.UpdateNotificationDestinationRequest {
	return notificationdestinations.UpdateNotificationDestinationRequest{
		Id:          new(current.ID),
		DisplayName: optional(desired.DisplayName),
		Config:      buildNotificationDestinationConfig(notificationDestinationUpdateConfig(desired, current)),
	}
}

// projectNotificationDestinationCreate returns the state Set's create path
// would produce. id is computed by the server and stays empty.
func projectNotificationDestinationCreate(desired *NotificationDestinationState) NotificationDestinationState {
	destinationType, _ := notificationDestinationConfigType(desired.Config)
	projected := NotificationDestinationState{
		DisplayName:     desired.DisplayName,
		DestinationType: destinationType,
		Config:          notificationDestinationConfigAsRead(desired.Config),
	}
	projected.SetExist(true)
	return projected
}

// projectNotificationDestinationUpdate mirrors the update request: a
// non-empty desired display name wins, a desired configuration replaces the
// current one (as the API would report it), and id and destination_type
// carry over.
func projectNotificationDestinationUpdate(desired, current *NotificationDestinationState) NotificationDestinationState {
	projected := *current
	if desired.DisplayName != "" {
		projected.DisplayName = desired.DisplayName
	}
	if desired.Config != nil {
		projected.Config = notificationDestinationConfigAsRead(desired.Config)
	}
	projected.SetExist(true)
	return projected
}

// notificationDestinationAddressesEqual compares two address lists as sets.
func notificationDestinationAddressesEqual(a, b []string) bool {
	as, bs := slices.Clone(a), slices.Clone(b)
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(slices.Compact(as), slices.Compact(bs))
}

// notificationDestinationConfigDiffers reports whether the actual
// configuration fails to satisfy the desired one. Email addresses are compared
// as a set. Secrets cannot be read back, so for the other types the type has
// to match and every secret the desired state supplies has to be set.
func notificationDestinationConfigDiffers(desired, actual *NotificationDestinationConfig) bool {
	if desired == nil {
		return false
	}
	desiredType, _ := notificationDestinationConfigType(desired)
	actualType, _ := notificationDestinationConfigType(actual)
	if desiredType != actualType {
		return true
	}
	switch {
	case desired.Email != nil:
		return !notificationDestinationAddressesEqual(desired.Email.Addresses, actual.Email.Addresses)
	case desired.Slack != nil:
		return !desired.Slack.URL.IsEmpty() && !actual.Slack.URLSet
	case desired.MicrosoftTeams != nil:
		return !desired.MicrosoftTeams.URL.IsEmpty() && !actual.MicrosoftTeams.URLSet
	case desired.Pagerduty != nil:
		return !desired.Pagerduty.IntegrationKey.IsEmpty() && !actual.Pagerduty.IntegrationKeySet
	case desired.GenericWebhook != nil:
		return (!desired.GenericWebhook.URL.IsEmpty() && !actual.GenericWebhook.URLSet) ||
			(!desired.GenericWebhook.Username.IsEmpty() && !actual.GenericWebhook.UsernameSet) ||
			(!desired.GenericWebhook.Password.IsEmpty() && !actual.GenericWebhook.PasswordSet)
	}
	return false
}

// notificationDestinationDiff returns the properties of an existing
// destination that differ from the desired state.
func notificationDestinationDiff(desired, actual *NotificationDestinationState) []string {
	var differing []string
	if desired.DisplayName != "" && desired.DisplayName != actual.DisplayName {
		differing = append(differing, "display_name")
	}
	if notificationDestinationConfigDiffers(desired.Config, actual.Config) {
		differing = append(differing, "config")
	}
	return differing
}

// findNotificationDestinationByName returns the id of the destination with
// the given display name, an empty string when none exists, or an error when
// the name is ambiguous.
func findNotificationDestinationByName(ctx context.Context, w *notificationdestinations.Client, name string) (string, error) {
	id := ""
	for item, err := range w.ListNotificationDestinationsIter(ctx, notificationdestinations.ListNotificationDestinationsRequest{}) {
		if err != nil {
			return "", err
		}
		if deref(item.DisplayName) != name {
			continue
		}
		if id != "" {
			return "", fmt.Errorf("there are multiple notification destinations named %q", name)
		}
		id = deref(item.Id)
	}
	return id, nil
}

// waitForNotificationDestinationName waits until a lookup by name finds the
// destination that was just created or renamed. The API has no get by name,
// and its listing can lag behind a write for a moment: a Set that returned
// earlier would let the next get or test by display_name report the
// destination as missing, and let the next set create a duplicate. The write
// itself succeeded, so a listing that fails or never catches up is logged
// and not returned as an error.
func waitForNotificationDestinationName(ctx context.Context, id, name string, find func(context.Context, string) (string, error)) {
	found, err := readBackUntil(ctx,
		func(ctx context.Context) (string, error) { return find(ctx, name) },
		func(found string) bool { return found == id })
	switch {
	case err != nil:
		logWarnf(MsgNameLookupFailed, "NotificationDestination", "display_name="+name, err.Error())
	case found != id:
		logWarnf(MsgNameLookupLagging, "NotificationDestination", "display_name="+name)
	}
}

func (h *NotificationDestinationHandler) Get(ctx context.Context, in NotificationDestinationState) (NotificationDestinationState, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, notificationdestinations.NewClient)
	if err != nil {
		return in, err
	}

	id := in.ID
	if id == "" {
		logDebugf(MsgLookup, "NotificationDestination", "display_name="+in.DisplayName)
		id, err = findNotificationDestinationByName(ctx, w, in.DisplayName)
		if err != nil {
			return in, fmt.Errorf("failed to look up notification destination: %w", err)
		}
		if id == "" {
			logInfof(MsgNotFound, "NotificationDestination", "display_name="+in.DisplayName)
			return dsc.NotFound(NotificationDestinationState{DisplayName: in.DisplayName}, "NotificationDestination", "display_name="+in.DisplayName)
		}
	}

	logDebugf(MsgLookup, "NotificationDestination", "id="+id)
	d, err := w.GetNotificationDestination(ctx, notificationdestinations.GetNotificationDestinationRequest{Id: new(id)})
	if err != nil {
		// Only the API saying that the id does not exist means absent; any
		// other failure says nothing about the destination.
		if isNotFound(err) {
			logInfof(MsgNotFound, "NotificationDestination", "id="+id)
			return dsc.NotFound(NotificationDestinationState{ID: in.ID, DisplayName: in.DisplayName}, "NotificationDestination", "id="+id)
		}
		return in, fmt.Errorf("failed to get notification destination: %w", err)
	}
	return notificationDestinationToState(d), nil
}

func (h *NotificationDestinationHandler) Set(ctx context.Context, desired NotificationDestinationState) (NotificationDestinationState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		if err := validateNotificationDestinationUpdate(&desired, &current); err != nil {
			return desired, err
		}
		if !notificationDestinationNeedsUpdate(&desired, &current) {
			logDebugf(MsgAlreadyExists, "NotificationDestination", "id="+current.ID)
			return current, nil
		}
		w, err := workspaceClient(ctx, notificationdestinations.NewClient)
		if err != nil {
			return desired, err
		}
		logInfof(MsgUpdate, "NotificationDestination", "id="+current.ID)
		if _, err := w.UpdateNotificationDestination(ctx, buildNotificationDestinationUpdateRequest(&desired, &current)); err != nil {
			return desired, fmt.Errorf("failed to update notification destination: %w", err)
		}
		if desired.DisplayName != "" && desired.DisplayName != current.DisplayName {
			waitForNotificationDestinationName(ctx, current.ID, desired.DisplayName, func(ctx context.Context, name string) (string, error) {
				return findNotificationDestinationByName(ctx, w, name)
			})
		}
		return h.Get(ctx, NotificationDestinationState{ID: current.ID})
	}

	if err := validateNotificationDestinationCreate(&desired); err != nil {
		return desired, err
	}
	w, err := workspaceClient(ctx, notificationdestinations.NewClient)
	if err != nil {
		return desired, err
	}
	logInfof(MsgCreate, "NotificationDestination", "display_name="+desired.DisplayName)
	created, err := w.CreateNotificationDestination(ctx, buildNotificationDestinationCreateRequest(&desired))
	if err != nil {
		return desired, fmt.Errorf("failed to create notification destination: %w", err)
	}
	id := deref(created.Id)
	waitForNotificationDestinationName(ctx, id, desired.DisplayName, func(ctx context.Context, name string) (string, error) {
		return findNotificationDestinationByName(ctx, w, name)
	})
	return h.Get(ctx, NotificationDestinationState{ID: id, DisplayName: desired.DisplayName})
}

// SetWhatIf predicts the state Set would produce without touching the
// destination.
func (h *NotificationDestinationHandler) SetWhatIf(ctx context.Context, desired NotificationDestinationState) (NotificationDestinationState, error) {
	if err := requireAtLeastOne("id or display_name", desired.ID, desired.DisplayName); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if current.ShouldExist() {
		if err := validateNotificationDestinationUpdate(&desired, &current); err != nil {
			return desired, err
		}
		if !notificationDestinationNeedsUpdate(&desired, &current) {
			logDebugf(MsgAlreadyExists, "NotificationDestination", "id="+current.ID)
			return current, nil
		}
		logInfof(MsgWhatIfUpdate, "NotificationDestination", "id="+current.ID)
		return projectNotificationDestinationUpdate(&desired, &current), nil
	}

	if err := validateNotificationDestinationCreate(&desired); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "NotificationDestination", "display_name="+desired.DisplayName)
	return projectNotificationDestinationCreate(&desired), nil
}

func (h *NotificationDestinationHandler) Test(ctx context.Context, desired NotificationDestinationState) (dsc.TestResult[NotificationDestinationState], error) {
	actual, err := h.Get(ctx, desired)
	if err != nil {
		return dsc.TestResult[NotificationDestinationState]{}, err
	}

	result := dsc.TestResult[NotificationDestinationState]{ActualState: actual}
	// Settle existence first: the property comparison below only makes sense
	// for a destination that exists and should exist.
	if diff, decided := existenceDiff(desired.ShouldExist(), actual.ShouldExist()); decided {
		result.DifferingProperties = diff
		return result, nil
	}
	result.DifferingProperties = notificationDestinationDiff(&desired, &actual)
	return result, nil
}

func (h *NotificationDestinationHandler) Delete(ctx context.Context, in NotificationDestinationState) error {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil // deleting an absent destination succeeds
	}

	w, err := workspaceClient(ctx, notificationdestinations.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "NotificationDestination", "id="+current.ID)
	if _, err := w.DeleteNotificationDestination(ctx, notificationdestinations.DeleteNotificationDestinationRequest{Id: new(current.ID)}); err != nil && !isNotFound(err) {
		return err
	}
	return nil
}

// notificationDestinationKey renders the identifying property of a state for
// messages: the id when known, otherwise the display name.
func notificationDestinationKey(in *NotificationDestinationState) string {
	if in.ID != "" {
		return "id=" + in.ID
	}
	return "display_name=" + in.DisplayName
}

// DeleteWhatIf reports what Delete would do without deleting the destination.
func (h *NotificationDestinationHandler) DeleteWhatIf(ctx context.Context, in NotificationDestinationState) ([]string, error) {
	if err := requireAtLeastOne("id or display_name", in.ID, in.DisplayName); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	if !current.ShouldExist() {
		return whatIfDelete(false, "NotificationDestination", notificationDestinationKey(&in)), nil
	}
	// Name the destination by both properties: the id is what Delete acts on,
	// the display name is what a reader recognizes.
	key := joinNonEmpty(" ", "id="+current.ID, notificationDestinationNamePart(&current))
	return whatIfDelete(true, "NotificationDestination", key), nil
}

// notificationDestinationNamePart renders the display name for a message, or
// nothing for a destination without one.
func notificationDestinationNamePart(in *NotificationDestinationState) string {
	if in.DisplayName == "" {
		return ""
	}
	return "display_name=" + in.DisplayName
}

func (h *NotificationDestinationHandler) Export(ctx context.Context, _ NotificationDestinationState) ([]NotificationDestinationState, error) {
	w, err := workspaceClient(ctx, notificationdestinations.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "NotificationDestination")
	items, err := collectAll(w.ListNotificationDestinationsIter(ctx, notificationdestinations.ListNotificationDestinationsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list notification destinations: %w", err)
	}

	var all []NotificationDestinationState
	for _, item := range items {
		state := NotificationDestinationState{
			ID:              deref(item.Id),
			DisplayName:     deref(item.DisplayName),
			DestinationType: string(item.DestinationType),
			Config:          notificationDestinationConfigFromSDK(item.Config),
		}
		// The list omits the configuration for some callers; read it per item.
		if state.Config == nil && state.ID != "" {
			d, err := w.GetNotificationDestination(ctx, notificationdestinations.GetNotificationDestinationRequest{Id: item.Id})
			switch {
			case err == nil:
				state.Config = notificationDestinationConfigFromSDK(d.Config)
			case isNotFound(err):
				// Deleted since it was listed: nothing left to export.
				continue
			default:
				// The destination exists but its configuration could not be
				// read; export it by identity and say what is missing.
				logWarnf(MsgExportSkipped, "NotificationDestination", "config of id="+state.ID, err.Error())
			}
		}
		state.SetExist(true)
		all = append(all, state)
	}
	return all, nil
}
