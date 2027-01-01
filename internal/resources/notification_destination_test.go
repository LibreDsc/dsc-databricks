package resources

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/notificationdestinations/v1"
)

func notificationDestinationEmailConfig(addresses ...string) *NotificationDestinationConfig {
	return &NotificationDestinationConfig{Email: &NotificationDestinationEmail{Addresses: addresses}}
}

func existingNotificationDestination(destinationType string, cfg *NotificationDestinationConfig) NotificationDestinationState {
	state := NotificationDestinationState{ID: "id-1", DisplayName: "on-call", DestinationType: destinationType, Config: cfg}
	state.SetExist(true)
	return state
}

func TestNotificationDestinationConfigType(t *testing.T) {
	tests := []struct {
		cfg        *NotificationDestinationConfig
		name       string
		wantType   string
		wantBlocks int
	}{
		{name: "nil", cfg: nil},
		{name: "empty", cfg: &NotificationDestinationConfig{}},
		{name: "email", cfg: notificationDestinationEmailConfig("a@example.com"), wantType: "EMAIL", wantBlocks: 1},
		{name: "slack", cfg: &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{}}, wantType: "SLACK", wantBlocks: 1},
		{name: "teams", cfg: &NotificationDestinationConfig{MicrosoftTeams: &NotificationDestinationMicrosoftTeams{}}, wantType: "MICROSOFT_TEAMS", wantBlocks: 1},
		{name: "pagerduty", cfg: &NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{}}, wantType: "PAGERDUTY", wantBlocks: 1},
		{name: "webhook", cfg: &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{}}, wantType: "WEBHOOK", wantBlocks: 1},
		{
			name:       "two blocks",
			cfg:        &NotificationDestinationConfig{Email: &NotificationDestinationEmail{}, Slack: &NotificationDestinationSlack{}},
			wantType:   "SLACK",
			wantBlocks: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotBlocks := notificationDestinationConfigType(tt.cfg)
			if gotType != tt.wantType || gotBlocks != tt.wantBlocks {
				t.Errorf("got (%q, %d), want (%q, %d)", gotType, gotBlocks, tt.wantType, tt.wantBlocks)
			}
		})
	}
}

func TestValidateNotificationDestinationConfig(t *testing.T) {
	tests := []struct {
		cfg     *NotificationDestinationConfig
		name    string
		wantErr bool
	}{
		{name: "email with addresses", cfg: notificationDestinationEmailConfig("a@example.com")},
		{name: "email without addresses", cfg: notificationDestinationEmailConfig(), wantErr: true},
		{name: "slack with url", cfg: &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URL: "https://hooks.example.com/x"}}},
		{name: "slack without url", cfg: &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{}}, wantErr: true},
		{name: "teams without url", cfg: &NotificationDestinationConfig{MicrosoftTeams: &NotificationDestinationMicrosoftTeams{}}, wantErr: true},
		{name: "pagerduty with key", cfg: &NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{IntegrationKey: "k"}}},
		{name: "pagerduty without key", cfg: &NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{}}, wantErr: true},
		{name: "webhook with url", cfg: &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{URL: "https://example.com"}}},
		{name: "webhook without url", cfg: &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{Username: "u"}}, wantErr: true},
		{name: "no block", cfg: &NotificationDestinationConfig{}, wantErr: true},
		{
			name:    "two blocks",
			cfg:     &NotificationDestinationConfig{Email: &NotificationDestinationEmail{Addresses: []string{"a@example.com"}}, Slack: &NotificationDestinationSlack{URL: "https://x"}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateNotificationDestinationConfig(tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				var exitErr *dsc.ExitCodeError
				if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
					t.Errorf("err = %v, want invalid-input exit code", err)
				}
			}
		})
	}
}

func TestValidateNotificationDestinationCreate(t *testing.T) {
	tests := []struct {
		name    string
		state   NotificationDestinationState
		wantErr bool
	}{
		{name: "complete", state: NotificationDestinationState{DisplayName: "d", Config: notificationDestinationEmailConfig("a@example.com")}},
		{name: "no display name", state: NotificationDestinationState{ID: "x", Config: notificationDestinationEmailConfig("a@example.com")}, wantErr: true},
		{name: "no config", state: NotificationDestinationState{DisplayName: "d"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := validateNotificationDestinationCreate(&tt.state); (err != nil) != tt.wantErr {
				t.Errorf("err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateNotificationDestinationUpdate(t *testing.T) {
	current := existingNotificationDestination("EMAIL", notificationDestinationEmailConfig("a@example.com"))

	if err := validateNotificationDestinationUpdate(&NotificationDestinationState{DisplayName: "renamed"}, &current); err != nil {
		t.Errorf("an update without config must pass: %v", err)
	}
	if err := validateNotificationDestinationUpdate(&NotificationDestinationState{Config: notificationDestinationEmailConfig("b@example.com")}, &current); err != nil {
		t.Errorf("an update of the same type must pass: %v", err)
	}
	slack := NotificationDestinationState{Config: &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URL: "https://x"}}}
	if err := validateNotificationDestinationUpdate(&slack, &current); err == nil {
		t.Errorf("changing the destination type must be rejected")
	}
	if err := validateNotificationDestinationUpdate(&NotificationDestinationState{Config: notificationDestinationEmailConfig()}, &current); err == nil {
		t.Errorf("an incomplete configuration must be rejected")
	}
}

func TestNotificationDestinationConfigRoundTrip(t *testing.T) {
	t.Run("email", func(t *testing.T) {
		sdk := buildNotificationDestinationConfig(notificationDestinationEmailConfig("a@example.com", "b@example.com"))
		email, ok := sdk.Config.(*notificationdestinations.Config_Config_Email)
		if !ok {
			t.Fatalf("config = %T, want email", sdk.Config)
		}
		if !slices.Equal(email.Email.Addresses, []string{"a@example.com", "b@example.com"}) {
			t.Errorf("addresses = %v", email.Email.Addresses)
		}
		back := notificationDestinationConfigFromSDK(sdk)
		if back.Email == nil || len(back.Email.Addresses) != 2 {
			t.Errorf("round trip = %+v", back)
		}
	})

	t.Run("webhook omits empty secrets", func(t *testing.T) {
		sdk := buildNotificationDestinationConfig(&NotificationDestinationConfig{
			GenericWebhook: &NotificationDestinationGenericWebhook{URL: "https://example.com"},
		})
		hook, ok := sdk.Config.(*notificationdestinations.Config_Config_GenericWebhook)
		if !ok {
			t.Fatalf("config = %T, want generic webhook", sdk.Config)
		}
		if deref(hook.GenericWebhook.Url) != "https://example.com" {
			t.Errorf("url = %q", deref(hook.GenericWebhook.Url))
		}
		if hook.GenericWebhook.Username != nil || hook.GenericWebhook.Password != nil {
			t.Errorf("empty username and password must be omitted")
		}
	})

	t.Run("each secret type maps to its oneof", func(t *testing.T) {
		if _, ok := buildNotificationDestinationConfig(&NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URL: "u"}}).Config.(*notificationdestinations.Config_Config_Slack); !ok {
			t.Errorf("slack not mapped")
		}
		if _, ok := buildNotificationDestinationConfig(&NotificationDestinationConfig{MicrosoftTeams: &NotificationDestinationMicrosoftTeams{URL: "u"}}).Config.(*notificationdestinations.Config_Config_MicrosoftTeams); !ok {
			t.Errorf("microsoft teams not mapped")
		}
		if _, ok := buildNotificationDestinationConfig(&NotificationDestinationConfig{Pagerduty: &NotificationDestinationPagerduty{IntegrationKey: "k"}}).Config.(*notificationdestinations.Config_Config_Pagerduty); !ok {
			t.Errorf("pagerduty not mapped")
		}
	})

	t.Run("nil and empty yield nil", func(t *testing.T) {
		if buildNotificationDestinationConfig(nil) != nil || buildNotificationDestinationConfig(&NotificationDestinationConfig{}) != nil {
			t.Errorf("a configuration without a block must build nil")
		}
		if notificationDestinationConfigFromSDK(nil) != nil {
			t.Errorf("nil SDK config must convert to nil")
		}
	})

	t.Run("unmodelled types convert to nil", func(t *testing.T) {
		sdk := &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_EventBridge{}}
		if notificationDestinationConfigFromSDK(sdk) != nil {
			t.Errorf("an unmodelled destination type must convert to nil")
		}
	})
}

func TestNotificationDestinationToState(t *testing.T) {
	state := notificationDestinationToState(&notificationdestinations.NotificationDestination{
		Id:              new("id-1"),
		DisplayName:     new("hook"),
		DestinationType: notificationdestinations.DestinationType_Webhook,
		Config: &notificationdestinations.Config{Config: &notificationdestinations.Config_Config_GenericWebhook{
			GenericWebhook: notificationdestinations.GenericWebhookConfig{UrlSet: new(true), UsernameSet: new(true)},
		}},
	})
	if state.ID != "id-1" || state.DisplayName != "hook" || state.DestinationType != "WEBHOOK" {
		t.Errorf("state = %+v", state)
	}
	hook := state.Config.GenericWebhook
	if hook == nil || !hook.URLSet || !hook.UsernameSet || hook.PasswordSet || hook.URL != "" {
		t.Errorf("webhook = %+v", hook)
	}
	assertExistTrue(t, state.Exist)
}

func TestBuildNotificationDestinationRequests(t *testing.T) {
	desired := NotificationDestinationState{DisplayName: "on-call", Config: notificationDestinationEmailConfig("a@example.com")}
	create := buildNotificationDestinationCreateRequest(&desired)
	if deref(create.DisplayName) != "on-call" || create.Config == nil {
		t.Errorf("create request = %+v", create)
	}

	current := existingNotificationDestination("EMAIL", notificationDestinationEmailConfig("old@example.com"))

	t.Run("rename only resends the current email config", func(t *testing.T) {
		update := buildNotificationDestinationUpdateRequest(&NotificationDestinationState{ID: "id-1", DisplayName: "renamed"}, &current)
		if deref(update.Id) != "id-1" || deref(update.DisplayName) != "renamed" {
			t.Errorf("update request = %+v", update)
		}
		email, ok := update.Config.Config.(*notificationdestinations.Config_Config_Email)
		if !ok || !slices.Equal(email.Email.Addresses, []string{"old@example.com"}) {
			t.Errorf("config = %+v, want the current addresses", update.Config)
		}
	})

	t.Run("empty display name is omitted", func(t *testing.T) {
		update := buildNotificationDestinationUpdateRequest(&NotificationDestinationState{ID: "id-1", Config: notificationDestinationEmailConfig("new@example.com")}, &current)
		if update.DisplayName != nil {
			t.Errorf("display name must be omitted, got %q", deref(update.DisplayName))
		}
		email := update.Config.Config.(*notificationdestinations.Config_Config_Email)
		if !slices.Equal(email.Email.Addresses, []string{"new@example.com"}) {
			t.Errorf("addresses = %v", email.Email.Addresses)
		}
	})

	t.Run("secret types cannot be resent", func(t *testing.T) {
		slack := existingNotificationDestination("SLACK", &NotificationDestinationConfig{Slack: &NotificationDestinationSlack{URLSet: true}})
		update := buildNotificationDestinationUpdateRequest(&NotificationDestinationState{DisplayName: "renamed"}, &slack)
		if update.Config != nil {
			t.Errorf("config must be omitted for a secret-bearing type, got %+v", update.Config)
		}
	})
}

func TestNotificationDestinationNeedsUpdate(t *testing.T) {
	current := existingNotificationDestination("EMAIL", notificationDestinationEmailConfig("a@example.com"))
	tests := []struct {
		name    string
		desired NotificationDestinationState
		want    bool
	}{
		{name: "identity only", desired: NotificationDestinationState{DisplayName: "on-call"}, want: false},
		{name: "id only", desired: NotificationDestinationState{ID: "id-1"}, want: false},
		{name: "rename", desired: NotificationDestinationState{ID: "id-1", DisplayName: "renamed"}, want: true},
		{name: "config given", desired: NotificationDestinationState{DisplayName: "on-call", Config: notificationDestinationEmailConfig("a@example.com")}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := notificationDestinationNeedsUpdate(&tt.desired, &current); got != tt.want {
				t.Errorf("needs update = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNotificationDestinationDiff(t *testing.T) {
	email := existingNotificationDestination("EMAIL", notificationDestinationEmailConfig("a@example.com", "b@example.com"))
	hook := existingNotificationDestination("WEBHOOK", &NotificationDestinationConfig{
		GenericWebhook: &NotificationDestinationGenericWebhook{URLSet: true},
	})

	tests := []struct {
		name    string
		desired NotificationDestinationState
		actual  NotificationDestinationState
		want    []string
	}{
		{name: "identity only", desired: NotificationDestinationState{DisplayName: "on-call"}, actual: email},
		{
			name:    "addresses in another order",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: notificationDestinationEmailConfig("b@example.com", "a@example.com")},
			actual:  email,
		},
		{
			name:    "addresses differ",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: notificationDestinationEmailConfig("a@example.com")},
			actual:  email,
			want:    []string{"config"},
		},
		{
			name:    "display name differs",
			desired: NotificationDestinationState{ID: "id-1", DisplayName: "renamed"},
			actual:  email,
			want:    []string{"display_name"},
		},
		{
			name: "write-only secret that is set does not differ",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: &NotificationDestinationConfig{
				GenericWebhook: &NotificationDestinationGenericWebhook{URL: "https://example.com"},
			}},
			actual: hook,
		},
		{
			name: "secret that is not set differs",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: &NotificationDestinationConfig{
				GenericWebhook: &NotificationDestinationGenericWebhook{URL: "https://example.com", Password: "p"},
			}},
			actual: hook,
			want:   []string{"config"},
		},
		{
			name: "type differs",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: &NotificationDestinationConfig{
				Slack: &NotificationDestinationSlack{URL: "https://x"},
			}},
			actual: email,
			want:   []string{"config"},
		},
		{
			name:    "actual config not readable",
			desired: NotificationDestinationState{DisplayName: "on-call", Config: notificationDestinationEmailConfig("a@example.com")},
			actual:  existingNotificationDestination("EMAIL", nil),
			want:    []string{"config"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := notificationDestinationDiff(&tt.desired, &tt.actual)
			if !slices.Equal(got, tt.want) {
				t.Errorf("diff = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProjectNotificationDestinationCreate(t *testing.T) {
	desired := NotificationDestinationState{
		ID:          "ignored",
		DisplayName: "hook",
		Config: &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{
			URL: "https://example.com", Username: "u", Password: "p",
		}},
	}

	projected := projectNotificationDestinationCreate(&desired)

	if projected.ID != "" {
		t.Errorf("id must stay empty on create, got %q", projected.ID)
	}
	if projected.DisplayName != "hook" || projected.DestinationType != "WEBHOOK" {
		t.Errorf("projected = %+v", projected)
	}
	want := &NotificationDestinationGenericWebhook{URLSet: true, UsernameSet: true, PasswordSet: true}
	if !reflect.DeepEqual(projected.Config.GenericWebhook, want) {
		t.Errorf("webhook = %+v, want secrets blanked and flags set", projected.Config.GenericWebhook)
	}
	assertExistTrue(t, projected.Exist)
	if desired.Exist != nil || desired.Config.GenericWebhook.URL == "" {
		t.Errorf("projection must not mutate desired")
	}
}

func TestProjectNotificationDestinationUpdate(t *testing.T) {
	current := existingNotificationDestination("EMAIL", notificationDestinationEmailConfig("old@example.com"))

	t.Run("empty desired fields keep current values", func(t *testing.T) {
		projected := projectNotificationDestinationUpdate(&NotificationDestinationState{ID: "id-1"}, &current)
		if projected.DisplayName != "on-call" || projected.ID != "id-1" || projected.DestinationType != "EMAIL" {
			t.Errorf("projected = %+v", projected)
		}
		if !slices.Equal(projected.Config.Email.Addresses, []string{"old@example.com"}) {
			t.Errorf("addresses = %v", projected.Config.Email.Addresses)
		}
		assertExistTrue(t, projected.Exist)
	})

	t.Run("desired display name and config win", func(t *testing.T) {
		desired := NotificationDestinationState{ID: "id-1", DisplayName: "renamed", Config: notificationDestinationEmailConfig("new@example.com")}
		projected := projectNotificationDestinationUpdate(&desired, &current)
		if projected.DisplayName != "renamed" {
			t.Errorf("display_name = %q", projected.DisplayName)
		}
		if !slices.Equal(projected.Config.Email.Addresses, []string{"new@example.com"}) {
			t.Errorf("addresses = %v", projected.Config.Email.Addresses)
		}
		if projected.ID != "id-1" || projected.DestinationType != "EMAIL" {
			t.Errorf("id and destination_type must carry over: %+v", projected)
		}
		if !slices.Equal(current.Config.Email.Addresses, []string{"old@example.com"}) {
			t.Errorf("projection must not mutate current")
		}
	})
}

// TestNotificationDestinationAcceptsSecureInput: every secret of a
// configuration takes a plain string or the engine's secure wrapper, and the
// request carries the value either way.
func TestNotificationDestinationAcceptsSecureInput(t *testing.T) {
	inputs := map[string]string{
		"plain":   `{"display_name":"hook","config":{"generic_webhook":{"url":"https://example.com/hook","username":"u","password":"p"}}}`,
		"wrapped": `{"display_name":"hook","config":{"generic_webhook":{"url":{"secureString":"https://example.com/hook"},"username":{"secureString":"u"},"password":{"secureString":"p"}}}}`,
	}
	for name, input := range inputs {
		t.Run("webhook "+name, func(t *testing.T) {
			var state NotificationDestinationState
			if err := json.Unmarshal([]byte(input), &state); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if err := validateNotificationDestinationCreate(&state); err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			hook, ok := buildNotificationDestinationCreateRequest(&state).Config.Config.(*notificationdestinations.Config_Config_GenericWebhook)
			if !ok {
				t.Fatalf("config is not a generic webhook")
			}
			if deref(hook.GenericWebhook.Url) != "https://example.com/hook" || deref(hook.GenericWebhook.Username) != "u" || deref(hook.GenericWebhook.Password) != "p" {
				t.Errorf("request does not carry the secrets")
			}
		})
	}

	t.Run("slack, teams and pagerduty wrappers", func(t *testing.T) {
		var slack, teams, pagerduty NotificationDestinationState
		for input, state := range map[string]*NotificationDestinationState{
			`{"config":{"slack":{"url":{"secureString":"https://hooks.slack.example/x"}}}}`:     &slack,
			`{"config":{"microsoft_teams":{"url":{"secureString":"https://teams.example/x"}}}}`: &teams,
			`{"config":{"pagerduty":{"integration_key":{"secureString":"key-1"}}}}`:             &pagerduty,
		} {
			if err := json.Unmarshal([]byte(input), state); err != nil {
				t.Fatalf("unmarshal %s: %v", input, err)
			}
		}
		if slack.Config.Slack.URL.Value() != "https://hooks.slack.example/x" {
			t.Errorf("slack url not read from the wrapper")
		}
		if teams.Config.MicrosoftTeams.URL.Value() != "https://teams.example/x" {
			t.Errorf("teams url not read from the wrapper")
		}
		if pagerduty.Config.Pagerduty.IntegrationKey.Value() != "key-1" {
			t.Errorf("pagerduty integration key not read from the wrapper")
		}
	})
}

// TestNotificationDestinationOutputCarriesNoSecrets: what Get and the what-if
// projections return never holds a secret, only the *_set flags.
func TestNotificationDestinationOutputCarriesNoSecrets(t *testing.T) {
	desired := NotificationDestinationState{
		DisplayName: "hook",
		Config: &NotificationDestinationConfig{GenericWebhook: &NotificationDestinationGenericWebhook{
			URL: "https://example.com/canary-url", Username: "canary-user", Password: "canary-password",
		}},
	}
	current := existingNotificationDestination("WEBHOOK", &NotificationDestinationConfig{
		GenericWebhook: &NotificationDestinationGenericWebhook{URLSet: true},
	})

	for name, state := range map[string]NotificationDestinationState{
		"create projection": projectNotificationDestinationCreate(&desired),
		"update projection": projectNotificationDestinationUpdate(&desired, &current),
	} {
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatalf("%s: marshal: %v", name, err)
		}
		if strings.Contains(string(raw), "canary") || strings.Contains(string(raw), "secureString") {
			t.Errorf("%s leaks a secret: %s", name, raw)
		}
		if !strings.Contains(string(raw), `"password_set":true`) {
			t.Errorf("%s must report the secrets as set: %s", name, raw)
		}
	}
}

// TestNotificationDestinationSchemaMarksSecretsWriteOnly: the secrets are
// secure strings in the schema, while the email addresses and the *_set flags
// stay ordinary properties.
func TestNotificationDestinationSchemaMarksSecretsWriteOnly(t *testing.T) {
	schema, err := dsc.GenerateSchema[NotificationDestinationState](notificationDestinationConfig().SchemaOptions)
	if err != nil {
		t.Fatalf("GenerateSchema: %v", err)
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	type property struct {
		Properties map[string]property `json:"properties"`
		WriteOnly  bool                `json:"writeOnly"`
	}
	var doc property
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal schema: %v", err)
	}
	config := doc.Properties["config"].Properties

	secrets := map[string][]string{
		"slack":           {"url"},
		"microsoft_teams": {"url"},
		"pagerduty":       {"integration_key"},
		"generic_webhook": {"url", "username", "password"},
	}
	for block, names := range secrets {
		for _, name := range names {
			prop, ok := config[block].Properties[name]
			if !ok {
				t.Errorf("config.%s.%s missing from the schema", block, name)
				continue
			}
			if !prop.WriteOnly {
				t.Errorf("config.%s.%s must be writeOnly", block, name)
			}
		}
	}
	for block, name := range map[string]string{"email": "addresses", "slack": "url_set", "generic_webhook": "password_set"} {
		prop, ok := config[block].Properties[name]
		if !ok {
			t.Errorf("config.%s.%s missing from the schema", block, name)
			continue
		}
		if prop.WriteOnly {
			t.Errorf("config.%s.%s must not be writeOnly", block, name)
		}
	}
	if doc.Properties["display_name"].WriteOnly || doc.Properties["id"].WriteOnly {
		t.Errorf("identity properties must not be writeOnly")
	}
}

func TestNotificationDestinationExportName(t *testing.T) {
	tests := []struct {
		name  string
		state NotificationDestinationState
		want  string
	}{
		{name: "display name wins", state: NotificationDestinationState{ID: "id-1", DisplayName: "on-call"}, want: "on-call"},
		{name: "id as fallback", state: NotificationDestinationState{ID: "id-1"}, want: "id-1"},
		{name: "empty", state: NotificationDestinationState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNotificationDestinationKey(t *testing.T) {
	if got := notificationDestinationKey(&NotificationDestinationState{ID: "id-1", DisplayName: "on-call"}); got != "id=id-1" {
		t.Errorf("key = %q, want the id to win", got)
	}
	if got := notificationDestinationKey(&NotificationDestinationState{DisplayName: "on-call"}); got != "display_name=on-call" {
		t.Errorf("key = %q, want the display name", got)
	}
	if got := notificationDestinationNamePart(&NotificationDestinationState{ID: "id-1"}); got != "" {
		t.Errorf("name part = %q, want empty without a display name", got)
	}
}

// TestNotificationDestinationDeleteWhatIfValidation: the what-if delete
// rejects a state without identity like Delete does, before any client is
// created.
func TestNotificationDestinationDeleteWhatIfValidation(t *testing.T) {
	h := &NotificationDestinationHandler{}
	ctx := context.Background()
	state := NotificationDestinationState{Config: notificationDestinationEmailConfig("a@example.com")}

	messages, err := h.DeleteWhatIf(ctx, state)
	assertInvalidInputContains(t, err, "id or display_name")
	if messages != nil {
		t.Errorf("messages = %v, want none on a validation error", messages)
	}
	assertInvalidInputContains(t, h.Delete(ctx, state), "id or display_name")
}

func TestWaitForNotificationDestinationName(t *testing.T) {
	oldTimeout, oldInterval := settingReadBackTimeout, settingReadBackInterval
	settingReadBackTimeout, settingReadBackInterval = 60*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { settingReadBackTimeout, settingReadBackInterval = oldTimeout, oldInterval })

	tests := []struct {
		err         error
		name        string
		ids         []string // ids returned by successive lookups; the last one repeats
		wantLookups int      // exact number of lookups, 0 when it waits for the timeout
	}{
		{name: "listed at once", ids: []string{"id-1"}, wantLookups: 1},
		{name: "listed after a while", ids: []string{"", "", "id-1"}, wantLookups: 3},
		{name: "never listed gives up", ids: []string{""}},
		{name: "a failing listing gives up", ids: []string{""}, err: errors.New("listing failed"), wantLookups: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lookups := 0
			waitForNotificationDestinationName(t.Context(), "id-1", "on-call", func(_ context.Context, name string) (string, error) {
				if name != "on-call" {
					t.Errorf("looked up %q, want on-call", name)
				}
				lookups++
				return tt.ids[min(lookups, len(tt.ids))-1], tt.err
			})
			if tt.wantLookups != 0 && lookups != tt.wantLookups {
				t.Errorf("lookups = %d, want %d", lookups, tt.wantLookups)
			}
			if tt.wantLookups == 0 && lookups < 2 {
				t.Errorf("lookups = %d, want retries until the timeout", lookups)
			}
		})
	}
}
