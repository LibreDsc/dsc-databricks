package resources

import "testing"

// TestBuildConnectionUpdate guards the options null-out hazard: the
// connections API replaces the whole options map on update, so an update
// with an empty desired map would clear the connection's options on the
// server. No options → no update request at all.
func TestBuildConnectionUpdate(t *testing.T) {
	t.Run("nil when options empty", func(t *testing.T) {
		if req := buildConnectionUpdate(&ConnectionState{Name: "c", Owner: "o"}); req != nil {
			t.Errorf("buildConnectionUpdate = %+v, want nil for empty options", req)
		}
	})

	t.Run("full map resend with owner", func(t *testing.T) {
		req := buildConnectionUpdate(&ConnectionState{
			Name:    "c",
			Owner:   "o",
			Options: map[string]string{"host": "h", "port": "443"},
		})
		if req == nil {
			t.Fatal("expected update request")
		}
		if deref(req.NameArg) != "c" || deref(req.Owner) != "o" {
			t.Errorf("identity fields not mapped: %+v", req)
		}
		if len(req.Options) != 2 || req.Options["host"] != "h" {
			t.Errorf("Options not mapped: %+v", req.Options)
		}
	})

	t.Run("empty owner is omitted", func(t *testing.T) {
		req := buildConnectionUpdate(&ConnectionState{Name: "c", Options: map[string]string{"host": "h"}})
		if req == nil || req.Owner != nil {
			t.Errorf("Owner = %v, want omitted when empty", req)
		}
	})
}

func TestConnectionStateExportName(t *testing.T) {
	if got := (ConnectionState{Name: "warehouse"}).ExportName(); got != "warehouse" {
		t.Errorf("ExportName() = %q, want warehouse", got)
	}
	if got := (ConnectionState{}).ExportName(); got != "" {
		t.Errorf("ExportName() without a name = %q, want empty so the engine generates one", got)
	}
}

func TestConnectionDeleteWhatIfRequiresName(t *testing.T) {
	messages, err := (&ConnectionHandler{}).DeleteWhatIf(t.Context(), ConnectionState{})
	assertUCInvalidInput(t, err)
	if messages != nil {
		t.Errorf("messages = %v, want none on invalid input", messages)
	}
}
