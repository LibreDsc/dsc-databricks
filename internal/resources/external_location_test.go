package resources

import "testing"

func TestExternalLocationStateExportName(t *testing.T) {
	if got := (ExternalLocationState{Name: "landing"}).ExportName(); got != "landing" {
		t.Errorf("ExportName() = %q, want landing", got)
	}
	if got := (ExternalLocationState{}).ExportName(); got != "" {
		t.Errorf("ExportName() without a name = %q, want empty so the engine generates one", got)
	}
}

func TestExternalLocationDeleteWhatIfRequiresName(t *testing.T) {
	messages, err := (&ExternalLocationHandler{}).DeleteWhatIf(t.Context(), ExternalLocationState{})
	assertUCInvalidInput(t, err)
	if messages != nil {
		t.Errorf("messages = %v, want none on invalid input", messages)
	}
}
