package resources

import "testing"

func TestCatalogStateExportName(t *testing.T) {
	if got := (CatalogState{Name: "main"}).ExportName(); got != "main" {
		t.Errorf("ExportName() = %q, want main", got)
	}
	if got := (CatalogState{}).ExportName(); got != "" {
		t.Errorf("ExportName() without a name = %q, want empty so the engine generates one", got)
	}
}

func TestCatalogDeleteWhatIfRequiresName(t *testing.T) {
	messages, err := (&CatalogHandler{}).DeleteWhatIf(t.Context(), CatalogState{})
	assertUCInvalidInput(t, err)
	if messages != nil {
		t.Errorf("messages = %v, want none on invalid input", messages)
	}
}
