package resources

import "testing"

func TestVolumeStateExportName(t *testing.T) {
	tests := []struct {
		name  string
		state VolumeState
		want  string
	}{
		{"three-level name", VolumeState{CatalogName: "main", SchemaName: "sales", Name: "raw"}, "main.sales.raw"},
		{"volume without parents", VolumeState{Name: "raw"}, "raw"},
		{"empty state", VolumeState{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestVolumeDeleteWhatIfRequiresIdentity(t *testing.T) {
	tests := []struct {
		name  string
		state VolumeState
	}{
		{"nothing given", VolumeState{}},
		{"catalog missing", VolumeState{SchemaName: "sales", Name: "raw"}},
		{"schema missing", VolumeState{CatalogName: "main", Name: "raw"}},
		{"name missing", VolumeState{CatalogName: "main", SchemaName: "sales"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&VolumeHandler{}).DeleteWhatIf(t.Context(), tt.state)
			assertUCInvalidInput(t, err)
			if messages != nil {
				t.Errorf("messages = %v, want none on invalid input", messages)
			}
		})
	}
}
