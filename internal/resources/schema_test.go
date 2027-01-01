package resources

import "testing"

func TestSchemaStateExportName(t *testing.T) {
	tests := []struct {
		name  string
		state SchemaState
		want  string
	}{
		{"two-level name", SchemaState{CatalogName: "main", Name: "sales"}, "main.sales"},
		{"schema without catalog", SchemaState{Name: "sales"}, "sales"},
		{"empty state", SchemaState{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSchemaDeleteWhatIfRequiresIdentity(t *testing.T) {
	tests := []struct {
		name  string
		state SchemaState
	}{
		{"nothing given", SchemaState{}},
		{"catalog missing", SchemaState{Name: "sales"}},
		{"name missing", SchemaState{CatalogName: "main"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&SchemaHandler{}).DeleteWhatIf(t.Context(), tt.state)
			assertUCInvalidInput(t, err)
			if messages != nil {
				t.Errorf("messages = %v, want none on invalid input", messages)
			}
		})
	}
}
