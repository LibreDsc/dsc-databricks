package resources

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestComputeGrantChanges(t *testing.T) {
	tests := []struct {
		name       string
		desired    []string
		current    []string
		wantAdd    []string
		wantRemove []string
	}{
		{
			name:    "no changes when sets match",
			desired: []string{"SELECT", "USE_CATALOG"},
			current: []string{"SELECT", "USE_CATALOG"},
		},
		{
			name:    "all added for new principal",
			desired: []string{"USE_CATALOG"},
			wantAdd: []string{"USE_CATALOG"},
		},
		{
			name:       "adds and removes computed as set difference",
			desired:    []string{"USE_CATALOG", "CREATE_SCHEMA"},
			current:    []string{"USE_CATALOG", "SELECT"},
			wantAdd:    []string{"CREATE_SCHEMA"},
			wantRemove: []string{"SELECT"},
		},
		{
			name:       "all removed when desired empty",
			current:    []string{"SELECT", "MODIFY"},
			wantRemove: []string{"SELECT", "MODIFY"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			add, remove := computeGrantChanges(tt.desired, tt.current)
			if !slices.Equal(add, tt.wantAdd) {
				t.Errorf("add = %v, want %v", add, tt.wantAdd)
			}
			if !slices.Equal(remove, tt.wantRemove) {
				t.Errorf("remove = %v, want %v", remove, tt.wantRemove)
			}
		})
	}
}

func TestSortedPrivileges(t *testing.T) {
	in := []string{"USE_CATALOG", "CREATE_SCHEMA", "BROWSE"}

	out := sortedPrivileges(in)

	if !slices.Equal(out, []string{"BROWSE", "CREATE_SCHEMA", "USE_CATALOG"}) {
		t.Errorf("sortedPrivileges = %v, want sorted copy", out)
	}
	if !slices.Equal(in, []string{"USE_CATALOG", "CREATE_SCHEMA", "BROWSE"}) {
		t.Errorf("input mutated: %v", in)
	}
	if sortedPrivileges(nil) != nil {
		t.Error("empty input must map to nil")
	}
}

func TestSortedGrantState(t *testing.T) {
	in := GrantState{
		SecurableType: "CATALOG",
		FullName:      "main",
		Principal:     "user@example.com",
		Privileges:    []string{"USE_CATALOG", "CREATE_SCHEMA", "BROWSE"},
	}

	out := sortedGrantState(&in)

	if out.SecurableType != "catalog" {
		t.Errorf("SecurableType = %q, want lowercase normalization", out.SecurableType)
	}
	if !slices.Equal(out.Privileges, []string{"BROWSE", "CREATE_SCHEMA", "USE_CATALOG"}) {
		t.Errorf("Privileges = %v, want sorted", out.Privileges)
	}
	if !slices.Equal(in.Privileges, []string{"USE_CATALOG", "CREATE_SCHEMA", "BROWSE"}) {
		t.Errorf("input privileges mutated: %v", in.Privileges)
	}
}

func TestProjectGrantSet(t *testing.T) {
	desired := GrantState{
		SecurableType: "Catalog",
		FullName:      "main",
		Principal:     "user@example.com",
		Privileges:    []string{"USE_CATALOG", "BROWSE"},
	}

	projected := projectGrantSet(&desired)

	if projected.SecurableType != "catalog" {
		t.Errorf("SecurableType = %q, want catalog", projected.SecurableType)
	}
	if !slices.Equal(projected.Privileges, []string{"BROWSE", "USE_CATALOG"}) {
		t.Errorf("Privileges = %v, want sorted desired set", projected.Privileges)
	}
	assertExistTrue(t, projected.Exist)
}

func TestGrantStateExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state GrantState
	}{
		{
			name:  "identifying triple",
			state: GrantState{SecurableType: "catalog", FullName: "main", Principal: "data-engineers"},
			want:  "catalog main data-engineers",
		},
		{
			name:  "privileges are not part of the name",
			state: GrantState{SecurableType: "schema", FullName: "main.sales", Principal: "user@example.com", Privileges: []string{"SELECT"}},
			want:  "schema main.sales user@example.com",
		},
		{name: "empty state", state: GrantState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGrantDeleteWhatIfRequiresIdentity(t *testing.T) {
	tests := []struct {
		name  string
		state GrantState
	}{
		{"nothing given", GrantState{}},
		{"securable type missing", GrantState{FullName: "main", Principal: "p"}},
		{"full name missing", GrantState{SecurableType: "catalog", Principal: "p"}},
		{"principal missing", GrantState{SecurableType: "catalog", FullName: "main"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			messages, err := (&GrantHandler{}).DeleteWhatIf(t.Context(), tt.state)
			assertUCInvalidInput(t, err)
			if messages != nil {
				t.Errorf("messages = %v, want none on invalid input", messages)
			}
		})
	}
}

// ucNames and ucListFailure are name sources for the export lister tests.
func ucNames(names ...string) func() ([]string, error) {
	return func() ([]string, error) { return names, nil }
}

func ucListFailure(err error) func() ([]string, error) {
	return func() ([]string, error) { return nil, err }
}

// TestCollectUCSecurables covers the export policy shared by Grant and
// WorkspaceBinding: a kind that cannot be listed is left out with a warning,
// and only a total failure is an error.
func TestCollectUCSecurables(t *testing.T) {
	errCatalogs := errors.New("catalogs unavailable")
	errLocations := errors.New("locations unavailable")

	t.Run("every kind listed", func(t *testing.T) {
		log := captureUCLog(t)
		got, err := collectUCSecurables("Grant", []ucSecurableLister{
			{secType: "catalog", list: ucNames("main", "dev")},
			{secType: "connection", list: ucNames("warehouse")},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []ucSecurable{{"catalog", "main"}, {"catalog", "dev"}, {"connection", "warehouse"}}
		if !slices.Equal(got, want) {
			t.Errorf("securables = %v, want %v", got, want)
		}
		if log.Len() != 0 {
			t.Errorf("nothing failed, so nothing must be logged: %s", log)
		}
	})

	t.Run("a failed kind is left out with a warning", func(t *testing.T) {
		log := captureUCLog(t)
		got, err := collectUCSecurables("Grant", []ucSecurableLister{
			{secType: "catalog", list: ucNames("main")},
			{secType: "external_location", list: ucListFailure(errLocations)},
			{secType: "connection", list: ucNames("warehouse")},
		})
		if err != nil {
			t.Fatalf("a partial failure must not fail the export: %v", err)
		}
		want := []ucSecurable{{"catalog", "main"}, {"connection", "warehouse"}}
		if !slices.Equal(got, want) {
			t.Errorf("securables = %v, want %v", got, want)
		}
		logged := log.String()
		if !strings.Contains(logged, `"warn"`) || !strings.Contains(logged, "securable_type=external_location") ||
			!strings.Contains(logged, errLocations.Error()) {
			t.Errorf("the skipped kind and its error must be reported as a warning, got: %s", logged)
		}
	})

	t.Run("every kind failing is an error", func(t *testing.T) {
		log := captureUCLog(t)
		got, err := collectUCSecurables("Grant", []ucSecurableLister{
			{secType: "catalog", list: ucListFailure(errCatalogs)},
			{secType: "external_location", list: ucListFailure(errLocations)},
		})
		if !errors.Is(err, errCatalogs) {
			t.Fatalf("err = %v, want the first listing error", err)
		}
		if !strings.Contains(err.Error(), "catalog") {
			t.Errorf("err = %v, want it to name the kind that failed", err)
		}
		if got != nil {
			t.Errorf("securables = %v, want none", got)
		}
		if log.Len() != 0 {
			t.Errorf("a total failure is returned as an error, not logged as skips: %s", log)
		}
	})

	t.Run("a single lister failing is an error", func(t *testing.T) {
		_, err := collectUCSecurables("Grant", []ucSecurableLister{{secType: "catalog", list: ucListFailure(errCatalogs)}})
		if !errors.Is(err, errCatalogs) {
			t.Errorf("err = %v, want the listing error", err)
		}
	})

	t.Run("empty names are dropped", func(t *testing.T) {
		got, err := collectUCSecurables("Grant", []ucSecurableLister{{secType: "catalog", list: ucNames("", "main", "")}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !slices.Equal(got, []ucSecurable{{"catalog", "main"}}) {
			t.Errorf("securables = %v, want only the named catalog", got)
		}
	})

	t.Run("no listers", func(t *testing.T) {
		got, err := collectUCSecurables("Grant", nil)
		if err != nil || got != nil {
			t.Errorf("collectUCSecurables(nil) = (%v, %v), want (nil, nil)", got, err)
		}
	})
}

func TestGrantSecurableListersCoverExportedKinds(t *testing.T) {
	var kinds []string
	for _, lister := range grantSecurableListers(t.Context()) {
		if lister.list == nil {
			t.Errorf("lister for %s has no list function", lister.secType)
		}
		kinds = append(kinds, lister.secType)
	}
	want := []string{"catalog", "external_location", "storage_credential", "credential", "connection"}
	if !slices.Equal(kinds, want) {
		t.Errorf("kinds = %v, want %v", kinds, want)
	}
}
