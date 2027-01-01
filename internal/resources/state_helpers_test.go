package resources

import (
	"slices"
	"testing"
)

func TestExistenceDiff(t *testing.T) {
	tests := []struct {
		name          string
		wantDiff      []string
		desiredExists bool
		actualExists  bool
		wantDecided   bool
	}{
		{"present as desired", nil, true, true, false},
		{"absent as desired", nil, false, false, true},
		{"present but should be absent", []string{"_exist"}, false, true, true},
		{"absent but should be present", []string{"_exist"}, true, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			diff, decided := existenceDiff(tt.desiredExists, tt.actualExists)
			if decided != tt.wantDecided || !slices.Equal(diff, tt.wantDiff) {
				t.Errorf("existenceDiff() = (%v, %v), want (%v, %v)", diff, decided, tt.wantDiff, tt.wantDecided)
			}
		})
	}
}

func TestWhatIfDelete(t *testing.T) {
	if got := whatIfDelete(false, "SecretScope", "scope=demo"); got != nil {
		t.Errorf("absent instance: got %v, want no messages", got)
	}
	got := whatIfDelete(true, "SecretScope", "scope=demo")
	if len(got) != 1 || got[0] != "SecretScope: would delete scope=demo" {
		t.Errorf("existing instance: got %v", got)
	}
}

func TestJoinNonEmpty(t *testing.T) {
	if got := joinNonEmpty("/", "scope", "", "key"); got != "scope/key" {
		t.Errorf("joinNonEmpty() = %q, want scope/key", got)
	}
	if got := joinNonEmpty("/"); got != "" {
		t.Errorf("joinNonEmpty() with no parts = %q, want empty", got)
	}
}
