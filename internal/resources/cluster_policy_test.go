package resources

import (
	"errors"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// Both the state and a pointer to it name exported instances.
var (
	_ dsc.ExportNamer = ClusterPolicyState{}
	_ dsc.ExportNamer = &ClusterPolicyState{}
)

func TestClusterPolicyExportName(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state ClusterPolicyState
	}{
		{name: "name wins over id", state: ClusterPolicyState{PolicyID: "ABC123", Name: "team-policy"}, want: "team-policy"},
		{name: "id when the policy has no name", state: ClusterPolicyState{PolicyID: "ABC123"}, want: "ABC123"},
		{name: "empty state", state: ClusterPolicyState{}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.state.ExportName(); got != tt.want {
				t.Errorf("ExportName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestClusterPolicyInputKey(t *testing.T) {
	tests := []struct {
		name  string
		want  string
		state ClusterPolicyState
	}{
		{name: "id wins over name", state: ClusterPolicyState{PolicyID: "ABC123", Name: "team-policy"}, want: "policy_id=ABC123"},
		{name: "name when there is no id", state: ClusterPolicyState{Name: "team-policy"}, want: "name=team-policy"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := clusterPolicyInputKey(&tt.state); got != tt.want {
				t.Errorf("clusterPolicyInputKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

// The validation runs before any client is created, so these cases never
// reach a workspace.
func TestClusterPolicyDeleteWhatIfValidation(t *testing.T) {
	messages, err := (&ClusterPolicyHandler{}).DeleteWhatIf(t.Context(), ClusterPolicyState{Description: "no identity"})
	if messages != nil {
		t.Errorf("messages = %v, want none for invalid input", messages)
	}
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) || exitErr.Code != dsc.ExitInvalidInput {
		t.Fatalf("error = %v, want invalid-input exit code", err)
	}
	if !strings.Contains(err.Error(), "policy_id or name") {
		t.Errorf("error = %q, want it to name the identifying properties", err)
	}
}
