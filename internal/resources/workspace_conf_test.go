package resources

import (
	"context"
	"testing"
)

func TestWorkspaceConfExportName(t *testing.T) {
	if got := (WorkspaceConfState{Key: "enableWebTerminal", Value: "true"}).ExportName(); got != "enableWebTerminal" {
		t.Errorf("ExportName() = %q, want the key", got)
	}
	if got := (WorkspaceConfState{}).ExportName(); got != "" {
		t.Errorf("ExportName() = %q, want empty for a state without a key", got)
	}
}

// TestWorkspaceConfDeleteIsNoOp: a configuration key cannot be removed, so
// Delete and its what-if succeed without creating a client, and the what-if
// predicts no change.
func TestWorkspaceConfDeleteIsNoOp(t *testing.T) {
	h := &WorkspaceConfHandler{}
	ctx := context.Background()

	for _, key := range append([]string{""}, knownKeys...) {
		state := WorkspaceConfState{Key: key}
		state.SetExist(false)
		if err := h.Delete(ctx, state); err != nil {
			t.Errorf("Delete(%q) = %v, want nil", key, err)
		}
		messages, err := h.DeleteWhatIf(ctx, state)
		if err != nil {
			t.Errorf("DeleteWhatIf(%q) error = %v, want nil", key, err)
		}
		if len(messages) != 0 {
			t.Errorf("DeleteWhatIf(%q) = %v, want no messages for a no-op", key, messages)
		}
	}
}

// TestWorkspaceConfInputValidation covers the paths that reject input before
// any client is created.
func TestWorkspaceConfInputValidation(t *testing.T) {
	h := &WorkspaceConfHandler{}
	ctx := context.Background()

	_, err := h.Get(ctx, WorkspaceConfState{Value: "true"})
	assertInvalidInputContains(t, err, "key")

	for name, state := range map[string]WorkspaceConfState{
		"key":   {Value: "true"},
		"value": {Key: "enableWebTerminal"},
	} {
		_, err := h.Set(ctx, state)
		assertInvalidInputContains(t, err, name)
		_, err = h.SetWhatIf(ctx, state)
		assertInvalidInputContains(t, err, name)
	}

	projected, err := h.SetWhatIf(ctx, WorkspaceConfState{Key: "enableWebTerminal", Value: "true"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if projected.Key != "enableWebTerminal" || projected.Value != "true" {
		t.Errorf("projected = %+v", projected)
	}
	assertExistTrue(t, projected.Exist)
}
