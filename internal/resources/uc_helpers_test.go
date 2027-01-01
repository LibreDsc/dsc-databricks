package resources

import (
	"bytes"
	"errors"
	"os"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// assertUCInvalidInput checks that err maps to the invalid-input exit code,
// which is what a handler returns before it reaches the API.
func assertUCInvalidInput(t *testing.T, err error) {
	t.Helper()
	var exitErr *dsc.ExitCodeError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected *dsc.ExitCodeError, got %T (%v)", err, err)
	}
	if exitErr.Code != dsc.ExitInvalidInput {
		t.Errorf("exit code = %d, want %d", exitErr.Code, dsc.ExitInvalidInput)
	}
}

// captureUCLog redirects the resource trace output into a buffer at warning
// level for the duration of the test.
func captureUCLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	dsc.Logger.SetOutput(&buf)
	dsc.Logger.SetLevel(dsc.TraceWarn)
	t.Cleanup(func() {
		dsc.Logger.SetOutput(os.Stderr)
		dsc.Logger.SetLevel(dsc.ParseTraceLevel(os.Getenv("DSC_TRACE_LEVEL")))
	})
	return &buf
}
