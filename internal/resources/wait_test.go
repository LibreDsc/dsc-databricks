package resources

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReadBackUntil(t *testing.T) {
	oldTimeout, oldInterval := settingReadBackTimeout, settingReadBackInterval
	settingReadBackTimeout, settingReadBackInterval = 60*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { settingReadBackTimeout, settingReadBackInterval = oldTimeout, oldInterval })

	failure := errors.New("read failed")
	tests := []struct {
		wantErr   error
		name      string
		want      string
		reads     []string // values returned by successive reads; the last one repeats
		failAt    int      // 1-based read that fails, 0 for none
		wantReads int      // exact number of reads, 0 to skip the check
	}{
		{name: "first read already reflects the write", reads: []string{"60"}, want: "60", wantReads: 1},
		{name: "a stale read is retried", reads: []string{"730", "730", "60"}, want: "60", wantReads: 3},
		{name: "a read that never catches up returns the last state", reads: []string{"730"}, want: "730"},
		{name: "a failing read is returned", reads: []string{"730", "730"}, failAt: 2, want: "", wantErr: failure, wantReads: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reads := 0
			get := func(context.Context) (string, error) {
				reads++
				if tt.failAt == reads {
					return "", failure
				}
				return tt.reads[min(reads, len(tt.reads))-1], nil
			}
			got, err := readBackUntil(t.Context(), get, func(v string) bool { return v == "60" })
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("state = %q, want %q", got, tt.want)
			}
			if tt.wantReads != 0 && reads != tt.wantReads {
				t.Errorf("reads = %d, want %d", reads, tt.wantReads)
			}
		})
	}
}

func TestReadBackUntilStopsWhenContextIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reads := 0
	got, err := readBackUntil(ctx, func(context.Context) (string, error) {
		reads++
		return "730", nil
	}, func(string) bool { return false })
	if err != nil || got != "730" || reads != 1 {
		t.Errorf("got (%q, %v) after %d reads, want (\"730\", nil) after 1", got, err, reads)
	}
}

func TestConfStateAfterWrite(t *testing.T) {
	tests := []struct {
		name    string
		read    string
		written string
		want    string
	}{
		{name: "read reflects the write", read: "60", written: "60", want: "60"},
		{name: "lagging read is replaced by the written value", read: "730", written: "60", want: "60"},
		{name: "server casing is kept", read: "true", written: "TRUE", want: "true"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			read := WorkspaceConfState{Key: "maxTokenLifetimeDays", Value: tt.read}
			read.SetExist(true)
			got := confStateAfterWrite(read, tt.written)
			if got.Value != tt.want {
				t.Errorf("value = %q, want %q", got.Value, tt.want)
			}
			if got.Key != read.Key || !got.ShouldExist() {
				t.Errorf("identity changed: %+v", got)
			}
		})
	}
}
