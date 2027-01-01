package resources

import "testing"

func TestVersionOrDev(t *testing.T) {
	tests := []struct{ stamped, want string }{
		{"0.9.0", "0.9.0"},
		{"1.2.3-rc.1", "1.2.3-rc.1"},
		{"dev", devVersion},
		{"", devVersion},
		{"v0.9.0", devVersion},
	}
	for _, tt := range tests {
		if got := versionOrDev(tt.stamped); got != tt.want {
			t.Errorf("versionOrDev(%q) = %q, want %q", tt.stamped, got, tt.want)
		}
	}
}
