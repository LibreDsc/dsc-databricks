package resources

import (
	"regexp"

	"github.com/LibreDsc/dsc-databricks/internal/build"
)

// devVersion is reported by builds that were not stamped with a release
// version (go build without -ldflags, build.ps1).
const devVersion = "0.0.0-dev"

var semverPattern = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)

// resourceVersion is the version every resource, extension, and action of
// this binary reports in its manifest: the release version stamped into
// build.Version at build time. The engine selects resources by this version
// (requireVersion in a configuration, --required-version on the command
// line), so it follows the release instead of staying fixed.
func resourceVersion() string {
	return versionOrDev(build.Version)
}

func versionOrDev(stamped string) string {
	if semverPattern.MatchString(stamped) {
		return stamped
	}
	return devVersion
}
