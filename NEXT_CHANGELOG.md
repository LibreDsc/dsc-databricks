# NEXT CHANGELOG

## Release v0.11.0

### Notable Changes

### Bug Fixes

- The documentation explains that DSC searches the folders in `DSC_RESOURCE_PATH` in addition to `PATH` from 3.4.0-preview.3 on. Only DSC 3.3 and earlier search them instead of `PATH`.
- The bar at the top of the documentation site shows the latest release again. The site now reads the version from the changelog, and a build that shows another version is not published.
- `NotificationDestination` waits after a create or a rename until the destination can be found by its `display_name`. The listing of the API can lag behind for a moment, and a `get` or `test` that followed immediately reported the destination as missing, while a second `set` could create a duplicate.

### Dependency Updates
