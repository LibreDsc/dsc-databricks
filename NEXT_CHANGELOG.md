# NEXT CHANGELOG

## Release v0.10.1

### Notable Changes

### Bug Fixes

- `NotificationDestination` waits after a create or a rename until the destination can be found by its `display_name`. The listing of the API can lag behind for a moment, and a `get` or `test` that followed immediately reported the destination as missing, while a second `set` could create a duplicate.

### Dependency Updates
