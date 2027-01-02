# NEXT CHANGELOG

## Release v0.11.0

### Notable Changes

- `LibreDsc.Databricks/Permission` finds a cluster policy or a SQL warehouse by name. To do this, use `object_name` instead of `object_id` for these types of objects. During a what-if run, the object does not have to exist in order to determine the permission assigned to it. Therefore, you can preview the creation of a policy or warehouse as well as assigning permission to that policy/warehouse in a single run. The `object_id` is now optional.
- `LibreDsc.Databricks/ClusterPolicyPermission` and `LibreDsc.Databricks/SqlWarehousePermission` have been deprecated. Use `LibreDsc.Databricks/Permission` instead. To use this permission with the old resources, set `object_type` to either `cluster-policies` or `warehouses` and use either `object_id` or `object_name`. The deprecated resources can still be used, however DSC will display a warning each time they are used. `Permission` resource can only be exported one object at a time, unlike the deprecated resources that allow you to export multiple policies or warehouses.

### Bug Fixes

### Dependency Updates
