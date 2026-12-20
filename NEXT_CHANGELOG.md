# NEXT CHANGELOG

## Release v0.8.0

### Notable Changes

- New resource `LibreDsc.Databricks/AccountGroup` manages account-level
  groups through the account SCIM API: `display_name`, `external_id`,
  `members`, and `roles`. Unity Catalog grants and workspace assignment
  need account-level groups, which the workspace-scoped
  `LibreDsc.Databricks/Group` cannot create. Its native `test` compares
  `members` and `roles` on their `value` alone, in any order.
- New resource `LibreDsc.Databricks/AccountSetting` manages account-level
  settings through the Settings v2 API
  (`/api/2.1/accounts/{account_id}/settings/{name}`), the account twin of
  `WorkspaceSetting`. Supported `setting_name` values:
  `disable_legacy_features`, `enforce_ai_gateway_v3_only`,
  `llm_proxy_partner_powered`, `llm_proxy_partner_powered_enforce`,
  `port_fwd_serverless_enabled`, and `restrict_workspace_admins`. It uses
  the account client (`DATABRICKS_ACCOUNT_HOST`, with the account ID from
  `DATABRICKS_ACCOUNT_ID` or the profile).
- New resource `LibreDsc.Databricks/WorkspaceAssignment`, an account-level
  resource
  that assigns an account user, group, or service principal to a workspace
  with the `USER` or `ADMIN` permission level. The principal is identified
  by `principal_id`, `user_name`, `group_name`, or `service_principal_name`
  (application ID). `test` compares `permissions` as a set, and `export`
  lists the assignments of the workspace passed as `workspace_id` in the
  export input. The resource sets the permission level only, not
  entitlements. `set` waits up to 30 seconds for a named principal to show
  up in the account, so a document that creates a group and assigns it in
  the next resource works on its first run.
- New resource `LibreDsc.Databricks/ClusterPolicyPermission` manages one
  principal's permission on one cluster policy. Identify the policy by
  `policy_id` or `policy_name` and the principal by `user_name`,
  `group_name`, or `service_principal_name`; `permission_level` is
  `CAN_USE`, the only level a cluster policy supports. `set` leaves the
  permissions of other principals alone, and inherited permissions (such
  as those of workspace admins) are never reported or exported.
- **A whole document can be previewed before anything exists.**
  `SqlWarehousePermission`, `ClusterPolicyPermission`, and
  `WorkspaceAssignment` predict their result in a what-if run when the
  warehouse, policy, or principal they name is not there yet, with the
  server-assigned ID left empty. A configuration that creates an object and
  grants access to it no longer fails on `dsc config set --what-if`. `set`
  itself still fails when the object does not exist.
- `LibreDsc.Databricks/WorkspaceSetting` exports its settings in
  alphabetical order instead of a random one.

### Bug Fixes

- `LibreDsc.Databricks/SqlWarehousePermission`: `set` for a warehouse name
  that does not exist reported `SQL warehouse not found by name=...:
  %!w(<nil>)`. A missing warehouse and a failed lookup are now two separate
  messages.

- `WorkspaceConf`, `WorkspaceSetting`, and `AccountSetting`: `set` could
  report the previous value as its after-state, with an empty or wrong
  `changedProperties`, because Databricks can answer a read with the old
  value for a while after a write. `set` now reads back until the value it
  wrote is visible, for up to 15 seconds. `WorkspaceConf` reports the value
  that was written when the read still lags after that, which it does for
  up to a minute.
- The secrets tutorial declared its parameter as `securestring` and passed
  it to the resource as is. The engine wants `secureString`, unwrapped with
  `.secureString` in the expression.

### Dependency Updates
