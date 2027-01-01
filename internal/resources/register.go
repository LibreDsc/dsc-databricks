package resources

import (
	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// RegisterAll registers every Databricks resource with the manager.
// Adding a new resource requires exactly one MustRegister line here.
func RegisterAll(m *dsc.Manager) {
	dsc.MustRegister(m, dsc.MustResource[UserState](&UserHandler{}, userConfig()))
	dsc.MustRegister(m, dsc.MustResource[AccountUserState](&AccountUserHandler{}, accountUserConfig()))
	dsc.MustRegister(m, dsc.MustResource[GroupState](&GroupHandler{}, groupConfig()))
	dsc.MustRegister(m, dsc.MustResource[AccountGroupState](&AccountGroupHandler{}, accountGroupConfig()))
	dsc.MustRegister(m, dsc.MustResource[ServicePrincipalState](&ServicePrincipalHandler{}, servicePrincipalConfig()))
	dsc.MustRegister(m, dsc.MustResource[CatalogState](&CatalogHandler{}, catalogConfig()))
	dsc.MustRegister(m, dsc.MustResource[SchemaState](&SchemaHandler{}, schemaConfig()))
	dsc.MustRegister(m, dsc.MustResource[VolumeState](&VolumeHandler{}, volumeConfig()))
	dsc.MustRegister(m, dsc.MustResource[StorageCredentialState](&StorageCredentialHandler{}, storageCredentialConfig()))
	dsc.MustRegister(m, dsc.MustResource[ServiceCredentialState](&ServiceCredentialHandler{}, serviceCredentialConfig()))
	dsc.MustRegister(m, dsc.MustResource[ExternalLocationState](&ExternalLocationHandler{}, externalLocationConfig()))
	dsc.MustRegister(m, dsc.MustResource[ConnectionState](&ConnectionHandler{}, connectionConfig()))
	dsc.MustRegister(m, dsc.MustResource[GrantState](&GrantHandler{}, grantConfig()))
	dsc.MustRegister(m, dsc.MustResource[ClusterState](&ClusterHandler{}, clusterConfig()))
	dsc.MustRegister(m, dsc.MustResource[ClusterPolicyState](&ClusterPolicyHandler{}, clusterPolicyConfig()))
	dsc.MustRegister(m, dsc.MustResource[ClusterPolicyPermissionState](&ClusterPolicyPermissionHandler{}, clusterPolicyPermissionConfig()))
	dsc.MustRegister(m, dsc.MustResource[RepoState](&RepoHandler{}, repoConfig()))
	dsc.MustRegister(m, dsc.MustResource[SecretState](&SecretHandler{}, secretConfig()))
	dsc.MustRegister(m, dsc.MustResource[SecretScopeState](&SecretScopeHandler{}, secretScopeConfig()))
	dsc.MustRegister(m, dsc.MustResource[SecretAclState](&SecretAclHandler{}, secretAclConfig()))
	dsc.MustRegister(m, dsc.MustResource[SqlWarehouseState](&SqlWarehouseHandler{}, sqlWarehouseConfig()))
	dsc.MustRegister(m, dsc.MustResource[SqlWarehousePermissionState](&SqlWarehousePermissionHandler{}, sqlWarehousePermissionConfig()))
	dsc.MustRegister(m, dsc.MustResource[WorkspaceConfState](&WorkspaceConfHandler{}, workspaceConfConfig()))
	dsc.MustRegister(m, dsc.MustResource[WorkspaceSettingState](&WorkspaceSettingHandler{}, workspaceSettingConfig()))
	dsc.MustRegister(m, dsc.MustResource[AccountSettingState](&AccountSettingHandler{}, accountSettingConfig()))
	dsc.MustRegister(m, dsc.MustResource[WorkspaceAssignmentState](&WorkspaceAssignmentHandler{}, workspaceAssignmentConfig()))
	dsc.MustRegister(m, dsc.MustResource[InstancePoolState](&InstancePoolHandler{}, instancePoolConfig()))
	dsc.MustRegister(m, dsc.MustResource[GlobalInitScriptState](&GlobalInitScriptHandler{}, globalInitScriptConfig()))
	dsc.MustRegister(m, dsc.MustResource[AccountServicePrincipalState](&AccountServicePrincipalHandler{}, accountServicePrincipalConfig()))
	dsc.MustRegister(m, dsc.MustResource[GitCredentialState](&GitCredentialHandler{}, gitCredentialConfig()))
	dsc.MustRegister(m, dsc.MustResource[WorkspaceBindingState](&WorkspaceBindingHandler{}, workspaceBindingConfig()))
	dsc.MustRegister(m, dsc.MustResource[NotificationDestinationState](&NotificationDestinationHandler{}, notificationDestinationConfig()))
	dsc.MustRegister(m, dsc.MustResource[IpAccessListState](&IpAccessListHandler{}, ipAccessListConfig()))
	dsc.MustRegister(m, dsc.MustResource[PermissionState](&PermissionHandler{}, permissionConfig()))
}
