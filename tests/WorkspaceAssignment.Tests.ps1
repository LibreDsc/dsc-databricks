[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName

    # The live contexts need the account console (host and account ID) and the
    # numeric ID of a workspace in that account to assign principals to.
    $script:assignmentAvailable = $script:databricksAvailable -and
        $env:DATABRICKS_ACCOUNT_ID -and
        $env:DATABRICKS_ACCOUNT_HOST -and
        $env:DATABRICKS_WORKSPACE_ID
}

Describe 'Databricks WorkspaceAssignment Resource' -Tag 'Databricks', 'WorkspaceAssignment' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        # Fixtures: two throwaway account groups created through the raw
        # account SCIM API, never through a resource under test. The first is
        # assigned and updated by the suite, the second stays unassigned for
        # the not-found, what-if and idempotency contexts.
        $script:workspaceId = $null
        $script:testGroupName = $null
        $script:testGroupId = $null
        $script:spareGroupName = $null
        $script:spareGroupId = $null

        if ($env:DATABRICKS_ACCOUNT_ID -and $env:DATABRICKS_ACCOUNT_HOST -and $env:DATABRICKS_WORKSPACE_ID)
        {
            try
            {
                $script:workspaceId = [System.Int64]$env:DATABRICKS_WORKSPACE_ID

                $script:testGroupName = New-TestAccountGroupName
                $group = Invoke-DatabricksAccountApi -Method POST -Path '/scim/v2/Groups' -Body @{
                    schemas     = @('urn:ietf:params:scim:schemas:core:2.0:Group')
                    displayName = $script:testGroupName
                }
                $script:testGroupId = [System.Int64]$group.id

                $script:spareGroupName = New-TestAccountGroupName
                $spare = Invoke-DatabricksAccountApi -Method POST -Path '/scim/v2/Groups' -Body @{
                    schemas     = @('urn:ietf:params:scim:schemas:core:2.0:Group')
                    displayName = $script:spareGroupName
                }
                $script:spareGroupId = [System.Int64]$spare.id
            }
            catch
            {
                Write-Warning "Could not create the account group fixtures: $_"
            }
        }
    }

    AfterAll {
        # Remove the assignments first, then the groups. Every step is
        # independent so one failure never hides the rest.
        foreach ($groupId in @($script:testGroupId, $script:spareGroupId))
        {
            if (-not $groupId) { continue }
            try
            {
                Invoke-DatabricksAccountApi -Method DELETE -Path "/workspaces/$($script:workspaceId)/permissionassignments/principals/$groupId" | Out-Null
            }
            catch { }
            try
            {
                Invoke-DatabricksAccountApi -Method DELETE -Path "/scim/v2/Groups/$groupId" | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/WorkspaceAssignment'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result.capabilities | Should -Contain 'get'
            $result.capabilities | Should -Contain 'set'
            $result.capabilities | Should -Contain 'test'
            $result.capabilities | Should -Contain 'delete'
            $result.capabilities | Should -Contain 'export'
            $result.capabilities | Should -Contain 'setWhatIf'
            $result.capabilities | Should -Contain 'deleteWhatIf'
        }
    }

    Context 'Schema Validation' -Tag 'Schema' {
        It 'should return valid JSON schema' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.workspace_id | Should -Not -BeNullOrEmpty
            $result.properties.principal_id | Should -Not -BeNullOrEmpty
            $result.properties.user_name | Should -Not -BeNullOrEmpty
            $result.properties.group_name | Should -Not -BeNullOrEmpty
            $result.properties.service_principal_name | Should -Not -BeNullOrEmpty
            $result.properties.permissions | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should require workspace_id only' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result.required | Should -Be @('workspace_id')
        }

        It 'should restrict permissions to USER and ADMIN' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $result.properties.permissions.type | Should -Be 'array'
            $result.properties.permissions.items.enum | Should -Contain 'USER'
            $result.properties.permissions.items.enum | Should -Contain 'ADMIN'
            $result.properties.permissions.items.enum.Count | Should -Be 2
        }
    }

    Context 'Get Operation' -Tag 'Get' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:spareGroupId) { Set-ItResult -Skipped -Because 'the account group fixtures were not created' }
        }

        It 'should return _exist=false for a group that is not assigned to the workspace' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
            $result.actualState.group_name | Should -Be $script:spareGroupName
        }

        It 'should return _exist=false for a principal ID that is not assigned to the workspace' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                principal_id = $script:spareGroupId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should return _exist=false for a group name the account does not have' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = 'dsc-nonexistent-acctgroup-000'
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should reject an instance that names two principals' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
                user_name    = 'dsc-nonexistent-acctuser-000@example.com'
            } | ConvertTo-Json -Compress
            dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Set Operation - Create' -Tag 'Set', 'Create' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:testGroupId) { Set-ItResult -Skipped -Because 'the account group fixtures were not created' }
        }

        It 'should assign the group to the workspace as USER' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
                permissions  = @('USER')
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.workspace_id | Should -Be $script:workspaceId
            $result.afterState.group_name | Should -Be $script:testGroupName
            $result.afterState.principal_id | Should -Be $script:testGroupId
            $result.afterState.permissions | Should -Contain 'USER'
            $result.changedProperties | Should -Contain 'permissions'
            $script:assignmentCreated = $true
        }

        It 'should verify the assignment via get by group name' {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.principal_id | Should -Be $script:testGroupId
            $result.actualState.permissions | Should -Contain 'USER'
        }

        It 'should verify the assignment via get by principal ID' {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
            $inputJson = @{
                workspace_id = $script:workspaceId
                principal_id = $script:testGroupId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.principal_id | Should -Be $script:testGroupId
            $result.actualState.permissions | Should -Contain 'USER'
        }

        It 'should reject a set without permissions' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should reject a set for a group name the account does not have' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = 'dsc-nonexistent-acctgroup-000'
                permissions  = @('USER')
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Set Operation - Update' -Tag 'Set', 'Update' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
        }

        It 'should change the permission of the group to ADMIN' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
                permissions  = @('ADMIN')
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.permissions | Should -Contain 'ADMIN'
            $result.changedProperties | Should -Contain 'permissions'
        }

        It 'should verify the update via get' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.permissions | Should -Contain 'ADMIN'
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
        }

        It 'should report inDesiredState=true when the permissions match' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
                permissions  = @('ADMIN')
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }

        It 'should report inDesiredState=false when the permissions differ' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
                permissions  = @('USER')
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'permissions'
        }

        It 'should report inDesiredState=false for a group that is not assigned' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
                permissions  = @('USER')
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.actualState._exist | Should -Be $false
        }

        It 'should report inDesiredState=true for an assignment that is absent and declared with _exist=false' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
                _exist       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
        }

        It 'should predict a new assignment without creating it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/WorkspaceAssignment' -Properties @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
                permissions  = @('USER')
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.group_name | Should -Be $script:spareGroupName
            $result.results[0].result.afterState.principal_id | Should -Be $script:spareGroupId
            $result.results[0].result.afterState.permissions | Should -Contain 'USER'
        }

        It 'should not have created the assignment' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a permission change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/WorkspaceAssignment' -Properties @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
                permissions  = @('USER')
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.permissions | Should -Contain 'USER'
            $result.results[0].result.afterState.permissions | Should -Not -Contain 'ADMIN'
        }

        It 'should not have changed the permission' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
            $get.actualState.permissions | Should -Contain 'ADMIN'
        }

        It 'should predict the delete of the assignment without deleting it' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            [string]$result._metadata.whatIf | Should -Match ([regex]::Escape($script:testGroupName))

            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
        }

        It 'should export the assignments of the workspace named in the filter' {
            $filterJson = @{ workspace_id = $script:workspaceId } | ConvertTo-Json -Compress
            $result = dsc resource export -r LibreDsc.Databricks/WorkspaceAssignment --input $filterJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $found = $result.resources | Where-Object { $_.properties.principal_id -eq $script:testGroupId }
            $found | Should -Not -BeNullOrEmpty
            $found.properties._exist | Should -Be $true
            $found.properties.workspace_id | Should -Be $script:workspaceId
            $found.properties.group_name | Should -Be $script:testGroupName
            $found.properties.permissions | Should -Contain 'ADMIN'
            $found.name | Should -Be "$($script:workspaceId)/$($script:testGroupName)"
        }

        It 'should narrow the export to the principal named in the filter' {
            $filterJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource export -r LibreDsc.Databricks/WorkspaceAssignment --input $filterJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result.resources).Count | Should -Be 1
            $result.resources[0].properties.principal_id | Should -Be $script:testGroupId
        }

        It 'should export nothing without a workspace_id filter' {
            $result = dsc resource export -r LibreDsc.Databricks/WorkspaceAssignment | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.resources | Should -BeNullOrEmpty
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:assignmentAvailable) {
        BeforeEach {
            if (-not $script:assignmentCreated) { Set-ItResult -Skipped -Because 'the assignment was not created' }
        }

        It 'should remove the assignment' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the assignment is gone via get' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the assignment is already gone' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:testGroupName
            } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should succeed for a group name the account does not have' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = 'dsc-nonexistent-acctgroup-000'
            } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:assignmentAvailable) {
        BeforeAll {
            # The spare group is still unassigned here: the what-if context
            # only predicted its assignment.
            if ($script:spareGroupId)
            {
                $inputJson = @{
                    workspace_id = $script:workspaceId
                    group_name   = $script:spareGroupName
                    permissions  = @('USER')
                } | ConvertTo-Json -Compress
                dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | Out-Null
            }
        }

        AfterAll {
            if ($script:spareGroupId)
            {
                try
                {
                    $inputJson = @{
                        workspace_id = $script:workspaceId
                        group_name   = $script:spareGroupName
                    } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        BeforeEach {
            if (-not $script:spareGroupId) { Set-ItResult -Skipped -Because 'the account group fixtures were not created' }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                workspace_id = $script:workspaceId
                group_name   = $script:spareGroupName
                permissions  = @('USER')
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceAssignment --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.group_name | Should -Be $script:spareGroupName
            $result.afterState.permissions | Should -Contain 'USER'
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
