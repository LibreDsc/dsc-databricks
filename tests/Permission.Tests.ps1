[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
}

Describe 'Databricks Permission Resource' -Tag 'Databricks', 'Permission' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        # The object the permissions sit on is a cluster policy created through
        # the raw REST API, never through the resources under test.
        $script:objectType = 'cluster-policies'
        $script:testPolicyName = New-TestClusterPolicyName
        $script:testPolicyId = $null
        try
        {
            $created = Invoke-DatabricksApi -Method POST -Path '/api/2.0/policies/clusters/create' -Body @{
                name       = $script:testPolicyName
                definition = '{"autotermination_minutes":{"type":"fixed","value":30}}'
            }
            $script:testPolicyId = $created.policy_id
        }
        catch
        {
            Write-Warning "Failed to create the cluster policy fixture: $($_.Exception.Message)"
        }
    }

    AfterAll {
        if ($script:databricksAvailable -and $script:testPolicyId)
        {
            try
            {
                # Deleting the policy removes its permissions with it.
                Invoke-DatabricksApi -Method POST -Path '/api/2.0/policies/clusters/delete' -Body @{
                    policy_id = $script:testPolicyId
                } | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/Permission'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result.capabilities | Should -Contain 'get'
            $result.capabilities | Should -Contain 'set'
            $result.capabilities | Should -Contain 'delete'
            $result.capabilities | Should -Contain 'export'
            $result.capabilities | Should -Contain 'setWhatIf'
            $result.capabilities | Should -Contain 'deleteWhatIf'
        }
    }

    Context 'Schema Validation' -Tag 'Schema' {
        It 'should return valid JSON schema' {
            $result = dsc resource schema -r LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.object_type | Should -Not -BeNullOrEmpty
            $result.properties.object_id | Should -Not -BeNullOrEmpty
            $result.properties.object_name | Should -Not -BeNullOrEmpty
            $result.properties.permission_level | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should include principal properties' {
            $result = dsc resource schema -r LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result.properties.user_name | Should -Not -BeNullOrEmpty
            $result.properties.group_name | Should -Not -BeNullOrEmpty
            $result.properties.service_principal_name | Should -Not -BeNullOrEmpty
        }

        It 'should require the object type only, because object_id or object_name identifies the object' {
            $result = dsc resource schema -r LibreDsc.Databricks/Permission | ConvertFrom-Json
            $result.required | Should -Contain 'object_type'
            $result.required | Should -Not -Contain 'object_id'
            $result.required | Should -Not -Contain 'object_name'
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should return _exist=false for a principal without a permission' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'nonexistent-group-dsc-test-000'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should return _exist=false for an object that does not exist' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = 'DSC0NONEXISTENT000'
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should not report the inherited permission of the admins group' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'admins'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should grant CAN_USE to the users group' {
            $inputJson = @{
                object_type      = $script:objectType
                object_id        = $script:testPolicyId
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.object_type | Should -Be $script:objectType
            $result.afterState.object_id | Should -Be $script:testPolicyId
            $result.afterState.group_name | Should -Be 'users'
            $result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.changedProperties | Should -Contain 'permission_level'
        }

        It 'should verify the permission via get' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.permission_level | Should -Be 'CAN_USE'
        }

        It 'should fail for an object that does not exist' {
            $inputJson = @{
                object_type      = $script:objectType
                object_id        = 'DSC0NONEXISTENT000'
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should fail without a permission level' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    # The entry granted above, addressed by the name of the policy.

    Context 'Object name lookup' -Tag 'Get', 'ObjectName' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should find the permission by object_name and return the object_id' {
            $inputJson = @{
                object_type = $script:objectType
                object_name = $script:testPolicyName
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $true
            $result.actualState.object_id | Should -Be $script:testPolicyId
            $result.actualState.object_name | Should -Be $script:testPolicyName
            $result.actualState.permission_level | Should -Be 'CAN_USE'
        }

        It 'should report no change when set by object_name again' {
            $inputJson = @{
                object_type      = $script:objectType
                object_name      = $script:testPolicyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.object_id | Should -Be $script:testPolicyId
            $result.changedProperties | Should -BeNullOrEmpty
        }

        It 'should return _exist=false for an object_name that does not exist' {
            $inputJson = @{
                object_type = $script:objectType
                object_name = New-TestClusterPolicyName
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should fail to set a permission on an object_name that does not exist' {
            $inputJson = @{
                object_type      = $script:objectType
                object_name      = New-TestClusterPolicyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should reject object_name for an object type without name lookup' {
            $inputJson = @{
                object_type = 'jobs'
                object_name = 'nightly'
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    # A cluster policy supports CAN_USE only, so there is no second level to
    # move the entry to. The update path is the same PATCH as the create path:
    # setting the existing entry again must succeed and report no change (see
    # the Idempotency context).

    Context 'Test Operation' -Tag 'Test' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should report an absent permission declared with _exist=false as in the desired state' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'nonexistent-group-dsc-test-000'
                _exist      = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should predict a permission grant without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/Permission' -Properties @{
                object_type      = $script:objectType
                object_id        = $script:testPolicyId
                group_name       = 'admins'
                permission_level = 'CAN_USE'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.group_name | Should -Be 'admins'
            $result.results[0].result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.results[0].result.afterState.object_id | Should -Be $script:testPolicyId
        }

        It 'should predict a grant on a named object that does not exist yet' {
            $policyName = New-TestClusterPolicyName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/Permission' -Properties @{
                object_type      = $script:objectType
                object_name      = $policyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            }
            $LASTEXITCODE | Should -Be 0
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.object_name | Should -Be $policyName
            $result.results[0].result.afterState.object_id | Should -BeNullOrEmpty
        }

        It 'should not have granted the permission' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'admins'
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a delete without removing the permission' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/Permission --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testPolicyId))
        }

        It 'should still find the permission after the delete what-if' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
            $get.actualState.permission_level | Should -Be 'CAN_USE'
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should export the permissions of the object named by the input' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
            } | ConvertTo-Json -Compress

            $result = dsc resource export -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $found = $result.resources | Where-Object {
                $_.properties.object_id -eq $script:testPolicyId -and $_.properties.group_name -eq 'users'
            }
            $found | Should -Not -BeNullOrEmpty
            $found.properties._exist | Should -Be $true
            $found.properties.object_type | Should -Be $script:objectType
            $found.properties.permission_level | Should -Be 'CAN_USE'
        }

        It 'should not export inherited permissions' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
            } | ConvertTo-Json -Compress

            $result = dsc resource export -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json

            # Workspace admins inherit their permission on every policy; only
            # the permission granted directly on the policy is an instance.
            $admins = $result.resources | Where-Object { $_.properties.group_name -eq 'admins' }
            $admins | Should -BeNullOrEmpty

            $withoutLevel = $result.resources | Where-Object { -not $_.properties.permission_level }
            $withoutLevel | Should -BeNullOrEmpty
        }

        It 'should export nothing when no object is named' {
            # The permissions API cannot enumerate every object of every type.
            $result = dsc resource export -r LibreDsc.Databricks/Permission | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.resources | Should -BeNullOrEmpty
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                object_type      = $script:objectType
                object_id        = $script:testPolicyId
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }

    # Delete runs last: the Idempotency context above needs the entry that the
    # 'Set Operation - Create' context granted.

    Context 'Delete Operation' -Tag 'Delete' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should delete the permission' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/Permission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the permission is gone via get' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/Permission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when deleting a permission that is already gone' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = $script:testPolicyId
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/Permission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should succeed when the object does not exist' {
            $inputJson = @{
                object_type = $script:objectType
                object_id   = 'DSC0NONEXISTENT000'
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/Permission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }
}
