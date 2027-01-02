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

Describe 'Databricks ClusterPolicy Resource' -Tag 'Databricks', 'ClusterPolicy' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testPolicyName = New-TestClusterPolicyName

        $testdataDir = Join-Path $PSScriptRoot 'testdata'
        $script:definition        = (Get-Content (Join-Path $testdataDir 'cluster-policy-definition.json') -Raw | ConvertFrom-Json | ConvertTo-Json -Compress)
        $script:definitionUpdated = (Get-Content (Join-Path $testdataDir 'cluster-policy-definition-updated.json') -Raw | ConvertFrom-Json | ConvertTo-Json -Compress)
    }

    AfterAll {
        if ($script:databricksAvailable -and $script:testPolicyName)
        {
            try
            {
                $inputJson = @{ name = $script:testPolicyName } | ConvertTo-Json -Compress
                dsc resource delete -r LibreDsc.Databricks/ClusterPolicy --input $inputJson 2>$null | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/ClusterPolicy'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.name | Should -Not -BeNullOrEmpty
            $result.properties.policy_id | Should -Not -BeNullOrEmpty
            $result.properties.definition | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a non-existent policy' {
            $inputJson = @{ name = 'dsc-nonexistent-policy-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' {
        It 'should create a new cluster policy' {
            $inputJson = @{
                name       = $script:testPolicyName
                definition = $script:definition
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.name | Should -Be $script:testPolicyName
            $result.afterState.policy_id | Should -Not -BeNullOrEmpty
            $result.changedProperties | Should -Contain 'policy_id'
            $script:testPolicyId = $result.afterState.policy_id
        }

        It 'should verify the created policy via get' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.name | Should -Be $script:testPolicyName
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' {
        It 'should update the description of the policy' {
            $inputJson = @{
                policy_id   = $script:testPolicyId
                name        = $script:testPolicyName
                definition  = $script:definitionUpdated
                description = 'Updated by DSC test'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.description | Should -Be 'Updated by DSC test'
            $result.changedProperties | Should -Contain 'description'
        }

        It 'should verify the update via get' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $result.actualState.description | Should -Be 'Updated by DSC test'
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        It 'should export cluster policies and include the test policy' {
            $result = dsc resource export -r LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $p = $result.resources | Where-Object { $_.properties.name -eq $script:testPolicyName }
            $p | Should -Not -BeNullOrEmpty
            $p.properties._exist | Should -Be $true
        }

        It 'should not export default built-in policies' {
            $result = dsc resource export -r LibreDsc.Databricks/ClusterPolicy | ConvertFrom-Json
            $defaultPolicies = $result.resources | Where-Object { $_.properties.name -eq 'Personal Compute' -or $_.properties.name -eq 'Shared Compute' }
            $defaultPolicies | Should -BeNullOrEmpty
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        It 'should report an absent policy declared with _exist=false as in the desired state' {
            $inputJson = @{ name = (New-TestClusterPolicyName); _exist = $false } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        It 'should predict a description change without applying it' {
            $current = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input (@{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress) | ConvertFrom-Json
            $script:whatIfCurrentDescription = $current.actualState.description

            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/ClusterPolicy' -Properties @{
                policy_id   = $script:testPolicyId
                description = 'whatif predicted description'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.description | Should -Be 'whatif predicted description'
            $result.results[0].result.afterState.policy_id | Should -Be $script:testPolicyId
        }

        It 'should not have changed the real description' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $get.actualState.description | Should -Be $script:whatIfCurrentDescription
        }

        It 'should predict a delete without deleting the policy' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/ClusterPolicy --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testPolicyId))
        }

        It 'should still find the policy after the delete what-if' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    # These contexts reuse the policy created earlier ($script:testPolicyId):
    # a permission needs a policy to sit on, and the policy is deleted in the
    # 'Delete Operation' context below.

    Context 'ClusterPolicyPermission - Discovery' -Tag 'Discovery', 'ClusterPolicyPermission' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/ClusterPolicyPermission'
        }

        It 'should be deprecated in favor of Permission' {
            $result = dsc resource list LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result.deprecationMessage | Should -Match 'LibreDsc\.Databricks/Permission'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result.capabilities | Should -Contain 'get'
            $result.capabilities | Should -Contain 'set'
            $result.capabilities | Should -Contain 'delete'
            $result.capabilities | Should -Contain 'export'
            $result.capabilities | Should -Contain 'setWhatIf'
            $result.capabilities | Should -Contain 'deleteWhatIf'
        }
    }

    Context 'ClusterPolicyPermission - Schema Validation' -Tag 'Schema', 'ClusterPolicyPermission' {
        It 'should return valid JSON schema' {
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.policy_id | Should -Not -BeNullOrEmpty
            $result.properties.policy_name | Should -Not -BeNullOrEmpty
            $result.properties.permission_level | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should include principal properties' {
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result.properties.user_name | Should -Not -BeNullOrEmpty
            $result.properties.group_name | Should -Not -BeNullOrEmpty
            $result.properties.service_principal_name | Should -Not -BeNullOrEmpty
        }

        It 'should list CAN_USE as the known permission level' {
            $result = dsc resource schema -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            # The enumeration is open: the known levels are listed for tooling,
            # but a level the service adds later still validates. The values
            # sit under anyOf then; a closed enumeration has them directly.
            $level = $result.properties.permission_level
            $known = @($level.enum) + @($level.anyOf.enum) | Where-Object { $_ }
            $known | Should -Be @('CAN_USE')
        }
    }

    Context 'ClusterPolicyPermission - Get Operation' -Tag 'Get', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should return _exist=false for a non-existent permission' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'nonexistent-group-dsc-test-000'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should return _exist=false for a non-existent policy' {
            $inputJson = @{
                policy_name = 'dsc-nonexistent-policy-000'
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should not report the inherited permission of the admins group' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'admins'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'ClusterPolicyPermission - Set Operation' -Tag 'Set', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should grant CAN_USE to the users group' {
            $inputJson = @{
                policy_id        = $script:testPolicyId
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.group_name | Should -Be 'users'
            $result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.afterState.policy_id | Should -Be $script:testPolicyId
            $result.changedProperties | Should -Contain 'permission_level'
        }

        It 'should verify the permission via get' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.permission_level | Should -Be 'CAN_USE'
        }

        It 'should fail for a policy that does not exist' {
            $inputJson = @{
                policy_name      = 'dsc-nonexistent-policy-000'
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            dsc resource set -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'ClusterPolicyPermission - Get by policy name' -Tag 'Get', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should find the permission by policy name' {
            $inputJson = @{
                policy_name = $script:testPolicyName
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.policy_id | Should -Be $script:testPolicyId
            $result.actualState.policy_name | Should -Be $script:testPolicyName
            $result.actualState.permission_level | Should -Be 'CAN_USE'
        }
    }

    Context 'ClusterPolicyPermission - Export Operation' -Tag 'Export', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should export permissions including the test permission' {
            $result = dsc resource export -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $found = $result.resources | Where-Object {
                $_.properties.policy_id -eq $script:testPolicyId -and $_.properties.group_name -eq 'users'
            }
            $found | Should -Not -BeNullOrEmpty
            $found.properties._exist | Should -Be $true
            $found.properties.policy_name | Should -Be $script:testPolicyName
            $found.properties.permission_level | Should -Be 'CAN_USE'
        }

        It 'should not export inherited permissions' {
            $result = dsc resource export -r LibreDsc.Databricks/ClusterPolicyPermission | ConvertFrom-Json

            # Workspace admins inherit their permission on every policy; only
            # the permission granted directly on the policy is an instance.
            $admins = $result.resources | Where-Object {
                $_.properties.policy_id -eq $script:testPolicyId -and $_.properties.group_name -eq 'admins'
            }
            $admins | Should -BeNullOrEmpty

            $withoutLevel = $result.resources | Where-Object { -not $_.properties.permission_level }
            $withoutLevel | Should -BeNullOrEmpty
        }
    }

    Context 'ClusterPolicyPermission - Test Operation' -Tag 'Test', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should report an absent permission declared with _exist=false as in the desired state' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'nonexistent-group-dsc-test-000'
                _exist     = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'ClusterPolicyPermission - WhatIf Operation' -Tag 'WhatIf', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should predict a permission grant without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/ClusterPolicyPermission' -Properties @{
                policy_id        = $script:testPolicyId
                group_name       = 'admins'
                permission_level = 'CAN_USE'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.group_name | Should -Be 'admins'
            $result.results[0].result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.results[0].result.afterState.policy_id | Should -Be $script:testPolicyId
        }

        It 'should not have granted the permission' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'admins'
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a grant on a policy that does not exist yet' {
            # The document that grants the permission usually creates the
            # policy first, and a what-if run of that document creates nothing.
            $script:whatIfPolicyName = New-TestClusterPolicyName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/ClusterPolicyPermission' -Properties @{
                policy_name      = $script:whatIfPolicyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.policy_name | Should -Be $script:whatIfPolicyName
            $result.results[0].result.afterState.policy_id | Should -BeNullOrEmpty
            $result.results[0].result.afterState.permission_level | Should -Be 'CAN_USE'
        }

        It 'should not have created that policy' {
            $inputJson = @{ name = $script:whatIfPolicyName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a delete without removing the permission' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testPolicyId))
        }

        It 'should still find the permission after the delete what-if' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
            $get.actualState.permission_level | Should -Be 'CAN_USE'
        }
    }

    Context 'ClusterPolicyPermission - Delete Operation' -Tag 'Delete', 'ClusterPolicyPermission' {
        BeforeEach {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
        }

        It 'should delete the permission' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the permission is gone via get' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the permission is already gone' {
            $inputJson = @{
                policy_id  = $script:testPolicyId
                group_name = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should succeed when the policy does not exist' {
            $inputJson = @{
                policy_name = 'dsc-nonexistent-policy-000'
                group_name  = 'users'
            } | ConvertTo-Json -Compress

            dsc resource delete -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should have left the policy itself in place' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
        }
    }

    Context 'ClusterPolicyPermission - Idempotency' -Tag 'Idempotency', 'ClusterPolicyPermission' {
        BeforeAll {
            if (-not $script:testPolicyId) { return }

            $inputJson = @{
                policy_name      = $script:testPolicyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | Out-Null
        }

        AfterAll {
            if ($script:testPolicyId)
            {
                try
                {
                    $inputJson = @{
                        policy_id  = $script:testPolicyId
                        group_name = 'users'
                    } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called with the same desired state' {
            if (-not $script:testPolicyId) { Set-ItResult -Skipped -Because 'the policy fixture was not created' }
            $inputJson = @{
                policy_name      = $script:testPolicyName
                group_name       = 'users'
                permission_level = 'CAN_USE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/ClusterPolicyPermission --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.policy_id | Should -Be $script:testPolicyId
            $result.afterState.permission_level | Should -Be 'CAN_USE'
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        It 'should delete the test policy by policy_id' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the policy is gone via get' {
            $inputJson = @{ policy_id = $script:testPolicyId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            $script:idempotentPolicyName = New-TestClusterPolicyName
            $inputJson = @{
                name       = $script:idempotentPolicyName
                definition = $script:definition
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | Out-Null
        }

        AfterAll {
            if ($script:idempotentPolicyName)
            {
                try
                {
                    $inputJson = @{ name = $script:idempotentPolicyName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/ClusterPolicy --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                name       = $script:idempotentPolicyName
                definition = $script:definition
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/ClusterPolicy --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.name | Should -Be $script:idempotentPolicyName
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
