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

Describe 'Databricks InstancePool Resource' -Tag 'Databricks', 'InstancePool' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testPoolName = New-TestInstancePoolName

        # DATABRICKS_NODE_TYPE_ID – e.g. Standard_D4ds_v5. A pool with
        # min_idle_instances 0 holds no instances, so it costs nothing.
        $script:nodeTypeId = if ($env:DATABRICKS_NODE_TYPE_ID) { $env:DATABRICKS_NODE_TYPE_ID } else { 'Standard_D4ds_v5' }
    }

    AfterAll {
        if ($script:databricksAvailable -and $script:testPoolName)
        {
            try
            {
                $inputJson = @{ instance_pool_name = $script:testPoolName } | ConvertTo-Json -Compress
                dsc resource delete -r LibreDsc.Databricks/InstancePool --input $inputJson 2>$null | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/InstancePool | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/InstancePool'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/InstancePool | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/InstancePool | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.instance_pool_name | Should -Not -BeNullOrEmpty
            $result.properties.instance_pool_id | Should -Not -BeNullOrEmpty
            $result.properties.node_type_id | Should -Not -BeNullOrEmpty
            $result.properties.min_idle_instances | Should -Not -BeNullOrEmpty
            $result.properties.max_capacity | Should -Not -BeNullOrEmpty
            $result.properties.idle_instance_autotermination_minutes | Should -Not -BeNullOrEmpty
            $result.properties.custom_tags | Should -Not -BeNullOrEmpty
            $result.properties.azure_attributes | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/InstancePool | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a non-existent pool' {
            $inputJson = @{ instance_pool_name = 'dsc-nonexistent-pool-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' {
        It 'should fail to create a pool without a node type' {
            $inputJson = @{ instance_pool_name = (New-TestInstancePoolName) } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/InstancePool --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should create a new instance pool' {
            $inputJson = @{
                instance_pool_name                    = $script:testPoolName
                node_type_id                          = $script:nodeTypeId
                min_idle_instances                    = 0
                max_capacity                          = 2
                idle_instance_autotermination_minutes = 10
                custom_tags                           = @{ dsc_test = 'true' }
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.instance_pool_name | Should -Be $script:testPoolName
            $result.afterState.instance_pool_id | Should -Not -BeNullOrEmpty
            $result.afterState.node_type_id | Should -Be $script:nodeTypeId
            $result.afterState.max_capacity | Should -Be 2
            $result.changedProperties | Should -Contain 'instance_pool_id'
            $script:testPoolId = $result.afterState.instance_pool_id
        }

        It 'should verify the created pool via get by id' {
            $inputJson = @{ instance_pool_id = $script:testPoolId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.instance_pool_name | Should -Be $script:testPoolName
            $result.actualState.idle_instance_autotermination_minutes | Should -Be 10
            $result.actualState.custom_tags.dsc_test | Should -Be 'true'
        }

        It 'should find the created pool by name' {
            $inputJson = @{ instance_pool_name = $script:testPoolName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.instance_pool_id | Should -Be $script:testPoolId
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' {
        It 'should update the capacity and idle timeout of the pool' {
            $inputJson = @{
                instance_pool_name                    = $script:testPoolName
                max_capacity                          = 3
                idle_instance_autotermination_minutes = 20
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.max_capacity | Should -Be 3
            $result.afterState.idle_instance_autotermination_minutes | Should -Be 20
            $result.afterState.instance_pool_id | Should -Be $script:testPoolId
            $result.changedProperties | Should -Contain 'max_capacity'
        }

        It 'should keep the node type and the custom tags' {
            $inputJson = @{ instance_pool_id = $script:testPoolId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $result.actualState.max_capacity | Should -Be 3
            $result.actualState.node_type_id | Should -Be $script:nodeTypeId
            $result.actualState.custom_tags.dsc_test | Should -Be 'true'
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        It 'should report an absent pool declared with _exist=false as in the desired state' {
            $inputJson = @{ instance_pool_name = (New-TestInstancePoolName); _exist = $false } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        It 'should predict creating a pool without creating it' {
            $script:whatIfPoolName = New-TestInstancePoolName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/InstancePool' -Properties @{
                instance_pool_name = $script:whatIfPoolName
                node_type_id       = $script:nodeTypeId
                max_capacity       = 1
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.instance_pool_name | Should -Be $script:whatIfPoolName
            $result.results[0].result.afterState.instance_pool_id | Should -BeNullOrEmpty
        }

        It 'should not have created the pool' {
            $inputJson = @{ instance_pool_name = $script:whatIfPoolName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a capacity change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/InstancePool' -Properties @{
                instance_pool_id = $script:testPoolId
                max_capacity     = 9
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.max_capacity | Should -Be 9
            $result.results[0].result.afterState.instance_pool_id | Should -Be $script:testPoolId
            $result.results[0].result.afterState.node_type_id | Should -Be $script:nodeTypeId
        }

        It 'should not have changed the real capacity' {
            $inputJson = @{ instance_pool_id = $script:testPoolId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $get.actualState.max_capacity | Should -Be 3
        }

        It 'should predict a delete without deleting the pool' {
            $inputJson = @{ instance_pool_id = $script:testPoolId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/InstancePool --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testPoolId))
        }

        It 'should still find the pool after the delete what-if' {
            $inputJson = @{ instance_pool_id = $script:testPoolId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        It 'should export instance pools and include the test pool' {
            $result = dsc resource export -r LibreDsc.Databricks/InstancePool | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $p = $result.resources | Where-Object { $_.properties.instance_pool_name -eq $script:testPoolName }
            $p | Should -Not -BeNullOrEmpty
            $p.properties._exist | Should -Be $true
            $p.properties.instance_pool_id | Should -Be $script:testPoolId
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        It 'should delete the test pool' {
            $inputJson = @{ instance_pool_name = $script:testPoolName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/InstancePool --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the pool is gone via get' {
            $inputJson = @{ instance_pool_name = $script:testPoolName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/InstancePool --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the pool is already absent' {
            $inputJson = @{ instance_pool_name = $script:testPoolName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/InstancePool --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            $script:idempotentPoolName = New-TestInstancePoolName
            $script:idempotentInput = @{
                instance_pool_name                    = $script:idempotentPoolName
                node_type_id                          = $script:nodeTypeId
                max_capacity                          = 2
                idle_instance_autotermination_minutes = 10
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/InstancePool --input $script:idempotentInput | Out-Null
        }

        AfterAll {
            if ($script:idempotentPoolName)
            {
                try
                {
                    $inputJson = @{ instance_pool_name = $script:idempotentPoolName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/InstancePool --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $result = dsc resource set -r LibreDsc.Databricks/InstancePool --input $script:idempotentInput | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.instance_pool_name | Should -Be $script:idempotentPoolName
            $result.changedProperties | Should -BeNullOrEmpty
        }

        It 'should report the pool in the desired state' {
            $result = dsc resource test -r LibreDsc.Databricks/InstancePool --input $script:idempotentInput | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
        }
    }
}
