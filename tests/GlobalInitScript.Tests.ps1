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

Describe 'Databricks GlobalInitScript Resource' -Tag 'Databricks', 'GlobalInitScript' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testScriptName = New-TestGlobalInitScriptName

        # Every script in this suite is created disabled (enabled = false), so
        # it never runs on a cluster of the workspace.
        $script:scriptBody        = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("#!/bin/bash`necho 'dsc test'`n"))
        $script:scriptBodyUpdated = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("#!/bin/bash`necho 'dsc test updated'`n"))
    }

    AfterAll {
        if ($script:databricksAvailable -and $script:testScriptName)
        {
            try
            {
                $inputJson = @{ name = $script:testScriptName } | ConvertTo-Json -Compress
                dsc resource delete -r LibreDsc.Databricks/GlobalInitScript --input $inputJson 2>$null | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/GlobalInitScript | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/GlobalInitScript'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/GlobalInitScript | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/GlobalInitScript | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.name | Should -Not -BeNullOrEmpty
            $result.properties.script_id | Should -Not -BeNullOrEmpty
            $result.properties.script | Should -Not -BeNullOrEmpty
            $result.properties.enabled | Should -Not -BeNullOrEmpty
            $result.properties.position | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/GlobalInitScript | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a non-existent script' {
            $inputJson = @{ name = 'dsc-nonexistent-init-script-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' {
        It 'should reject a script that is not Base64' {
            $inputJson = @{
                name   = (New-TestGlobalInitScriptName)
                script = '#!/bin/bash not base64'
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should create a new disabled global init script' {
            $inputJson = @{
                name    = $script:testScriptName
                script  = $script:scriptBody
                enabled = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.name | Should -Be $script:testScriptName
            $result.afterState.script_id | Should -Not -BeNullOrEmpty
            $result.afterState.script | Should -Be $script:scriptBody
            $result.afterState.enabled | Should -Be $false
            $result.changedProperties | Should -Contain 'script_id'
            $script:testScriptId = $result.afterState.script_id
        }

        It 'should verify the created script via get by id' {
            $inputJson = @{ script_id = $script:testScriptId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.name | Should -Be $script:testScriptName
            $result.actualState.script | Should -Be $script:scriptBody
            $result.actualState.created_by | Should -Not -BeNullOrEmpty
        }

        It 'should find the created script by name' {
            $inputJson = @{ name = $script:testScriptName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.script_id | Should -Be $script:testScriptId
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' {
        It 'should update the content of the script' {
            $inputJson = @{
                name    = $script:testScriptName
                script  = $script:scriptBodyUpdated
                enabled = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.script | Should -Be $script:scriptBodyUpdated
            $result.afterState.script_id | Should -Be $script:testScriptId
            $result.changedProperties | Should -Contain 'script'
        }

        It 'should keep the content when only the id is given' {
            $inputJson = @{
                script_id = $script:testScriptId
                enabled   = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.name | Should -Be $script:testScriptName
            $result.afterState.script | Should -Be $script:scriptBodyUpdated
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        It 'should report an absent script declared with _exist=false as in the desired state' {
            $inputJson = @{ name = (New-TestGlobalInitScriptName); _exist = $false } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        It 'should predict creating a script without creating it' {
            $script:whatIfScriptName = New-TestGlobalInitScriptName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/GlobalInitScript' -Properties @{
                name    = $script:whatIfScriptName
                script  = $script:scriptBody
                enabled = $false
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.name | Should -Be $script:whatIfScriptName
            $result.results[0].result.afterState.script_id | Should -BeNullOrEmpty
        }

        It 'should not have created the script' {
            $inputJson = @{ name = $script:whatIfScriptName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a content change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/GlobalInitScript' -Properties @{
                script_id = $script:testScriptId
                script    = $script:scriptBody
                enabled   = $false
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.script | Should -Be $script:scriptBody
            $result.results[0].result.afterState.script_id | Should -Be $script:testScriptId
            $result.results[0].result.afterState.name | Should -Be $script:testScriptName
        }

        It 'should not have changed the real content' {
            $inputJson = @{ script_id = $script:testScriptId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $get.actualState.script | Should -Be $script:scriptBodyUpdated
        }

        It 'should predict a delete without deleting the script' {
            $inputJson = @{ script_id = $script:testScriptId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/GlobalInitScript --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testScriptId))
        }

        It 'should still find the script after the delete what-if' {
            $inputJson = @{ script_id = $script:testScriptId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        It 'should export global init scripts and include the test script' {
            $result = dsc resource export -r LibreDsc.Databricks/GlobalInitScript | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $s = $result.resources | Where-Object { $_.properties.name -eq $script:testScriptName }
            $s | Should -Not -BeNullOrEmpty
            $s.properties._exist | Should -Be $true
            $s.properties.script_id | Should -Be $script:testScriptId
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        It 'should delete the test script' {
            $inputJson = @{ name = $script:testScriptName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the script is gone via get' {
            $inputJson = @{ name = $script:testScriptName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the script is already absent' {
            $inputJson = @{ name = $script:testScriptName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/GlobalInitScript --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            $script:idempotentScriptName = New-TestGlobalInitScriptName
            $script:idempotentInput = @{
                name    = $script:idempotentScriptName
                script  = $script:scriptBody
                enabled = $false
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $script:idempotentInput | Out-Null
        }

        AfterAll {
            if ($script:idempotentScriptName)
            {
                try
                {
                    $inputJson = @{ name = $script:idempotentScriptName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/GlobalInitScript --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $result = dsc resource set -r LibreDsc.Databricks/GlobalInitScript --input $script:idempotentInput | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.name | Should -Be $script:idempotentScriptName
            $result.changedProperties | Should -BeNullOrEmpty
        }

        It 'should report the script in the desired state' {
            $result = dsc resource test -r LibreDsc.Databricks/GlobalInitScript --input $script:idempotentInput | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
        }
    }
}
