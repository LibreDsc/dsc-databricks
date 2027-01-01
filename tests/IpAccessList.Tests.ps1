[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

# SAFETY: an IP access list can lock every user out of the workspace. This
# suite therefore only ever creates BLOCK lists that hold documentation ranges
# (TEST-NET-1 192.0.2.0/24 and TEST-NET-2 198.51.100.0/24, which are never
# routed on the internet), always asks for enabled = false, never creates an
# ALLOW list and never touches the enableIpAccessLists workspace setting.

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName

    # IP access lists need the Premium plan; the list call fails without it.
    $script:ipAccessListsAvailable = $false
    if ($script:databricksAvailable)
    {
        try
        {
            Invoke-DatabricksApi -Method GET -Path '/api/2.0/ip-access-lists' | Out-Null
            $script:ipAccessListsAvailable = $true
        }
        catch
        {
            Write-Warning "IP access lists are not available on this workspace. Skipping the live IpAccessList tests. $($_.Exception.Message)"
        }
    }
}

Describe 'Databricks IpAccessList Resource' -Tag 'Databricks', 'IpAccessList' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testLabel = New-TestIpAccessListLabel
        $script:testNet1 = '192.0.2.0/24'
        $script:testNet2 = '198.51.100.0/24'
    }

    AfterAll {
        if ($script:databricksAvailable)
        {
            foreach ($label in @($script:testLabel, $script:idempotentLabel))
            {
                if (-not $label) { continue }
                try
                {
                    $inputJson = @{ label = $label } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/IpAccessList --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/IpAccessList'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.label | Should -Not -BeNullOrEmpty
            $result.properties.list_id | Should -Not -BeNullOrEmpty
            $result.properties.list_type | Should -Not -BeNullOrEmpty
            $result.properties.ip_addresses | Should -Not -BeNullOrEmpty
            $result.properties.enabled | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should only accept ALLOW and BLOCK as list type' {
            $result = dsc resource schema -r LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
            @($result.properties.list_type.enum) | Should -Be @('ALLOW', 'BLOCK')
        }
    }

    Context 'Get Operation' -Tag 'Get' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should return _exist=false for a non-existent list' {
            $inputJson = @{ label = 'dsc-nonexistent-ip-list-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should create a disabled block list' {
            $inputJson = @{
                label        = $script:testLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1)
                enabled      = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.label | Should -Be $script:testLabel
            $result.afterState.list_type | Should -Be 'BLOCK'
            $result.afterState.enabled | Should -Be $false
            $result.afterState.list_id | Should -Not -BeNullOrEmpty
            $result.changedProperties | Should -Contain 'list_id'
            $script:testListId = $result.afterState.list_id
        }

        It 'should verify the created list via get' {
            $inputJson = @{ list_id = $script:testListId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.label | Should -Be $script:testLabel
            $result.actualState.enabled | Should -Be $false
            @($result.actualState.ip_addresses) | Should -Be @($script:testNet1)
        }

        It 'should find the list by label' {
            $inputJson = @{ label = $script:testLabel } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.list_id | Should -Be $script:testListId
        }

        It 'should fail to create a list without addresses' {
            $inputJson = @{
                label     = New-TestIpAccessListLabel
                list_type = 'BLOCK'
                enabled   = $false
            } | ConvertTo-Json -Compress

            dsc resource set -r LibreDsc.Databricks/IpAccessList --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should replace the addresses of the list' {
            $inputJson = @{
                label        = $script:testLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1, $script:testNet2)
                enabled      = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.list_id | Should -Be $script:testListId
            $result.afterState.enabled | Should -Be $false
            @($result.afterState.ip_addresses) | Should -Contain $script:testNet2
            $result.changedProperties | Should -Contain 'ip_addresses'
        }

        It 'should verify the update via get' {
            $inputJson = @{ list_id = $script:testListId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            @($result.actualState.ip_addresses).Count | Should -Be 2
            $result.actualState.enabled | Should -Be $false
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should report in desired state when matching' {
            $inputJson = @{
                label        = $script:testLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1, $script:testNet2)
                enabled      = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }

        It 'should ignore the order of the addresses' {
            $inputJson = @{
                label        = $script:testLabel
                ip_addresses = @($script:testNet2, $script:testNet1)
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
        }

        It 'should report drift when the addresses differ' {
            $inputJson = @{
                label        = $script:testLabel
                ip_addresses = @($script:testNet1)
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'ip_addresses'
        }

        It 'should report not in desired state when _exist differs' {
            $inputJson = @{
                label  = 'dsc-nonexistent-ip-list-000'
                _exist = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain '_exist'
        }

        It 'should report in desired state when an absent list is declared absent' {
            $inputJson = @{
                label  = New-TestIpAccessListLabel
                _exist = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should predict a new list without creating it' {
            $script:whatIfLabel = New-TestIpAccessListLabel
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/IpAccessList' -Properties @{
                label        = $script:whatIfLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1)
                enabled      = $false
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.label | Should -Be $script:whatIfLabel
            $result.results[0].result.afterState.enabled | Should -Be $false
            $result.results[0].result.afterState.list_id | Should -BeNullOrEmpty
        }

        It 'should not have created the list' {
            $inputJson = @{ label = $script:whatIfLabel } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict an address change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/IpAccessList' -Properties @{
                list_id      = $script:testListId
                ip_addresses = @($script:testNet1)
                enabled      = $false
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.list_id | Should -Be $script:testListId
            $result.results[0].result.afterState.label | Should -Be $script:testLabel
            @($result.results[0].result.afterState.ip_addresses) | Should -Be @($script:testNet1)
        }

        It 'should not have changed the real addresses' {
            $inputJson = @{ list_id = $script:testListId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            @($get.actualState.ip_addresses).Count | Should -Be 2
        }

        It 'should predict deleting the existing list without deleting it' {
            $inputJson = @{ list_id = $script:testListId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/IpAccessList --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result._metadata.whatIf | Should -HaveCount 1
            $result._metadata.whatIf[0] | Should -Match ([regex]::Escape($script:testListId))

            $get = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should export IP access lists and include the test list' {
            $result = dsc resource export -r LibreDsc.Databricks/IpAccessList | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $found = $result.resources | Where-Object { $_.properties.list_id -eq $script:testListId }
            $found | Should -Not -BeNullOrEmpty
            $found.properties._exist | Should -Be $true
            $found.properties.label | Should -Be $script:testLabel
            $found.properties.list_type | Should -Be 'BLOCK'
            $found.properties.enabled | Should -Be $false
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:ipAccessListsAvailable) {
        It 'should delete the test list' {
            $inputJson = @{ label = $script:testLabel } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/IpAccessList --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the list is gone via get' {
            $inputJson = @{ list_id = $script:testListId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when deleting a list that is already gone' {
            $inputJson = @{ label = $script:testLabel } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/IpAccessList --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:ipAccessListsAvailable) {
        BeforeAll {
            $script:idempotentLabel = New-TestIpAccessListLabel
            $inputJson = @{
                label        = $script:idempotentLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1)
                enabled      = $false
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/IpAccessList --input $inputJson | Out-Null
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                label        = $script:idempotentLabel
                list_type    = 'BLOCK'
                ip_addresses = @($script:testNet1)
                enabled      = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/IpAccessList --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.label | Should -Be $script:idempotentLabel
            $result.afterState.enabled | Should -Be $false
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
