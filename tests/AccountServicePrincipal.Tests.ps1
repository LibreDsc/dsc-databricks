[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
    $script:accountAvailable = $script:databricksAvailable -and $env:DATABRICKS_ACCOUNT_ID
}

Describe 'Databricks AccountServicePrincipal Resource' -Tag 'Databricks', 'AccountServicePrincipal' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testDisplayName = New-TestAccountServicePrincipalName
        $script:testDisplayNameUpdated = "$($script:testDisplayName)-updated"
        $script:testId = $null
    }

    AfterAll {
        if ($script:databricksAvailable)
        {
            # The display name changes during the suite, so clean up by id when
            # it is known and fall back to both names otherwise.
            $cleanupInputs = @()
            if ($script:testId) { $cleanupInputs += @{ id = $script:testId } }
            if ($script:testDisplayName) { $cleanupInputs += @{ display_name = $script:testDisplayName } }
            if ($script:testDisplayNameUpdated) { $cleanupInputs += @{ display_name = $script:testDisplayNameUpdated } }

            foreach ($cleanupInput in $cleanupInputs)
            {
                try
                {
                    $inputJson = $cleanupInput | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/AccountServicePrincipal'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.display_name | Should -Not -BeNullOrEmpty
            $result.properties.application_id | Should -Not -BeNullOrEmpty
            $result.properties.external_id | Should -Not -BeNullOrEmpty
            $result.properties.active | Should -Not -BeNullOrEmpty
            $result.properties.roles | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should require display_name' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result.required | Should -Contain 'display_name'
        }

        It 'should not have entitlements, which are assigned per workspace' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result.properties.entitlements | Should -BeNullOrEmpty
        }
    }

    Context 'Get Operation' -Tag 'Get' -Skip:(!$script:accountAvailable) {
        It 'should return _exist=false for a non-existent account service principal' {
            $inputJson = @{ display_name = 'dsc-nonexistent-acctsp-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' -Skip:(!$script:accountAvailable) {
        It 'should create a new account service principal' {
            $inputJson = @{
                display_name = $script:testDisplayName
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:testDisplayName
            $result.afterState.active | Should -Be $true
            $result.afterState.id | Should -Not -BeNullOrEmpty
            $result.changedProperties | Should -Contain 'id'
            $script:testId = $result.afterState.id
        }

        It 'should verify the created account service principal via get' {
            $inputJson = @{ display_name = $script:testDisplayName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.display_name | Should -Be $script:testDisplayName
            $result.actualState.id | Should -Be $script:testId
        }

        It 'should find the account service principal by id' {
            $inputJson = @{ id = $script:testId; display_name = $script:testDisplayName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.display_name | Should -Be $script:testDisplayName
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' -Skip:(!$script:accountAvailable) {
        It 'should rename the account service principal by id' {
            $inputJson = @{
                id           = $script:testId
                display_name = $script:testDisplayNameUpdated
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:testDisplayNameUpdated
            $result.afterState.id | Should -Be $script:testId
            $result.changedProperties | Should -Contain 'display_name'
        }

        It 'should verify the update via get' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.id | Should -Be $script:testId
        }

        It 'should deactivate the account service principal' {
            $inputJson = @{
                display_name = $script:testDisplayNameUpdated
                active       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.active | Should -Be $false
            $result.changedProperties | Should -Contain 'active'
        }

        It 'should reactivate the account service principal' {
            $inputJson = @{
                display_name = $script:testDisplayNameUpdated
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.active | Should -Be $true
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:accountAvailable) {
        It 'should report inDesiredState=true when state matches' {
            $inputJson = @{
                display_name = $script:testDisplayNameUpdated
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }

        It 'should report inDesiredState=false when active differs' {
            $inputJson = @{
                display_name = $script:testDisplayNameUpdated
                active       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'active'
        }

        It 'should report inDesiredState=false for a non-existent account service principal' {
            $inputJson = @{
                display_name = 'dsc-nonexistent-acctsp-000'
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
        }

        It 'should report inDesiredState=true for an account service principal that is absent and declared with _exist=false' {
            $inputJson = @{
                display_name = New-TestAccountServicePrincipalName
                _exist       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:accountAvailable) {
        It 'should predict account service principal creation without creating anything' {
            $script:whatIfDisplayName = New-TestAccountServicePrincipalName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/AccountServicePrincipal' -Properties @{
                display_name = $script:whatIfDisplayName
                active       = $true
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.display_name | Should -Be $script:whatIfDisplayName
            $result.results[0].result.afterState.id | Should -BeNullOrEmpty
        }

        It 'should not have created the account service principal' {
            $inputJson = @{ display_name = $script:whatIfDisplayName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a deactivation without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/AccountServicePrincipal' -Properties @{
                display_name = $script:testDisplayNameUpdated
                active       = $false
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.active | Should -Be $false
            $result.results[0].result.afterState.id | Should -Be $script:testId
        }

        It 'should not have deactivated the account service principal' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $get.actualState.active | Should -Be $true
        }

        It 'should predict the delete of the account service principal without deleting it' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            [string]$result._metadata.whatIf | Should -Match ([regex]::Escape($script:testDisplayNameUpdated))

            $get = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:accountAvailable) {
        It 'should export account service principals including the test one' {
            $result = dsc resource export -r LibreDsc.Databricks/AccountServicePrincipal | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $sp = $result.resources | Where-Object { $_.properties.id -eq $script:testId }
            $sp | Should -Not -BeNullOrEmpty
            $sp.properties._exist | Should -Be $true
            $sp.properties.display_name | Should -Be $script:testDisplayNameUpdated
            $sp.name | Should -Be $script:testDisplayNameUpdated
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:accountAvailable) {
        It 'should delete the test account service principal' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the account service principal is gone via get' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when deleting an account service principal that is already gone' {
            $inputJson = @{ display_name = $script:testDisplayNameUpdated } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:idempotentDisplayName = New-TestAccountServicePrincipalName
            $inputJson = @{
                display_name = $script:idempotentDisplayName
                active       = $true
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | Out-Null
        }

        AfterAll {
            if ($script:idempotentDisplayName)
            {
                try
                {
                    $inputJson = @{ display_name = $script:idempotentDisplayName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                display_name = $script:idempotentDisplayName
                active       = $true
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountServicePrincipal --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:idempotentDisplayName
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
