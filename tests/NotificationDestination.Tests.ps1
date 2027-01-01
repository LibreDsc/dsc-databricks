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

# Only email destinations are created: they carry no secret and cost nothing.
# The addresses are on example.com, which never receives mail.
Describe 'Databricks NotificationDestination Resource' -Tag 'Databricks', 'NotificationDestination' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testDestinationName = New-TestNotificationDestinationName
        $script:testDestinationNameUpdated = "$($script:testDestinationName)-renamed"
    }

    AfterAll {
        if ($script:databricksAvailable)
        {
            foreach ($name in @($script:testDestinationName, $script:testDestinationNameUpdated))
            {
                if (-not $name) { continue }
                try
                {
                    $inputJson = @{ display_name = $name } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/NotificationDestination --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/NotificationDestination | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/NotificationDestination'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/NotificationDestination | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/NotificationDestination | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.id | Should -Not -BeNullOrEmpty
            $result.properties.display_name | Should -Not -BeNullOrEmpty
            $result.properties.destination_type | Should -Not -BeNullOrEmpty
            $result.properties.config | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/NotificationDestination | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a non-existent destination' {
            $inputJson = @{ display_name = 'dsc-nonexistent-destination-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set', 'Create' {
        It 'should create a new email destination' {
            $inputJson = @{
                display_name = $script:testDestinationName
                config       = @{ email = @{ addresses = @('dsc-test@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:testDestinationName
            $result.afterState.id | Should -Not -BeNullOrEmpty
            $result.afterState.destination_type | Should -Be 'EMAIL'
            @($result.afterState.config.email.addresses) | Should -Be @('dsc-test@example.com')
            $result.changedProperties | Should -Contain 'id'
            $script:testDestinationId = $result.afterState.id
        }

        It 'should verify the created destination via get by id' {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
            $inputJson = @{ id = $script:testDestinationId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.display_name | Should -Be $script:testDestinationName
        }

        It 'should fail to create a destination without config' {
            $inputJson = @{ display_name = (New-TestNotificationDestinationName) } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Set Operation - Update' -Tag 'Set', 'Update' {
        BeforeEach {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
        }

        It 'should update the addresses of the destination' {
            $inputJson = @{
                display_name = $script:testDestinationName
                config       = @{ email = @{ addresses = @('dsc-test@example.com', 'dsc-test-2@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.id | Should -Be $script:testDestinationId
            @($result.afterState.config.email.addresses).Count | Should -Be 2
            $result.changedProperties | Should -Contain 'config'
        }

        It 'should rename the destination by id' {
            $inputJson = @{
                id           = $script:testDestinationId
                display_name = $script:testDestinationNameUpdated
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.display_name | Should -Be $script:testDestinationNameUpdated
            @($result.afterState.config.email.addresses).Count | Should -Be 2
            $result.changedProperties | Should -Contain 'display_name'
        }

        It 'should refuse to change the destination type' {
            $inputJson = @{
                id     = $script:testDestinationId
                config = @{ pagerduty = @{ integration_key = 'not-a-real-key' } }
            } | ConvertTo-Json -Depth 5 -Compress
            dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        BeforeEach {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
        }

        It 'should report inDesiredState=true when state matches' {
            $inputJson = @{
                display_name = $script:testDestinationNameUpdated
                config       = @{ email = @{ addresses = @('dsc-test-2@example.com', 'dsc-test@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource test -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
        }

        It 'should report inDesiredState=false when the addresses differ' {
            $inputJson = @{
                display_name = $script:testDestinationNameUpdated
                config       = @{ email = @{ addresses = @('someone-else@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource test -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'config'
        }

        It 'should report inDesiredState=false for a destination that does not exist' {
            $inputJson = @{
                display_name = 'dsc-nonexistent-destination-000'
                config       = @{ email = @{ addresses = @('dsc-test@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource test -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
        }

        It 'should report inDesiredState=true when an absent destination is declared absent' {
            $inputJson = @{
                display_name = New-TestNotificationDestinationName
                _exist       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        It 'should predict destination creation without creating anything' {
            $script:whatIfDestinationName = New-TestNotificationDestinationName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/NotificationDestination' -Properties @{
                display_name = $script:whatIfDestinationName
                config       = @{ email = @{ addresses = @('dsc-test@example.com') } }
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.display_name | Should -Be $script:whatIfDestinationName
            $result.results[0].result.afterState.destination_type | Should -Be 'EMAIL'
            $result.results[0].result.afterState.id | Should -BeNullOrEmpty
        }

        It 'should not have created the destination' {
            $inputJson = @{ display_name = $script:whatIfDestinationName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict an address change without applying it' {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/NotificationDestination' -Properties @{
                id     = $script:testDestinationId
                config = @{ email = @{ addresses = @('whatif@example.com') } }
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState.id | Should -Be $script:testDestinationId
            @($result.results[0].result.afterState.config.email.addresses) | Should -Be @('whatif@example.com')
        }

        It 'should not have changed the real addresses' {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
            $inputJson = @{ id = $script:testDestinationId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            @($get.actualState.config.email.addresses) | Should -Not -Contain 'whatif@example.com'
            @($get.actualState.config.email.addresses).Count | Should -Be 2
        }

        It 'should predict deleting the existing destination without deleting it' {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
            $inputJson = @{ id = $script:testDestinationId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/NotificationDestination --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result._metadata.whatIf | Should -HaveCount 1
            $result._metadata.whatIf[0] | Should -Match ([regex]::Escape($script:testDestinationId))

            $get = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        It 'should export destinations including the test destination' {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
            $result = dsc resource export -r LibreDsc.Databricks/NotificationDestination | ConvertFrom-Json
            $result.resources | Should -Not -BeNullOrEmpty

            $d = $result.resources | Where-Object { $_.properties.id -eq $script:testDestinationId }
            $d | Should -Not -BeNullOrEmpty
            $d.properties._exist | Should -Be $true
            $d.properties.destination_type | Should -Be 'EMAIL'
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        BeforeEach {
            if (-not $script:testDestinationId) { Set-ItResult -Skipped -Because 'the destination fixture was not created' }
        }

        It 'should delete the test destination' {
            $inputJson = @{ id = $script:testDestinationId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/NotificationDestination --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the destination is gone via get' {
            $inputJson = @{ display_name = $script:testDestinationNameUpdated } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the destination is already gone' {
            $inputJson = @{ display_name = $script:testDestinationNameUpdated } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/NotificationDestination --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            $script:idempotentDestinationName = New-TestNotificationDestinationName
            $inputJson = @{
                display_name = $script:idempotentDestinationName
                config       = @{ email = @{ addresses = @('dsc-test@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress
            dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson | Out-Null
        }

        AfterAll {
            if ($script:idempotentDestinationName)
            {
                try
                {
                    $inputJson = @{ display_name = $script:idempotentDestinationName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/NotificationDestination --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                display_name = $script:idempotentDestinationName
                config       = @{ email = @{ addresses = @('dsc-test@example.com') } }
            } | ConvertTo-Json -Depth 5 -Compress

            $result = dsc resource set -r LibreDsc.Databricks/NotificationDestination --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:idempotentDestinationName
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
