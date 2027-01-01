[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

# Account settings apply to a whole Databricks account, so this suite never
# changes a value. Set and Idempotency write back the value Get just returned,
# WhatIf predicts a change and then proves with Get that nothing changed, and
# Test and Delete only read. Tests that need a value to write back are skipped
# when the setting has never been written (Get returns an empty value).

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
    $script:accountAvailable = $script:databricksAvailable -and $env:DATABRICKS_ACCOUNT_ID
}

Describe 'Databricks AccountSetting Resource' -Tag 'Databricks', 'AccountSetting' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:booleanSetting = 'llm_proxy_partner_powered'
        $script:enumSetting = 'restrict_workspace_admins'
        $script:supportedSettings = @(
            'disable_legacy_features'
            'enforce_ai_gateway_v3_only'
            'llm_proxy_partner_powered'
            'llm_proxy_partner_powered_enforce'
            'port_fwd_serverless_enabled'
            'restrict_workspace_admins'
        )

        function Get-AccountSettingValue
        {
            param (
                [Parameter(Mandatory)]
                [System.String]
                $SettingName
            )

            $inputJson = @{ setting_name = $SettingName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            return $result.actualState.value
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/AccountSetting'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.setting_name | Should -Not -BeNullOrEmpty
            $result.properties.value | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should require setting_name only' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $result.required | Should -Contain 'setting_name'
            $result.required | Should -Not -Contain 'value'
        }

        It 'should not expose an etag property' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $result.properties.etag | Should -BeNullOrEmpty
        }
    }

    Context 'Input Validation' -Tag 'Get' {
        # Rejected by the resource before it creates a client: no account call.
        It 'should reject an unsupported setting_name' {
            $inputJson = @{ setting_name = 'dsc_not_an_account_setting' } | ConvertTo-Json -Compress
            dsc resource get -r LibreDsc.Databricks/AccountSetting --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }

        It 'should reject an unsupported setting_name for a delete what-if' {
            $inputJson = @{ setting_name = 'dsc_not_an_account_setting' } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountSetting --input $inputJson --what-if 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Get Operation - Boolean Setting' -Tag 'Get' -Skip:(!$script:accountAvailable) {
        It 'should get the llm_proxy_partner_powered setting' {
            $inputJson = @{ setting_name = $script:booleanSetting } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $true
            $result.actualState.setting_name | Should -Be $script:booleanSetting
            # An empty string means the setting was never written.
            $result.actualState.value | Should -BeIn @('true', 'false', '')
        }
    }

    Context 'Get Operation - Enum Setting' -Tag 'Get' -Skip:(!$script:accountAvailable) {
        It 'should get the restrict_workspace_admins setting' {
            $inputJson = @{ setting_name = $script:enumSetting } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $true
            $result.actualState.setting_name | Should -Be $script:enumSetting
            $result.actualState.value | Should -BeIn @('ALLOW_ALL', 'RESTRICT_TOKENS_AND_JOB_RUN_AS', '')
        }
    }

    Context 'Set Operation - Write Back' -Tag 'Set' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:setOriginalValue = Get-AccountSettingValue -SettingName $script:booleanSetting
        }

        It 'should write back the current value without changing it' {
            if ([System.String]::IsNullOrEmpty($script:setOriginalValue))
            {
                Set-ItResult -Skipped -Because "$($script:booleanSetting) has never been written, so there is no value to write back"
                return
            }

            $inputJson = @{
                setting_name = $script:booleanSetting
                value        = $script:setOriginalValue
            } | ConvertTo-Json -Compress
            $result = dsc resource set -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.setting_name | Should -Be $script:booleanSetting
            $result.afterState.value | Should -Be $script:setOriginalValue
            $result.changedProperties | Should -BeNullOrEmpty
        }

        It 'should still report the original value via get' {
            Get-AccountSettingValue -SettingName $script:booleanSetting | Should -Be $script:setOriginalValue
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:testCurrentValue = Get-AccountSettingValue -SettingName $script:booleanSetting
        }

        It 'should report inDesiredState when setting matches' {
            $inputJson = @{
                setting_name = $script:booleanSetting
                value        = $script:testCurrentValue
            } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }

        It 'should report NOT inDesiredState when value differs' {
            # test only reads: the opposite value is compared, never applied.
            $oppositeValue = if ($script:testCurrentValue -eq 'true') { 'false' } else { 'true' }

            $inputJson = @{
                setting_name = $script:booleanSetting
                value        = $oppositeValue
            } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'value'
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:whatIfOriginalValue = Get-AccountSettingValue -SettingName $script:booleanSetting
            $script:whatIfFlippedValue = if ($script:whatIfOriginalValue -eq 'true') { 'false' } else { 'true' }
        }

        It 'should predict the flipped value without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/AccountSetting' -Properties @{
                setting_name = $script:booleanSetting
                value        = $script:whatIfFlippedValue
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.setting_name | Should -Be $script:booleanSetting
            $result.results[0].result.afterState.value | Should -Be $script:whatIfFlippedValue
        }

        It 'should not have changed the real value' {
            Get-AccountSettingValue -SettingName $script:booleanSetting | Should -Be $script:whatIfOriginalValue
        }

        It 'should predict no change for a delete, which is a no-op for settings' {
            # A setting cannot be removed, so the what-if of a delete reports nothing to do.
            $inputJson = @{ setting_name = $script:booleanSetting } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/AccountSetting --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result._metadata | Should -BeNullOrEmpty

            Get-AccountSettingValue -SettingName $script:booleanSetting | Should -Be $script:whatIfOriginalValue
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:accountAvailable) {
        It 'should export account settings' {
            $result = dsc resource export -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty
        }

        It 'should export only supported settings, each with _exist true' {
            $result = dsc resource export -r LibreDsc.Databricks/AccountSetting | ConvertFrom-Json
            foreach ($resource in $result.resources)
            {
                $resource.properties.setting_name | Should -BeIn $script:supportedSettings
                $resource.properties._exist | Should -Be $true
            }
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:deleteOriginalValue = Get-AccountSettingValue -SettingName $script:booleanSetting
        }

        It 'should succeed as a no-op' {
            $inputJson = @{ setting_name = $script:booleanSetting } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountSetting --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should leave the setting in place with its value' {
            $inputJson = @{ setting_name = $script:booleanSetting } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.value | Should -Be $script:deleteOriginalValue
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:accountAvailable) {
        It 'should be idempotent when setting is already at desired value' {
            $currentValue = Get-AccountSettingValue -SettingName $script:booleanSetting
            if ([System.String]::IsNullOrEmpty($currentValue))
            {
                Set-ItResult -Skipped -Because "$($script:booleanSetting) has never been written, so there is no value to write back"
                return
            }

            # Set to the value it already has, twice.
            $inputJson = @{
                setting_name = $script:booleanSetting
                value        = $currentValue
            } | ConvertTo-Json -Compress

            $result1 = dsc resource set -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result1.afterState.value | Should -Be $currentValue

            $result2 = dsc resource set -r LibreDsc.Databricks/AccountSetting --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result2.afterState.value | Should -Be $currentValue
            $result2.changedProperties | Should -BeNullOrEmpty
        }
    }
}
