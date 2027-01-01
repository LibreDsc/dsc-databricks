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

Describe 'Databricks AccountGroup Resource' -Tag 'Databricks', 'AccountGroup' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testGroupName = New-TestAccountGroupName
        $script:testGroupId = $null
        $script:memberUserName = $null
        $script:memberUserId = $null
    }

    AfterAll {
        if ($script:databricksAvailable -and $env:DATABRICKS_ACCOUNT_ID)
        {
            # The group is deleted first, so the member user is no longer referenced.
            # By id when the create got that far, and by name in any case: a
            # rename that failed halfway leaves either one as the valid key.
            $keys = @()
            if ($script:testGroupId) { $keys += @{ id = $script:testGroupId } }
            if ($script:testGroupName) { $keys += @{ display_name = $script:testGroupName } }
            foreach ($key in $keys)
            {
                try
                {
                    $inputJson = $key | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }

            if ($script:memberUserName)
            {
                try
                {
                    $inputJson = @{ user_name = $script:memberUserName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/AccountUser --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/AccountGroup'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.display_name | Should -Not -BeNullOrEmpty
            $result.properties.id | Should -Not -BeNullOrEmpty
            $result.properties.external_id | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should include members and roles properties' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result.properties.members | Should -Not -BeNullOrEmpty
            $result.properties.members.type | Should -Be 'array'
            $result.properties.roles | Should -Not -BeNullOrEmpty
            $result.properties.roles.type | Should -Be 'array'
        }

        It 'should not have an entitlements property' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result.properties.PSObject.Properties.Name | Should -Not -Contain 'entitlements'
        }

        It 'should not require display_name or id' {
            $result = dsc resource schema -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result.required | Should -Not -Contain 'display_name'
            $result.required | Should -Not -Contain 'id'
        }
    }

    Context 'Get Operation' -Tag 'Get' -Skip:(!$script:accountAvailable) {
        It 'should return _exist=false for a non-existent account group' {
            $inputJson = @{ display_name = 'dsc-nonexistent-acctgroup-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' -Skip:(!$script:accountAvailable) {
        It 'should create a new account group' {
            $inputJson = @{
                display_name = $script:testGroupName
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:testGroupName
            $result.afterState.id | Should -Not -BeNullOrEmpty
            $result.changedProperties | Should -Contain 'display_name'
            $script:testGroupId = $result.afterState.id
        }

        It 'should verify the created account group via get by display_name' {
            $inputJson = @{ display_name = $script:testGroupName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.display_name | Should -Be $script:testGroupName
            $result.actualState.id | Should -Be $script:testGroupId
        }

        It 'should verify the created account group via get by id' {
            $inputJson = @{ id = $script:testGroupId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.display_name | Should -Be $script:testGroupName
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            # A member is referenced by its account-level ID, so the suite
            # creates an account user of its own to add to the group.
            try
            {
                $script:memberUserName = New-TestAccountUserName
                $inputJson = @{
                    user_name    = $script:memberUserName
                    display_name = 'DSC Test Account Group Member'
                    active       = $true
                } | ConvertTo-Json -Compress
                $user = dsc resource set -r LibreDsc.Databricks/AccountUser --input $inputJson 2>$null | ConvertFrom-Json
                $script:memberUserId = $user.afterState.id
            }
            catch
            {
                $script:memberUserId = $null
            }
        }

        It 'should update the display_name of the account group' {
            $newName = "$($script:testGroupName)-updated"

            $inputJson = @{
                id           = $script:testGroupId
                display_name = $newName
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.id | Should -Be $script:testGroupId
            $result.afterState.display_name | Should -Be $newName
            $result.changedProperties | Should -Contain 'display_name'
            $script:testGroupName = $newName
        }

        It 'should add a member to the account group' {
            if (-not $script:memberUserId)
            {
                Set-ItResult -Skipped -Because 'the account user fixture could not be created'
                return
            }

            $inputJson = @{
                display_name = $script:testGroupName
                members      = @(@{ value = $script:memberUserId })
            } | ConvertTo-Json -Compress -Depth 5

            $result = dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.members.value | Should -Contain $script:memberUserId
            $result.changedProperties | Should -Contain 'members'
        }

        It 'should keep the member when a later set leaves members out' {
            if (-not $script:memberUserId)
            {
                Set-ItResult -Skipped -Because 'the account user fixture could not be created'
                return
            }

            $inputJson = @{ display_name = $script:testGroupName } | ConvertTo-Json -Compress
            $result = dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.members.value | Should -Contain $script:memberUserId
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:accountAvailable) {
        It 'should report in desired state when display_name matches' {
            $inputJson = @{
                id           = $script:testGroupId
                display_name = $script:testGroupName
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }

        It 'should report out of desired state when display_name does not match' {
            $inputJson = @{
                id           = $script:testGroupId
                display_name = 'wrong-display-name'
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'display_name'
        }

        It 'should compare members by value, ignoring the fields the server adds' {
            if (-not $script:memberUserId)
            {
                Set-ItResult -Skipped -Because 'the account user fixture could not be created'
                return
            }

            $inputJson = @{
                display_name = $script:testGroupName
                members      = @(@{ value = $script:memberUserId })
            } | ConvertTo-Json -Compress -Depth 5

            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }

        It 'should report members as differing when a member is missing' {
            $inputJson = @{
                display_name = $script:testGroupName
                members      = @(@{ value = '1' })
            } | ConvertTo-Json -Compress -Depth 5

            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'members'
        }

        It 'should report out of desired state for a non-existent account group' {
            $inputJson = @{ display_name = 'dsc-nonexistent-acctgroup-000' } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
        }

        It 'should report inDesiredState=true for an account group that is absent and declared with _exist=false' {
            $inputJson = @{
                display_name = New-TestAccountGroupName
                _exist       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:accountAvailable) {
        It 'should predict account group creation without creating anything' {
            $script:whatIfGroupName = New-TestAccountGroupName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/AccountGroup' -Properties @{
                display_name = $script:whatIfGroupName
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.display_name | Should -Be $script:whatIfGroupName
            $result.results[0].result.afterState.id | Should -BeNullOrEmpty
        }

        It 'should not have created the account group' {
            $inputJson = @{ display_name = $script:whatIfGroupName } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict an update without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/AccountGroup' -Properties @{
                display_name = $script:testGroupName
                external_id  = 'whatif-external-id'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.external_id | Should -Be 'whatif-external-id'
            $result.results[0].result.afterState.id | Should -Be $script:testGroupId
        }

        It 'should not have changed the real account group' {
            $inputJson = @{ id = $script:testGroupId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
            $get.actualState.external_id | Should -Not -Be 'whatif-external-id'
        }

        It 'should predict the delete of the account group without deleting it' {
            $inputJson = @{ id = $script:testGroupId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            [string]$result._metadata.whatIf | Should -Match ([regex]::Escape($script:testGroupName))

            $get = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:accountAvailable) {
        It 'should export account groups including the test group' {
            $result = dsc resource export -r LibreDsc.Databricks/AccountGroup | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $g = $result.resources | Where-Object { $_.properties.display_name -eq $script:testGroupName }
            $g | Should -Not -BeNullOrEmpty
            $g.properties._exist | Should -Be $true
            $g.properties.id | Should -Be $script:testGroupId
            $g.name | Should -Be $script:testGroupName
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:accountAvailable) {
        It 'should delete the test account group' {
            $inputJson = @{ display_name = $script:testGroupName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the account group is gone via get' {
            $inputJson = @{ display_name = $script:testGroupName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when deleting the absent account group by display_name' {
            $inputJson = @{ display_name = $script:testGroupName } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should succeed when deleting the absent account group by id' {
            $inputJson = @{ id = $script:testGroupId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:accountAvailable) {
        BeforeAll {
            $script:idempotentGroupName = New-TestAccountGroupName
            $inputJson = @{
                display_name = $script:idempotentGroupName
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | Out-Null
        }

        AfterAll {
            if ($script:idempotentGroupName)
            {
                try
                {
                    $inputJson = @{ display_name = $script:idempotentGroupName } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/AccountGroup --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called again with the same desired state' {
            $inputJson = @{
                display_name = $script:idempotentGroupName
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/AccountGroup --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.display_name | Should -Be $script:idempotentGroupName
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
