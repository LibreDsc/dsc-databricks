[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName

    # The suite creates, updates and deletes a credential for a Git provider
    # that is unlikely to be in real use. When the calling identity already
    # has a credential for that provider the mutating contexts are skipped, so
    # a real credential is never overwritten or deleted.
    $script:testGitProvider = 'gitLabEnterpriseEdition'
    $script:gitCredentialAvailable = $false
    if ($script:databricksAvailable)
    {
        try
        {
            $existing = Invoke-DatabricksApi -Method GET -Path '/api/2.0/git-credentials'
            $sameProvider = @($existing.credentials | Where-Object { $_.git_provider -ieq $script:testGitProvider })
            if ($sameProvider.Count -eq 0)
            {
                $script:gitCredentialAvailable = $true
            }
            else
            {
                Write-Warning "A Git credential for provider '$($script:testGitProvider)' already exists. Skipping the mutating GitCredential tests."
            }
        }
        catch
        {
            Write-Warning "Could not list Git credentials: $($_.Exception.Message). Skipping the mutating GitCredential tests."
        }
    }
}

Describe 'Databricks GitCredential Resource' -Tag 'Databricks', 'GitCredential' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testGitProvider = 'gitLabEnterpriseEdition'
        $script:testCredentialName = New-TestGitCredentialName
        $script:testGitUsername = 'dsc-test-user'
        $script:testGitUsernameUpdated = 'dsc-test-user-updated'
        $script:testGitEmail = 'dsc-test-user@example.com'
        # Not a real token: Databricks stores the value without validating it
        # against the provider.
        $script:testToken = "dsc-test-token-$(Get-Random -Minimum 10000 -Maximum 99999)"
        $script:testCredentialId = $null
        $script:idempotentCredentialId = $null
    }

    AfterAll {
        # Only credentials this suite created are removed, and only by id.
        foreach ($credentialId in @($script:testCredentialId, $script:idempotentCredentialId))
        {
            if ($script:databricksAvailable -and $credentialId)
            {
                try
                {
                    $inputJson = @{ credential_id = $credentialId } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/GitCredential --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/GitCredential | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/GitCredential'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/GitCredential | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/GitCredential | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.credential_id | Should -Not -BeNullOrEmpty
            $result.properties.git_provider | Should -Not -BeNullOrEmpty
            $result.properties.name | Should -Not -BeNullOrEmpty
            $result.properties.git_username | Should -Not -BeNullOrEmpty
            $result.properties.git_email | Should -Not -BeNullOrEmpty
            $result.properties.personal_access_token | Should -Not -BeNullOrEmpty
            $result.properties.is_default_for_provider | Should -Not -BeNullOrEmpty
            $result.properties.principal_id | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/GitCredential | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should not require any property, because credential_id or git_provider identifies a credential' {
            $result = dsc resource schema -r LibreDsc.Databricks/GitCredential | ConvertFrom-Json
            $result.required | Should -BeNullOrEmpty
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a credential name that does not exist' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = 'dsc-nonexistent-git-credential-000'
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should fail when neither credential_id nor git_provider is given' {
            $inputJson = @{ name = 'dsc-nonexistent-git-credential-000' } | ConvertTo-Json -Compress
            dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson 2>$null | Out-Null
            $LASTEXITCODE | Should -Not -Be 0
        }
    }

    Context 'Set Operation - Create' -Tag 'Set' -Skip:(!$script:gitCredentialAvailable) {
        It 'should create a new Git credential' {
            $inputJson = @{
                git_provider          = $script:testGitProvider
                name                  = $script:testCredentialName
                git_username          = $script:testGitUsername
                git_email             = $script:testGitEmail
                personal_access_token = $script:testToken
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.git_provider | Should -Be $script:testGitProvider
            $result.afterState.name | Should -Be $script:testCredentialName
            $result.afterState.git_username | Should -Be $script:testGitUsername
            $result.afterState.credential_id | Should -Not -BeNullOrEmpty
            $result.changedProperties | Should -Contain 'credential_id'
            $script:testCredentialId = $result.afterState.credential_id
        }

        It 'should never return the personal access token' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.personal_access_token | Should -BeNullOrEmpty
        }

        It 'should find the credential by provider and name' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = $script:testCredentialName
            } | ConvertTo-Json -Compress

            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.credential_id | Should -Be $script:testCredentialId
        }

        It 'should find the credential by provider alone, ignoring case' {
            $inputJson = @{ git_provider = $script:testGitProvider.ToUpperInvariant() } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.credential_id | Should -Be $script:testCredentialId
        }
    }

    Context 'Set Operation - Update' -Tag 'Set' -Skip:(!$script:gitCredentialAvailable) {
        BeforeEach {
            if (-not $script:testCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }
        }

        It 'should update the Git username of the credential' {
            $inputJson = @{
                credential_id         = $script:testCredentialId
                git_username          = $script:testGitUsernameUpdated
                personal_access_token = $script:testToken
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.git_username | Should -Be $script:testGitUsernameUpdated
            $result.afterState.credential_id | Should -Be $script:testCredentialId
            $result.changedProperties | Should -Contain 'git_username'
        }

        It 'should verify the update via get and keep the untouched properties' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.actualState.git_username | Should -Be $script:testGitUsernameUpdated
            $result.actualState.name | Should -Be $script:testCredentialName
            $result.actualState.git_provider | Should -Be $script:testGitProvider
        }
    }

    Context 'Test Operation' -Tag 'Test' -Skip:(!$script:gitCredentialAvailable) {
        BeforeEach {
            if (-not $script:testCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }
        }

        It 'should report inDesiredState=true and ignore the write-only token' {
            $inputJson = @{
                git_provider          = $script:testGitProvider
                name                  = $script:testCredentialName
                git_username          = $script:testGitUsernameUpdated
                personal_access_token = $script:testToken
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }

        It 'should compare git_provider case-insensitively' {
            $inputJson = @{
                git_provider = $script:testGitProvider.ToUpperInvariant()
                name         = $script:testCredentialName
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
        }

        It 'should report inDesiredState=false when git_username differs' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = $script:testCredentialName
                git_username = 'someone-else'
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
            $result.differingProperties | Should -Contain 'git_username'
        }

        It 'should report inDesiredState=false for a credential that does not exist' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = 'dsc-nonexistent-git-credential-000'
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $false
        }

        It 'should report inDesiredState=true for a credential that is absent and declared with _exist=false' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = New-TestGitCredentialName
                _exist       = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' -Skip:(!$script:gitCredentialAvailable) {
        BeforeEach {
            if (-not $script:testCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }
        }

        It 'should predict credential creation without creating anything' {
            $script:whatIfCredentialName = New-TestGitCredentialName
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/GitCredential' -Properties @{
                git_provider          = $script:testGitProvider
                name                  = $script:whatIfCredentialName
                git_username          = 'whatif-user'
                personal_access_token = $script:testToken
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.name | Should -Be $script:whatIfCredentialName
            $result.results[0].result.afterState.git_username | Should -Be 'whatif-user'
            $result.results[0].result.afterState.credential_id | Should -BeNullOrEmpty
            $result.results[0].result.afterState.personal_access_token | Should -BeNullOrEmpty
        }

        It 'should not have created the credential' {
            $inputJson = @{
                git_provider = $script:testGitProvider
                name         = $script:whatIfCredentialName
            } | ConvertTo-Json -Compress

            $get = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }

        It 'should predict a Git email change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/GitCredential' -Properties @{
                credential_id = $script:testCredentialId
                git_email     = 'whatif-predicted@example.com'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.git_email | Should -Be 'whatif-predicted@example.com'
            $result.results[0].result.afterState.credential_id | Should -Be $script:testCredentialId
            $result.results[0].result.afterState.git_username | Should -Be $script:testGitUsernameUpdated
        }

        It 'should not have changed the real Git email' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $get.actualState.git_email | Should -Be $script:testGitEmail
        }

        It 'should predict the delete of the credential without deleting it' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/GitCredential --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            [string]$result._metadata.whatIf | Should -Match ([regex]::Escape("credential_id=$($script:testCredentialId)"))

            $get = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' -Skip:(!$script:gitCredentialAvailable) {
        BeforeEach {
            if (-not $script:testCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }
        }

        It 'should export Git credentials including the test credential' {
            $result = dsc resource export -r LibreDsc.Databricks/GitCredential | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $c = $result.resources | Where-Object { $_.properties.credential_id -eq $script:testCredentialId }
            $c | Should -Not -BeNullOrEmpty
            $c.properties._exist | Should -Be $true
            $c.properties.git_provider | Should -Be $script:testGitProvider
            $c.properties.personal_access_token | Should -BeNullOrEmpty
            $c.name | Should -Be "$($script:testGitProvider)/$($script:testCredentialName)"
        }

        It 'should narrow the export to the credentials matching the filter' {
            $filterJson = @{
                git_provider = $script:testGitProvider.ToUpperInvariant()
                name         = $script:testCredentialName
            } | ConvertTo-Json -Compress
            $result = dsc resource export -r LibreDsc.Databricks/GitCredential --input $filterJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result.resources).Count | Should -Be 1
            $result.resources[0].properties.credential_id | Should -Be $script:testCredentialId
        }
    }

    Context 'Delete Operation' -Tag 'Delete' -Skip:(!$script:gitCredentialAvailable) {
        BeforeEach {
            if (-not $script:testCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }
        }

        It 'should delete the test Git credential' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/GitCredential --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the credential is gone via get' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/GitCredential --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when deleting a credential that is already gone' {
            $inputJson = @{ credential_id = $script:testCredentialId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/GitCredential --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' -Skip:(!$script:gitCredentialAvailable) {
        BeforeAll {
            $script:idempotentCredentialName = New-TestGitCredentialName
            $script:idempotentInput = @{
                git_provider          = $script:testGitProvider
                name                  = $script:idempotentCredentialName
                git_username          = $script:testGitUsername
                git_email             = $script:testGitEmail
                personal_access_token = $script:testToken
            } | ConvertTo-Json -Compress

            $created = dsc resource set -r LibreDsc.Databricks/GitCredential --input $script:idempotentInput | ConvertFrom-Json
            $script:idempotentCredentialId = $created.afterState.credential_id
        }

        It 'should be idempotent when set is called again with the same desired state' {
            if (-not $script:idempotentCredentialId) { Set-ItResult -Skipped -Because 'the credential fixture was not created' }

            $result = dsc resource set -r LibreDsc.Databricks/GitCredential --input $script:idempotentInput | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.credential_id | Should -Be $script:idempotentCredentialId
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
