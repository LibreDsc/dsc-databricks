[CmdletBinding()]
param (
    [Parameter()]
    [System.String]
    $ExeName = 'dsc-databricks'
)

BeforeDiscovery {
    . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')
    $script:databricksAvailable = Initialize-DatabricksTests -ExeName $ExeName
    $script:unityCatalogStorageAvailable = $script:databricksAvailable -and (Test-UnityCatalogManagedStorageAvailable)
}

Describe 'Databricks WorkspaceBinding Resource' -Tag 'Databricks', 'WorkspaceBinding', 'UnityCatalog' -Skip:(!$script:unityCatalogStorageAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        # The fixture catalog is bound to the workspace the suite runs in:
        # binding a catalog to its own workspace is harmless.
        $script:ucEnv = New-UnityCatalogTestEnvironment
        $script:workspaceId = $null
        if ($script:ucEnv)
        {
            try
            {
                $assignment = Invoke-DatabricksApi -Method GET -Path '/api/2.1/unity-catalog/current-metastore-assignment'
                $script:workspaceId = [System.Int64] $assignment.workspace_id
            }
            catch
            {
                Write-Warning "Could not determine the workspace id: $($_.Exception.Message)"
            }
        }
        $script:fixtureReady = [System.Boolean] ($script:ucEnv -and $script:workspaceId)

        # A catalog can come with its own workspace already bound. Start from
        # a known state: no binding for this workspace.
        if ($script:fixtureReady)
        {
            try
            {
                Invoke-DatabricksApi -Method PATCH -Path "/api/2.1/unity-catalog/bindings/catalog/$($script:ucEnv.CatalogName)" -Body @{
                    remove = @(@{ workspace_id = $script:workspaceId })
                } | Out-Null
            }
            catch { }
        }
    }

    AfterAll {
        if ($script:fixtureReady)
        {
            # Bind the catalog read-write again so the workspace may drop it.
            try
            {
                Invoke-DatabricksApi -Method PATCH -Path "/api/2.1/unity-catalog/bindings/catalog/$($script:ucEnv.CatalogName)" -Body @{
                    add = @(@{ workspace_id = $script:workspaceId; binding_type = 'BINDING_TYPE_READ_WRITE' })
                } | Out-Null
            }
            catch { }
        }
        Remove-UnityCatalogTestEnvironment -Environment $script:ucEnv
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/WorkspaceBinding'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.securable_type | Should -Not -BeNullOrEmpty
            $result.properties.securable_name | Should -Not -BeNullOrEmpty
            $result.properties.workspace_id | Should -Not -BeNullOrEmpty
            $result.properties.binding_type | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should require the securable and the workspace' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result.required | Should -Contain 'securable_type'
            $result.required | Should -Contain 'securable_name'
            $result.required | Should -Contain 'workspace_id'
        }

        It 'should constrain securable_type and binding_type' {
            $result = dsc resource schema -r LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result.properties.securable_type.enum | Should -Contain 'catalog'
            $result.properties.securable_type.enum | Should -Contain 'external_location'
            $result.properties.binding_type.enum | Should -Contain 'BINDING_TYPE_READ_WRITE'
            $result.properties.binding_type.enum | Should -Contain 'BINDING_TYPE_READ_ONLY'
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        BeforeEach {
            if (-not $script:fixtureReady) { Set-ItResult -Skipped -Because 'the Unity Catalog fixture was not provisioned' }
        }

        It 'should return _exist=false for a workspace that is not bound' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }

        It 'should return _exist=false for a securable that does not exist' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = 'dsc_nonexistent_catalog_000'
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'WhatIf Operation - Create' -Tag 'WhatIf' {
        BeforeEach {
            if (-not $script:fixtureReady) { Set-ItResult -Skipped -Because 'the Unity Catalog fixture was not provisioned' }
        }

        It 'should predict the binding without creating it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/WorkspaceBinding' -Properties @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.workspace_id | Should -Be $script:workspaceId
            $result.results[0].result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_WRITE'
        }

        It 'should not have created the binding' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set', 'Create' {
        BeforeEach {
            if (-not $script:fixtureReady) { Set-ItResult -Skipped -Because 'the Unity Catalog fixture was not provisioned' }
        }

        It 'should bind the workspace to the catalog' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
                binding_type   = 'BINDING_TYPE_READ_WRITE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.securable_name | Should -Be $script:ucEnv.CatalogName
            $result.afterState.workspace_id | Should -Be $script:workspaceId
            $result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_WRITE'
            $result.changedProperties | Should -Contain 'binding_type'
            $script:bindingCreated = $true
        }

        It 'should verify the binding via get' {
            if (-not $script:bindingCreated) { Set-ItResult -Skipped -Because 'the binding fixture was not created' }
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.binding_type | Should -Be 'BINDING_TYPE_READ_WRITE'
        }
    }

    Context 'Set Operation - Update' -Tag 'Set', 'Update' {
        BeforeEach {
            if (-not $script:bindingCreated) { Set-ItResult -Skipped -Because 'the binding fixture was not created' }
        }

        It 'should change the binding to read-only' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
                binding_type   = 'BINDING_TYPE_READ_ONLY'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_ONLY'
            $result.changedProperties | Should -Contain 'binding_type'
        }

        It 'should verify the update via get' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $result.actualState.binding_type | Should -Be 'BINDING_TYPE_READ_ONLY'
        }

        It 'should keep the binding type when none is given' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_ONLY'
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        BeforeEach {
            if (-not $script:fixtureReady) { Set-ItResult -Skipped -Because 'the Unity Catalog fixture was not provisioned' }
        }

        It 'should report inDesiredState=true for an absent binding declared with _exist=false' {
            # Nothing is bound to a catalog that does not exist.
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = New-TestCatalogName
                workspace_id   = $script:workspaceId
                _exist         = $false
            } | ConvertTo-Json -Compress

            $result = dsc resource test -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $result.inDesiredState | Should -Be $true
            $result.differingProperties | Should -BeNullOrEmpty
        }
    }

    Context 'WhatIf Operation - Update' -Tag 'WhatIf' {
        BeforeEach {
            if (-not $script:bindingCreated) { Set-ItResult -Skipped -Because 'the binding fixture was not created' }
        }

        It 'should predict a binding type change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/WorkspaceBinding' -Properties @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
                binding_type   = 'BINDING_TYPE_READ_WRITE'
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_WRITE'
        }

        It 'should not have changed the real binding type' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $get.actualState.binding_type | Should -Be 'BINDING_TYPE_READ_ONLY'
        }

        It 'should predict removing the binding without removing it' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            $result._metadata.whatIf[0] | Should -Match ([regex]::Escape($script:ucEnv.CatalogName))
        }

        It 'should not have removed the binding' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        BeforeEach {
            if (-not $script:bindingCreated) { Set-ItResult -Skipped -Because 'the binding fixture was not created' }
        }

        It 'should export bindings including the test binding' {
            $result = dsc resource export -r LibreDsc.Databricks/WorkspaceBinding | ConvertFrom-Json
            $result.resources | Should -Not -BeNullOrEmpty

            $b = $result.resources | Where-Object {
                $_.properties.securable_type -eq 'catalog' -and
                $_.properties.securable_name -eq $script:ucEnv.CatalogName -and
                $_.properties.workspace_id -eq $script:workspaceId
            }
            $b | Should -Not -BeNullOrEmpty
            $b.properties._exist | Should -Be $true
            $b.properties.binding_type | Should -Be 'BINDING_TYPE_READ_ONLY'
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        BeforeEach {
            if (-not $script:bindingCreated) { Set-ItResult -Skipped -Because 'the binding fixture was not created' }
        }

        It 'should remove the binding' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the binding is gone via get' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should succeed when the binding is already gone' {
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
            } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            if (-not $script:fixtureReady) { return }
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
                binding_type   = 'BINDING_TYPE_READ_WRITE'
            } | ConvertTo-Json -Compress
            dsc resource set -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | Out-Null
            $script:idempotentBindingCreated = ($LASTEXITCODE -eq 0)
        }

        It 'should be idempotent when set is called again with the same desired state' {
            if (-not $script:idempotentBindingCreated) { Set-ItResult -Skipped -Because 'the idempotency binding fixture was not created' }
            $inputJson = @{
                securable_type = 'catalog'
                securable_name = $script:ucEnv.CatalogName
                workspace_id   = $script:workspaceId
                binding_type   = 'BINDING_TYPE_READ_WRITE'
            } | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/WorkspaceBinding --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.binding_type | Should -Be 'BINDING_TYPE_READ_WRITE'
            $result.changedProperties | Should -BeNullOrEmpty
        }
    }
}
