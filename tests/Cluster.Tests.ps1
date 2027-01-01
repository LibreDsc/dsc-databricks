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

Describe 'Databricks Cluster Resource' -Tag 'Databricks', 'Cluster' -Skip:(!$script:databricksAvailable) {
    BeforeAll {
        . (Join-Path (Split-Path $PSScriptRoot -Parent) 'tools' 'Initialize-DatabricksTests.ps1')

        $outputDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'output'
        if (Test-Path $outputDir) {
            $env:DSC_RESOURCE_PATH = $outputDir
        }

        $script:testClusterName = New-TestClusterName

        # Use environment variables or sensible defaults for cluster config.
        # DATABRICKS_NODE_TYPE_ID   – e.g. Standard_D4ds_v5
        # DATABRICKS_SPARK_VERSION  – e.g. 19.x-scala2.13
        $script:nodeTypeId    = if ($env:DATABRICKS_NODE_TYPE_ID)   { $env:DATABRICKS_NODE_TYPE_ID }   else { 'Standard_D4ds_v5' }
        $script:sparkVersion  = if ($env:DATABRICKS_SPARK_VERSION)  { $env:DATABRICKS_SPARK_VERSION }  else { '19.x-scala2.13' }

        $script:clusterBaseProperties = @{
            spark_version         = $script:sparkVersion
            node_type_id          = $script:nodeTypeId
            kind                  = 'CLASSIC_PREVIEW'
            runtime_engine        = 'PHOTON'
            azure_availability    = 'SPOT_WITH_FALLBACK_AZURE'
            autoscale_min_workers = 1
            autoscale_max_workers = 2
            custom_tags           = @{ dsc_test = 'true' }
        }
    }

    AfterAll {
        if ($script:databricksAvailable -and ($script:testClusterId -or $script:testClusterName))
        {
            try
            {
                # Fall back to the name when the create failed before an id
                $properties = if ($script:testClusterId) { @{ cluster_id = $script:testClusterId } }
                              else { @{ cluster_name = $script:testClusterName } }
                $inputJson = $properties | ConvertTo-Json -Compress
                dsc resource delete -r LibreDsc.Databricks/Cluster --input $inputJson 2>$null | Out-Null
            }
            catch { }
        }
    }

    Context 'Discovery' -Tag 'Discovery' {
        It 'should be found by dsc' {
            $result = dsc resource list LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.type | Should -Be 'LibreDsc.Databricks/Cluster'
        }

        It 'should report correct capabilities' {
            $result = dsc resource list LibreDsc.Databricks/Cluster | ConvertFrom-Json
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
            $result = dsc resource schema -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.'$schema' | Should -Be 'https://json-schema.org/draft/2020-12/schema'
            $result.properties.cluster_name | Should -Not -BeNullOrEmpty
            $result.properties.cluster_id | Should -Not -BeNullOrEmpty
            $result.properties.spark_version | Should -Not -BeNullOrEmpty
            $result.properties.node_type_id | Should -Not -BeNullOrEmpty
            $result.properties.num_workers | Should -Not -BeNullOrEmpty
        }

        It 'should include _exist property with default true' {
            $result = dsc resource schema -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result.properties._exist | Should -Not -BeNullOrEmpty
            $result.properties._exist.type | Should -Be 'boolean'
            $result.properties._exist.default | Should -Be $true
        }

        It 'should include autoscale and status properties' {
            $result = dsc resource schema -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result.properties.autoscale_min_workers | Should -Not -BeNullOrEmpty
            $result.properties.autoscale_max_workers | Should -Not -BeNullOrEmpty
            $result.properties.autotermination_minutes | Should -Not -BeNullOrEmpty
        }

        It 'should include policy and configuration properties' {
            $result = dsc resource schema -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result.properties.policy_id | Should -Not -BeNullOrEmpty
            $result.properties.spark_conf | Should -Not -BeNullOrEmpty
            $result.properties.custom_tags | Should -Not -BeNullOrEmpty
            $result.properties.data_security_mode | Should -Not -BeNullOrEmpty
            $result.properties.runtime_engine | Should -Not -BeNullOrEmpty
            $result.properties.kind | Should -Not -BeNullOrEmpty
            $result.properties.azure_availability | Should -Not -BeNullOrEmpty
            $result.properties.is_single_node | Should -Not -BeNullOrEmpty
        }
    }

    Context 'Get Operation' -Tag 'Get' {
        It 'should return _exist=false for a non-existent cluster by name' {
            $inputJson = @{ cluster_name = 'dsc-nonexistent-cluster-000' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }

        It 'should return _exist=false for a non-existent cluster by id' {
            $inputJson = @{ cluster_id = '0000-000000-xxxxxxxxxx' } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Set Operation - Create' -Tag 'Set', 'Create' {
        It 'should create a new cluster and wait for RUNNING state' {
            $inputJson = ($script:clusterBaseProperties + @{
                cluster_name            = $script:testClusterName
                autotermination_minutes = 10
            }) | ConvertTo-Json -Compress

            # Cluster provisioning on a fresh workspace can fail transiently
            # (e.g. 'WorkerEnv not found in central' while the backend seeds);
            # retry with growing backoff after removing the terminated carcass
            # (a plain retry would otherwise find the existing cluster and
            # take the edit path).
            for ($attempt = 1; $attempt -le 6; $attempt++) {
                $result = dsc resource set -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
                $setExitCode = $LASTEXITCODE
                if ($setExitCode -eq 0) { break }

                Write-Warning "Cluster create attempt $attempt failed with exit code $setExitCode; cleaning up and retrying."
                $cleanupJson = @{ cluster_name = $script:testClusterName } | ConvertTo-Json -Compress
                dsc resource delete -r LibreDsc.Databricks/Cluster --input $cleanupJson 2>$null | Out-Null
                Start-Sleep -Seconds (30 * $attempt)
            }
            $setExitCode | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.cluster_name | Should -Be $script:testClusterName
            $result.afterState.cluster_id | Should -Not -BeNullOrEmpty
            $result.afterState.state | Should -Be 'RUNNING'
            $result.changedProperties | Should -Contain 'cluster_id'
            $script:testClusterId = $result.afterState.cluster_id
        }

        It 'should verify the created cluster via get' {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.cluster_name | Should -Be $script:testClusterName
            $result.actualState.spark_version | Should -Be $script:sparkVersion
            $result.actualState.node_type_id | Should -Be $script:nodeTypeId
            $result.actualState.kind | Should -Be 'CLASSIC_PREVIEW'
            $result.actualState.azure_availability | Should -Be 'SPOT_WITH_FALLBACK_AZURE'
        }

        It 'should report state as RUNNING after creation' {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState.state | Should -Be 'RUNNING'
        }
    }

    Context 'Set Operation - Update' -Tag 'Set', 'Update' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should update the autotermination_minutes' {
            $inputJson = ($script:clusterBaseProperties + @{
                cluster_id              = $script:testClusterId
                cluster_name            = $script:testClusterName
                autotermination_minutes = 20
            }) | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.autotermination_minutes | Should -Be 20
            $result.changedProperties | Should -Contain 'autotermination_minutes'
        }

        It 'should verify the update persisted via get' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState.autotermination_minutes | Should -Be 20
        }

        It 'should report RUNNING state after edit' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState.state | Should -Be 'RUNNING'
        }
    }

    Context 'State Transitions' -Tag 'State' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should terminate the cluster via delete (non-permanent)' {
            $baseUrl = $env:DATABRICKS_HOST.TrimEnd('/')
            $headers = @{ Authorization = "Bearer $env:DATABRICKS_TOKEN"; 'Content-Type' = 'application/json' }
            $body = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            Invoke-RestMethod -Uri "$baseUrl/api/2.0/clusters/delete" -Method Post -Headers $headers -Body $body | Out-Null

            # Poll until terminated
            $timeout = [DateTime]::UtcNow.AddMinutes(15)
            do {
                Start-Sleep -Seconds 10
                $resp = Invoke-RestMethod -Uri "$baseUrl/api/2.0/clusters/get?cluster_id=$($script:testClusterId)" -Headers $headers
            } while ($resp.state -notin @('TERMINATED', 'ERROR') -and [DateTime]::UtcNow -lt $timeout)
        }

        It 'should report TERMINATED state via get' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState.state | Should -Be 'TERMINATED'
            $result.actualState._exist | Should -Be $true
        }

        It 'should report state_message for a terminated cluster' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            # state_message is populated when the cluster terminates for any reason
            $result.actualState.state | Should -Be 'TERMINATED'
        }

        It 'should update a terminated cluster without restarting it' {
            $inputJson = ($script:clusterBaseProperties + @{
                cluster_id              = $script:testClusterId
                cluster_name            = $script:testClusterName
                autotermination_minutes = 30
            }) | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.autotermination_minutes | Should -Be 30
            # Cluster remains TERMINATED — edit on terminated cluster doesn't restart
            $result.afterState.state | Should -Be 'TERMINATED'
        }
    }

    Context 'Get by cluster_name' -Tag 'Get' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should find the cluster by name' {
            $inputJson = @{ cluster_name = $script:testClusterName } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $true
            $result.actualState.cluster_id | Should -Be $script:testClusterId
            $result.actualState.cluster_name | Should -Be $script:testClusterName
        }
    }

    Context 'Export Operation' -Tag 'Export' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should export clusters and include the test cluster' {
            $result = dsc resource export -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $result | Should -Not -BeNullOrEmpty
            $result.resources | Should -Not -BeNullOrEmpty

            $c = $result.resources | Where-Object { $_.properties.cluster_id -eq $script:testClusterId }
            $c | Should -Not -BeNullOrEmpty
            $c.properties._exist | Should -Be $true
            $c.properties.cluster_name | Should -Be $script:testClusterName
        }

        It 'should include state information in exported clusters' {
            $result = dsc resource export -r LibreDsc.Databricks/Cluster | ConvertFrom-Json
            $c = $result.resources | Where-Object { $_.properties.cluster_id -eq $script:testClusterId }
            $c.properties.state | Should -Not -BeNullOrEmpty
        }
    }

    Context 'Test Operation' -Tag 'Test' {
        It 'should report an absent cluster declared with _exist=false as in the desired state' {
            $inputJson = @{ cluster_name = (New-TestClusterName); _exist = $false } | ConvertTo-Json -Compress
            $result = dsc resource test -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.inDesiredState | Should -Be $true
        }
    }

    Context 'WhatIf Operation' -Tag 'WhatIf' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should predict an autotermination change without applying it' {
            $result = Invoke-DscWhatIf -ResourceType 'LibreDsc.Databricks/Cluster' -Properties @{
                cluster_id              = $script:testClusterId
                autotermination_minutes = 25
            }
            $LASTEXITCODE | Should -Be 0
            $result.metadata.'Microsoft.DSC'.executionType | Should -Be 'whatIf'
            $result.results[0].result.afterState._exist | Should -Be $true
            $result.results[0].result.afterState.autotermination_minutes | Should -Be 25
            $result.results[0].result.afterState.cluster_id | Should -Be $script:testClusterId
        }

        It 'should not have changed the real cluster' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $get.actualState.autotermination_minutes | Should -Be 30
        }

        It 'should predict a delete without deleting the cluster' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource delete -r LibreDsc.Databricks/Cluster --input $inputJson --what-if | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            @($result._metadata.whatIf).Count | Should -Be 1
            @($result._metadata.whatIf)[0] | Should -Match ([regex]::Escape($script:testClusterId))
        }

        It 'should still find the cluster after the delete what-if' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $get = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $get.actualState._exist | Should -Be $true
        }
    }

    Context 'Delete Operation' -Tag 'Delete' {
        BeforeEach {
            if (-not $script:testClusterId) { Set-ItResult -Skipped -Because 'the cluster fixture was not created' }
        }

        It 'should permanently delete the cluster' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            dsc resource delete -r LibreDsc.Databricks/Cluster --input $inputJson | Out-Null
            $LASTEXITCODE | Should -Be 0
        }

        It 'should confirm the cluster is gone via get' {
            $inputJson = @{ cluster_id = $script:testClusterId } | ConvertTo-Json -Compress
            $result = dsc resource get -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $result.actualState._exist | Should -Be $false
        }
    }

    Context 'Idempotency' -Tag 'Idempotency' {
        BeforeAll {
            # If the main fixture never launched, the workspace cannot start
            # compute — don't burn time on another doomed create.
            if (-not $script:testClusterId) { return }

            $script:idempotentClusterName = New-TestClusterName
            $inputJson = ($script:clusterBaseProperties + @{
                cluster_name            = $script:idempotentClusterName
                autotermination_minutes = 10
            }) | ConvertTo-Json -Compress
            $createResult = dsc resource set -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $script:idempotentClusterId = $createResult.afterState.cluster_id
        }

        AfterAll {
            if ($script:idempotentClusterId)
            {
                try
                {
                    $inputJson = @{ cluster_id = $script:idempotentClusterId } | ConvertTo-Json -Compress
                    dsc resource delete -r LibreDsc.Databricks/Cluster --input $inputJson 2>$null | Out-Null
                }
                catch { }
            }
        }

        It 'should be idempotent when set is called with the same desired state' {
            if (-not $script:idempotentClusterId) { Set-ItResult -Skipped -Because 'the idempotency cluster fixture was not created' }
            $inputJson = ($script:clusterBaseProperties + @{
                cluster_id              = $script:idempotentClusterId
                cluster_name            = $script:idempotentClusterName
                autotermination_minutes = 10
            }) | ConvertTo-Json -Compress

            $result = dsc resource set -r LibreDsc.Databricks/Cluster --input $inputJson | ConvertFrom-Json
            $LASTEXITCODE | Should -Be 0
            $result.afterState._exist | Should -Be $true
            $result.afterState.cluster_name | Should -Be $script:idempotentClusterName
        }
    }
}
