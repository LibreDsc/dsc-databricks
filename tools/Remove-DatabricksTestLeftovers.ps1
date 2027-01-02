<#
.SYNOPSIS
    Deletes the objects that interrupted or failed E2E suites left in a workspace.
.DESCRIPTION
    Lists every workspace object whose name matches what the New-Test*Name
    functions generate (dsc-test-<kind>-<5 digits>) and deletes them after you
    type yes. Uses DATABRICKS_HOST and DATABRICKS_TOKEN. Do not run it while a
    suite is running against the same workspace. Account-level and Unity
    Catalog objects are not covered.
#>
[CmdletBinding()]
param ()

. (Join-Path $PSScriptRoot 'Initialize-DatabricksTests.ps1')
if (-not $env:DATABRICKS_HOST -or -not $env:DATABRICKS_TOKEN) { throw 'Set DATABRICKS_HOST and DATABRICKS_TOKEN first.' }

$find = @(
  @{ Kind='notification destination'; List='/api/2.0/notification-destinations'; Items='results'; Name='display_name'; Id='id'; Delete='/api/2.0/notification-destinations/{0}' }
  @{ Kind='secret scope'; List='/api/2.0/secrets/scopes/list'; Items='scopes'; Name='name'; Id='name'; Post='/api/2.0/secrets/scopes/delete'; Key='scope' }
  @{ Kind='cluster'; List='/api/2.1/clusters/list'; Items='clusters'; Name='cluster_name'; Id='cluster_id'; Post='/api/2.1/clusters/permanent-delete'; Key='cluster_id' }
  @{ Kind='instance pool'; List='/api/2.0/instance-pools/list'; Items='instance_pools'; Name='instance_pool_name'; Id='instance_pool_id'; Post='/api/2.0/instance-pools/delete'; Key='instance_pool_id' }
  @{ Kind='SQL warehouse'; List='/api/2.0/sql/warehouses'; Items='warehouses'; Name='name'; Id='id'; Delete='/api/2.0/sql/warehouses/{0}' }
  @{ Kind='cluster policy'; List='/api/2.0/policies/clusters/list'; Items='policies'; Name='name'; Id='policy_id'; Post='/api/2.0/policies/clusters/delete'; Key='policy_id' }
  @{ Kind='init script'; List='/api/2.0/global-init-scripts'; Items='scripts'; Name='name'; Id='script_id'; Delete='/api/2.0/global-init-scripts/{0}' }
  @{ Kind='IP access list'; List='/api/2.0/ip-access-lists'; Items='ip_access_lists'; Name='label'; Id='list_id'; Delete='/api/2.0/ip-access-lists/{0}' }
  @{ Kind='repo'; List='/api/2.0/repos'; Items='repos'; Name='path'; Id='id'; Delete='/api/2.0/repos/{0}' }
  @{ Kind='group'; List='/api/2.0/preview/scim/v2/Groups?filter=displayName+sw+%22dsc-test-%22'; Items='Resources'; Name='displayName'; Id='id'; Delete='/api/2.0/preview/scim/v2/Groups/{0}' }
  @{ Kind='user'; List='/api/2.0/preview/scim/v2/Users?filter=userName+sw+%22dsc-test-%22'; Items='Resources'; Name='userName'; Id='id'; Delete='/api/2.0/preview/scim/v2/Users/{0}' }
  @{ Kind='service principal'; List='/api/2.0/preview/scim/v2/ServicePrincipals?filter=displayName+sw+%22dsc-test-%22'; Items='Resources'; Name='displayName'; Id='id'; Delete='/api/2.0/preview/scim/v2/ServicePrincipals/{0}' }
)
$left = foreach ($f in $find) {
  $token = $null
  do {
    $sep = $f.List.Contains('?') ? '&' : '?'
    try { $page = Invoke-DatabricksApi GET ($f.List + ($token ? "${sep}page_token=$([uri]::EscapeDataString($token))" : '')) }
    catch { Write-Warning "Could not list $($f.Kind)s: $($_.Exception.Message)"; break }
    foreach ($i in $page.($f.Items)) {
      if ("$($i.($f.Name))" -match '(^|/)dsc-test-[a-z-]+-\d{5}(-renamed|@example\.com)?$') {
        [pscustomobject]@{ Kind = $f.Kind; Name = $i.($f.Name); Id = $i.($f.Id); How = $f }
      }
    }
    $token = $page.next_page_token
  } while ($token)
}
$left | Format-Table Kind, Name, Id | Out-Host
if (-not $left) { 'Nothing left over.' }
elseif ((Read-Host "Permanently delete these $(@($left).Count) objects from ${env:DATABRICKS_HOST}? Type yes") -eq 'yes') {
  foreach ($o in $left) {
    try {
      if ($o.How.Post) { $null = Invoke-DatabricksApi POST $o.How.Post @{ $o.How.Key = $o.Id } }
      else { $null = Invoke-DatabricksApi DELETE ($o.How.Delete -f $o.Id) }
      "Deleted $($o.Kind) $($o.Name)"
    } catch { Write-Warning "Could not delete $($o.Kind) $($o.Name): $($_.Exception.Message)" }
  }
}
