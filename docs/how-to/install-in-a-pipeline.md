# How to install dsc-databricks in a CI/CD pipeline

A hosted build agent starts clean, so each run installs the DSC engine and
`dsc-databricks`, and generates the resource manifests. The examples below do
that with PowerShell on a Linux agent, then preview a configuration document
named `databricks.dsc.yaml` in the root of your repository.

`Install-DscExe` from the [PSDSC][06] module installs the engine.

All versions are pinned, so a new release never changes your pipeline
unannounced. The checksum published with the release verifies the
`dsc-databricks` download.

!!! warning "Version 0.9.0 needs DSC 3.4.0-preview.5 or later"

    Older engines, including 3.3.0, skip the manifests of `dsc-databricks`
    0.9.0 without an error, and then list no Databricks resources. Later
    releases of `dsc-databricks` work with DSC 3.2 and later.

## Store the credentials

Create an OAuth secret for a Databricks service principal that has access to
the workspace. Then store these values:

| Name                       | Value                                     |
| -------------------------- | ----------------------------------------- |
| `DATABRICKS_HOST`          | The URL of the workspace.                 |
| `DATABRICKS_CLIENT_ID`     | The application ID of the principal.      |
| `DATABRICKS_CLIENT_SECRET` | The OAuth secret. Always store it masked. |

- **GitHub Actions:** add them as [repository secrets][01].
- **Azure DevOps:** add them to a [variable group][02] named `databricks`, and
  mark `DATABRICKS_CLIENT_SECRET` as secret.

## Add the pipeline

=== "GitHub Actions"

    Save this as `.github/workflows/databricks.yml`:

    ```yaml
    name: Databricks configuration

    on:
      push:
        branches: [main]
      pull_request:

    permissions:
      contents: read

    env:
      DSC_VERSION: 3.4.0-preview.5
      DSC_DATABRICKS_VERSION: 0.9.0

    jobs:
      preview:
        runs-on: ubuntu-latest
        steps:
          - uses: actions/checkout@v4

          - name: Install DSC and dsc-databricks
            shell: pwsh
            env:
              GITHUB_TOKEN: ${{ github.token }}
            run: |
              Install-PSResource -Name PSDSC -Version 1.3.1 -Repository PSGallery -TrustRepository
              $token = ConvertTo-SecureString $env:GITHUB_TOKEN -AsPlainText -Force
              Install-DscExe -Version $env:DSC_VERSION -Token $token

              $tools = Join-Path $env:RUNNER_TEMP 'dsc-databricks'
              $null = New-Item -ItemType Directory -Path $tools -Force

              $version = $env:DSC_DATABRICKS_VERSION
              $release = "https://github.com/LibreDsc/dsc-databricks/releases/download/v$version"
              $archive = "dsc_databricks_${version}_linux_amd64.tar.gz"
              $checksums = "dsc_databricks_${version}_SHA256SUMS"
              foreach ($file in $archive, $checksums) {
                  Invoke-WebRequest -Uri "$release/$file" -OutFile "$tools/$file"
              }

              $expected = (Select-String -Path "$tools/$checksums" -Pattern $archive -SimpleMatch).Line.Split(' ')[0]
              if ((Get-FileHash -Path "$tools/$archive" -Algorithm SHA256).Hash -ne $expected) {
                  throw "The checksum of $archive does not match."
              }

              tar -xzf "$tools/$archive" -C $tools
              & "$tools/dsc-databricks" manifest --out-dir $tools
              $tools >> $env:GITHUB_PATH

          - name: Check that DSC finds the resources
            shell: pwsh
            run: |
              $resources = dsc resource list 'LibreDsc.Databricks/*' | ConvertFrom-Json
              if (-not $resources) { throw 'DSC found no Databricks resources.' }
              $resources.type

          - name: Preview the configuration
            shell: pwsh
            run: dsc config set -w -f databricks.dsc.yaml
            env:
              DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
              DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_CLIENT_ID }}
              DATABRICKS_CLIENT_SECRET: ${{ secrets.DATABRICKS_CLIENT_SECRET }}
    ```

=== "Azure DevOps"

    Save this as `azure-pipelines.yml`:

    ```yaml
    trigger:
      - main

    pool:
      vmImage: ubuntu-latest

    variables:
      - group: databricks
      - name: DSC_VERSION
        value: 3.4.0-preview.5
      - name: DSC_DATABRICKS_VERSION
        value: 0.9.0

    steps:
      - checkout: self

      - pwsh: |
          Install-PSResource -Name PSDSC -Version 1.3.1 -Repository PSGallery -TrustRepository
          Install-DscExe -Version $env:DSC_VERSION

          $tools = Join-Path $env:AGENT_TEMPDIRECTORY 'dsc-databricks'
          $null = New-Item -ItemType Directory -Path $tools -Force

          $version = $env:DSC_DATABRICKS_VERSION
          $release = "https://github.com/LibreDsc/dsc-databricks/releases/download/v$version"
          $archive = "dsc_databricks_${version}_linux_amd64.tar.gz"
          $checksums = "dsc_databricks_${version}_SHA256SUMS"
          foreach ($file in $archive, $checksums) {
              Invoke-WebRequest -Uri "$release/$file" -OutFile "$tools/$file"
          }

          $expected = (Select-String -Path "$tools/$checksums" -Pattern $archive -SimpleMatch).Line.Split(' ')[0]
          if ((Get-FileHash -Path "$tools/$archive" -Algorithm SHA256).Hash -ne $expected) {
              throw "The checksum of $archive does not match."
          }

          tar -xzf "$tools/$archive" -C $tools
          & "$tools/dsc-databricks" manifest --out-dir $tools
          Write-Host "##vso[task.prependpath]$tools"
        displayName: Install DSC and dsc-databricks

      - pwsh: |
          $resources = dsc resource list 'LibreDsc.Databricks/*' | ConvertFrom-Json
          if (-not $resources) { throw 'DSC found no Databricks resources.' }
          $resources.type
        displayName: Check that DSC finds the resources

      - pwsh: dsc config set -w -f databricks.dsc.yaml
        displayName: Preview the configuration
        env:
          DATABRICKS_HOST: $(DATABRICKS_HOST)
          DATABRICKS_CLIENT_ID: $(DATABRICKS_CLIENT_ID)
          DATABRICKS_CLIENT_SECRET: $(DATABRICKS_CLIENT_SECRET)
    ```

    Azure DevOps does not pass secret variables to a script by itself, so the
    `env` block of the last step is required.

    `Install-DscExe` calls the GitHub API, which limits anonymous requests per
    IP address. If the step fails on that limit, pass a GitHub token with the
    `-Token` parameter.

The engine finds the manifests because the folder that holds them is on
`PATH`. You do not need `DSC_RESOURCE_PATH`.

## Apply the configuration

The last step only predicts changes: `-w` runs the configuration in what-if
mode. To apply it, run the same command without `-w`, in a step or job that
only runs for your main branch:

```powershell
dsc config set -f databricks.dsc.yaml
```

## Choose the agent

The examples run on an x64 Linux agent. On an ARM64 Linux agent, change two
things:

- Install a PSDSC version later than 1.3.1. `Install-DscExe` then picks the
  ARM64 engine by itself, while version 1.3.1 always installs the x64 one.
- Replace `linux_amd64` with `linux_arm64` in the name of the
  `dsc-databricks` archive.

## Related

- [Installation][03]
- [How to preview changes with what-if][04]
- [Exit codes][05]

<!-- Link references -->
[01]: https://docs.github.com/actions/security-for-github-actions/security-guides/using-secrets-in-github-actions
[02]: https://learn.microsoft.com/azure/devops/pipelines/library/variable-groups
[03]: ../getting-started/index.md
[04]: preview-changes-with-what-if.md
[05]: ../reference/exit-codes.md
[06]: https://www.powershellgallery.com/packages/PSDSC
