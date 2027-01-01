# How to install dsc-databricks in a CI/CD pipeline

A hosted build agent starts clean, so each run installs the DSC engine and
`dsc-databricks`, and generates the resource manifests. The examples below do
that on a Linux agent, then preview a configuration document named
`databricks.dsc.yaml` in the root of your repository.

Both versions are pinned, so a new release never changes your pipeline
unannounced. The checksum published with the release verifies the
`dsc-databricks` download.

!!! warning "Use engine version 3.4.0-preview.5 or later"

    Older engines, including 3.3.0, skip the manifests of `dsc-databricks`
    0.9.0 without an error, and then list no Databricks resources.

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
            shell: bash
            run: |
              tools="$RUNNER_TEMP/dsc"
              mkdir -p "$tools"
              cd "$tools"

              engine="DSC-${DSC_VERSION}-x86_64-linux.tar.gz"
              curl -fsSLO "https://github.com/PowerShell/DSC/releases/download/v${DSC_VERSION}/${engine}"
              tar -xzf "$engine"

              release="https://github.com/LibreDsc/dsc-databricks/releases/download/v${DSC_DATABRICKS_VERSION}"
              archive="dsc_databricks_${DSC_DATABRICKS_VERSION}_linux_amd64.tar.gz"
              checksums="dsc_databricks_${DSC_DATABRICKS_VERSION}_SHA256SUMS"
              curl -fsSLO "${release}/${archive}"
              curl -fsSLO "${release}/${checksums}"
              sha256sum --check --ignore-missing "$checksums"
              tar -xzf "$archive"

              ./dsc-databricks manifest --out-dir .
              echo "$tools" >> "$GITHUB_PATH"

          - name: Check that DSC finds the resources
            shell: bash
            run: dsc resource list 'LibreDsc.Databricks/*' | grep 'LibreDsc.Databricks/'

          - name: Preview the configuration
            shell: bash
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

      - bash: |
          set -euo pipefail
          tools="$AGENT_TEMPDIRECTORY/dsc"
          mkdir -p "$tools"
          cd "$tools"

          engine="DSC-${DSC_VERSION}-x86_64-linux.tar.gz"
          curl -fsSLO "https://github.com/PowerShell/DSC/releases/download/v${DSC_VERSION}/${engine}"
          tar -xzf "$engine"

          release="https://github.com/LibreDsc/dsc-databricks/releases/download/v${DSC_DATABRICKS_VERSION}"
          archive="dsc_databricks_${DSC_DATABRICKS_VERSION}_linux_amd64.tar.gz"
          checksums="dsc_databricks_${DSC_DATABRICKS_VERSION}_SHA256SUMS"
          curl -fsSLO "${release}/${archive}"
          curl -fsSLO "${release}/${checksums}"
          sha256sum --check --ignore-missing "$checksums"
          tar -xzf "$archive"

          ./dsc-databricks manifest --out-dir .
          echo "##vso[task.prependpath]$tools"
        displayName: Install DSC and dsc-databricks

      - bash: dsc resource list 'LibreDsc.Databricks/*' | grep 'LibreDsc.Databricks/'
        displayName: Check that DSC finds the resources

      - bash: dsc config set -w -f databricks.dsc.yaml
        displayName: Preview the configuration
        env:
          DATABRICKS_HOST: $(DATABRICKS_HOST)
          DATABRICKS_CLIENT_ID: $(DATABRICKS_CLIENT_ID)
          DATABRICKS_CLIENT_SECRET: $(DATABRICKS_CLIENT_SECRET)
    ```

    Azure DevOps does not pass secret variables to a script by itself, so the
    `env` block of the last step is required.

The engine finds the manifests because the folder that holds them is on
`PATH`. You do not need `DSC_RESOURCE_PATH`.

## Apply the configuration

The last step only predicts changes: `-w` runs the configuration in what-if
mode. To apply it, run the same command without `-w`, in a step or job that
only runs for your main branch:

```bash
dsc config set -f databricks.dsc.yaml
```

## Use another agent

On an ARM64 Linux agent, replace `x86_64` with `aarch64` in the name of the
engine archive, and `amd64` with `arm64` in the name of the `dsc-databricks`
archive. For Windows and macOS, take the archive names from the releases of
[DSC][03] and [dsc-databricks][04].

## Related

- [Installation][05]
- [How to preview changes with what-if][06]
- [Exit codes][07]

<!-- Link references -->
[01]: https://docs.github.com/actions/security-for-github-actions/security-guides/using-secrets-in-github-actions
[02]: https://learn.microsoft.com/azure/devops/pipelines/library/variable-groups
[03]: https://github.com/PowerShell/DSC/releases
[04]: https://github.com/LibreDsc/dsc-databricks/releases
[05]: ../getting-started/index.md
[06]: preview-changes-with-what-if.md
[07]: ../reference/exit-codes.md
