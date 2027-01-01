# NEXT CHANGELOG

## Release v0.10.0

### Notable Changes

- On macOS and Linux, `dsc-databricks` can be installed with Homebrew: `brew install LibreDsc/dsc/dsc-databricks`. The formula also installs the resource manifests, and every release updates it.
- The reference documentation links to the official DSC command line reference instead of showing `dsc` commands in code blocks.
- The documentation site is built with Zensical instead of Material for MkDocs, with a new look, resources grouped by area in the navigation, and the operations of each resource at the top of its page.
- The home page of the documentation site is redesigned, with an animation of settings that drift in and settle into their declared state.
- The documentation now highlights drift and desired state, groups resources in tinted cards, and offers copyable examples and color-coded operation badges.
- The documentation uses a database with a checkmark as its logo and browser tab icon.
- A new how-to guide shows how to install `dsc-databricks` in GitHub Actions and Azure DevOps pipelines.
- Six diagrams explain manifest discovery, repeated sets, secret dependencies, what-if results, managed storage and `_exist`.

### Bug Fixes

- The resources work again with DSC 3.2, 3.3 and the first 3.4 previews. The manifests of v0.9.0 had an `author` field that engines before 3.4.0-preview.5 reject, so those engines listed no Databricks resources.
- The home page of the documentation site now lists every resource. Twelve resources added in recent releases were missing from the grid.

### Dependency Updates
