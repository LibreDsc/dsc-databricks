#!/usr/bin/env bash
# Renders the Homebrew formula for a release to stdout.
#
# Usage: render-formula.sh <version> <SHA256SUMS file>
set -euo pipefail

version="${1:?version is required, without the leading v}"
sums="${2:?path to the SHA256SUMS file is required}"
template="$(dirname "${BASH_SOURCE[0]}")/dsc-databricks.rb.tmpl"

args=(-e "s/@VERSION@/${version}/g")
for platform in darwin_arm64 darwin_amd64 linux_arm64 linux_amd64; do
  archive="dsc_databricks_${version}_${platform}.tar.gz"
  sha="$(awk -v name="$archive" '$2 == name { print $1 }' "$sums")"
  if [[ ! "$sha" =~ ^[0-9a-f]{64}$ ]]; then
    echo "No valid checksum for ${archive} in ${sums}" >&2
    exit 1
  fi
  args+=(-e "s/@SHA256_${platform^^}@/${sha}/")
done

sed "${args[@]}" "$template"
