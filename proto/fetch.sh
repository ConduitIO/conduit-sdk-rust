#!/usr/bin/env bash
# Downloads every file listed in proto/PINS from its pinned tag.
#
# The files land in proto/<owner>/<repo>/<path>, with the repository's own
# "proto/" prefix stripped so that import paths resolve the way they do upstream
# (connector/v3/source.proto imports "opencdc/v2/opencdc.proto").
set -euo pipefail

root="$(cd "$(dirname "$0")" && pwd)"
while read -r repo tag path; do
  case "$repo" in ''|'#'*) continue ;; esac
  rel="${path#proto/}"
  dest="$root/$repo/$rel"
  mkdir -p "$(dirname "$dest")"
  curl -fsSL --retry 3 "https://raw.githubusercontent.com/$repo/$tag/$path" -o "$dest"
done < "$root/PINS"
