#!/usr/bin/env bash
# Reserves the SDK's crate names on crates.io with 0.0.0 placeholders.
#
# Decided by DeVaris on 2026-12-03 (ConduitIO/conduit-sdk-rust#1). Each
# placeholder is a crate with no code: a README pointing at this repository and
# an empty library. Real releases are held until a later approval.
#
# A maintainer runs this once, with their own crates.io token:
#   cargo login            # or CARGO_REGISTRY_TOKEN=... in the environment
#   tools/reserve-crate-names.sh            # dry run: package and verify only
#   tools/reserve-crate-names.sh --publish  # publish the five placeholders
#
# Rerunning is safe: names already reserved by this script are skipped, and a
# name held by any other crate stops the run.
#
# Afterwards, on crates.io for each crate: add the ConduitIO GitHub team as an
# owner (cargo owner --add github:conduitio:<team> <crate>) and configure
# trusted publishing for ConduitIO/conduit-sdk-rust.
set -euo pipefail

crates=(conduit-opencdc conduit-protocol conduit-sdk-macros conduit-connector-sdk conduit-processor-sdk)
publish=false
[ "${1:-}" = "--publish" ] && publish=true

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

repo="https://github.com/ConduitIO/conduit-sdk-rust"

# Prints "free", "ours" (already reserved by this script: a 0.0.0 with this
# repository) or "taken" (anything else). crates.io requires a User-Agent.
status_of() {
  local body code
  body="$(curl -sS -A 'conduit-sdk-rust reserve-crate-names' -w '\n%{http_code}' \
    "https://crates.io/api/v1/crates/$1")"
  code="${body##*$'\n'}"
  body="${body%$'\n'*}"
  case "$code" in
    404) echo free ;;
    200) printf '%s' "$body" | python3 -c '
import json, sys
d = json.load(sys.stdin)
versions = [v["num"] for v in d.get("versions", [])]
ours = d["crate"].get("repository") == sys.argv[1] and versions == ["0.0.0"]
print("ours" if ours else "taken")' "$repo" ;;
    *) echo "crates.io returned HTTP $code for $1" >&2; exit 1 ;;
  esac
}

for name in "${crates[@]}"; do
  # Resume: skip a name this script already reserved; stop on a name someone
  # else holds, which needs a decision, not a retry.
  case "$(status_of "$name")" in
    ours) echo "$name: already reserved (0.0.0, $repo); skipping"; continue ;;
    taken) echo "$name: taken on crates.io by another crate; stopping" >&2; exit 1 ;;
    free) ;;
  esac
  dir="$work/$name"
  mkdir -p "$dir/src"
  cat > "$dir/Cargo.toml" <<TOML
[package]
name = "$name"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
description = "Reserved for the Conduit SDK for Rust (https://github.com/ConduitIO/conduit-sdk-rust). No code yet."
repository = "https://github.com/ConduitIO/conduit-sdk-rust"
homepage = "https://conduit.io"
readme = "README.md"
TOML
  cat > "$dir/README.md" <<MD
# $name

This name is reserved for the [Conduit SDK for Rust](https://github.com/ConduitIO/conduit-sdk-rust).
Version 0.0.0 contains no code. Do not depend on it; the first real release
will be announced in that repository.
MD
  echo '//! Reserved for the Conduit SDK for Rust. No code yet.' > "$dir/src/lib.rs"
  if $publish; then
    (cd "$dir" && cargo publish --allow-dirty)
  else
    (cd "$dir" && cargo publish --allow-dirty --dry-run)
  fi
done
