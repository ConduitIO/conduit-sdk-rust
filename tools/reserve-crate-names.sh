#!/usr/bin/env bash
# Reserves the SDK's crate names on crates.io with 0.0.0 placeholders.
#
# Decided by DeVaris on 2026-12-03 (ConduitIO/conduit-sdk-rust#1). Each
# placeholder is a crate with no code: a README pointing at this repository and
# an empty library. Real releases are held until a later approval.
#
# A maintainer runs this once, with their own crates.io token:
#   cargo login            # or CARGO_REGISTRY_TOKEN=... in the environment
#   CRATES_IO_OWNER=<your crates.io login> tools/reserve-crate-names.sh            # dry run
#   CRATES_IO_OWNER=<your crates.io login> tools/reserve-crate-names.sh --publish
#
# Before anything is packaged or published, every name is classified from
# crates.io:
#   free   no such crate: it is reserved (or, without --publish, dry-run packaged);
#   ours   the crate exists and one of its owners (/api/v1/crates/<name>/owners)
#          is a ConduitIO GitHub team (github:conduitio:*) or CRATES_IO_OWNER:
#          it was reserved earlier and is skipped, so a rerun resumes;
#   taken  any other owner: the run stops; that needs a decision, not a retry.
# Any error talking to crates.io (network, non-200/404 status, bad JSON) stops
# the run before the first publish.
#
# Afterwards, on crates.io for each crate: add the ConduitIO GitHub team as an
# owner (cargo owner --add github:conduitio:<team> <crate>) and configure
# trusted publishing for ConduitIO/conduit-sdk-rust.
#
# Test hooks (tools/test-reserve-crate-names.sh): CRATES_IO_API overrides the
# API base URL and CARGO the cargo command.
set -euo pipefail
# bash 4.4+: command substitutions keep errexit. Older bash relies on the
# explicit "|| return 1" / "|| exit 1" checks below.
shopt -s inherit_errexit 2>/dev/null || true

crates=(conduit-opencdc conduit-protocol conduit-sdk-macros conduit-connector-sdk conduit-processor-sdk)
api="${CRATES_IO_API:-https://crates.io/api/v1}"
cargo="${CARGO:-cargo}"
owner="${CRATES_IO_OWNER:-}"
repo="https://github.com/ConduitIO/conduit-sdk-rust"

publish=false
case "${1:-}" in
  "") ;;
  --publish) publish=true ;;
  *) echo "usage: $0 [--publish]" >&2; exit 2 ;;
esac

# GET <url> into the file $2; prints the HTTP status. Fails on a network error.
get() {
  curl -sS -A 'conduit-sdk-rust reserve-crate-names' -o "$2" -w '%{http_code}' "$1"
}

# Prints free, ours or taken for crate $1. Returns non-zero on any error.
status_of() {
  local name="$1" tmp code
  tmp="$(mktemp)"
  code="$(get "$api/crates/$name" "$tmp")" || { rm -f "$tmp"; echo "$name: cannot reach crates.io" >&2; return 1; }
  case "$code" in
    404) rm -f "$tmp"; echo free; return 0 ;;
    200) ;;
    *) rm -f "$tmp"; echo "$name: crates.io returned HTTP $code" >&2; return 1 ;;
  esac
  code="$(get "$api/crates/$name/owners" "$tmp")" || { rm -f "$tmp"; echo "$name: cannot reach crates.io" >&2; return 1; }
  if [ "$code" != 200 ]; then
    rm -f "$tmp"; echo "$name: crates.io owners returned HTTP $code" >&2; return 1
  fi
  python3 -c '
import json, sys
owner = sys.argv[2]
try:
    users = json.load(open(sys.argv[1]))["users"]
except Exception as e:
    sys.exit(f"cannot read owners: {e}")
logins = [u.get("login", "") for u in users]
ours = any(l.lower().startswith("github:conduitio:") or (owner and l == owner) for l in logins)
print("ours" if ours else "taken")
print(" ".join(logins) or "(no owners)", file=sys.stderr)
' "$tmp" "$owner" 2> >(sed "s/^/$name owners: /" >&2) || { rm -f "$tmp"; echo "$name: cannot read the owners" >&2; return 1; }
  rm -f "$tmp"
}

# Pass 1: classify every name. Nothing is packaged or published until all of
# them are known and none is taken.
declare -a todo=()
for name in "${crates[@]}"; do
  status="$(status_of "$name")" || { echo "aborting: could not decide $name; nothing was published" >&2; exit 1; }
  case "$status" in
    free) todo+=("$name") ;;
    ours) echo "$name: already reserved by ConduitIO; skipping" ;;
    taken) echo "aborting: $name is owned by someone else on crates.io; nothing was published" >&2; exit 1 ;;
    *) echo "aborting: unexpected status '$status' for $name; nothing was published" >&2; exit 1 ;;
  esac
done
if [ "${#todo[@]}" = 0 ]; then
  echo "all names are already reserved"
  exit 0
fi

# Pass 2: build and publish (or dry-run) the free names.
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
for name in "${todo[@]}"; do
  dir="$work/$name"
  mkdir -p "$dir/src"
  cat > "$dir/Cargo.toml" <<TOML
[package]
name = "$name"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
description = "Reserved for the Conduit SDK for Rust ($repo). No code yet."
repository = "$repo"
homepage = "https://conduit.io"
readme = "README.md"
TOML
  cat > "$dir/README.md" <<MD
# $name

This name is reserved for the [Conduit SDK for Rust]($repo).
Version 0.0.0 contains no code. Do not depend on it; the first real release
will be announced in that repository.
MD
  echo '//! Reserved for the Conduit SDK for Rust. No code yet.' > "$dir/src/lib.rs"
  if $publish; then
    (cd "$dir" && "$cargo" publish --allow-dirty)
  else
    (cd "$dir" && "$cargo" publish --allow-dirty --dry-run)
  fi
done
