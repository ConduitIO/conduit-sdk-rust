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
# Afterwards, on crates.io for each crate: add the ConduitIO GitHub team as an
# owner (cargo owner --add github:conduitio:<team> <crate>) and configure
# trusted publishing for ConduitIO/conduit-sdk-rust.
set -euo pipefail

crates=(conduit-opencdc conduit-protocol conduit-sdk-macros conduit-connector-sdk conduit-processor-sdk)
publish=false
[ "${1:-}" = "--publish" ] && publish=true

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for name in "${crates[@]}"; do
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
