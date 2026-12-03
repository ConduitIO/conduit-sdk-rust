#!/usr/bin/env bash
# Fails unless acceptance/SUITE pins the expected acceptance suite revision and
# the conduit-connector-sdk tag that carries it.
#
#   acceptance/check-suite-pin.sh <expected revision> <expected sdk tag>
#
# The expected values are passed by CI (.github/workflows/ci.yml), so moving
# the pin means editing both SUITE and the workflow, in one reviewed PR. The
# script also reads AcceptanceSuiteV2Revision from acceptance_v2.go at the
# pinned tag and fails if the tag does not carry the pinned revision.
set -euo pipefail

want_rev="${1:?expected revision, e.g. 2.0.0}"
want_tag="${2:?expected conduit-connector-sdk tag, e.g. v0.16.0}"
file="$(cd "$(dirname "$0")" && pwd)/SUITE"

# value <key>: the value of the one "<key>=<value>" line. A missing line, a
# reformatted one ("key = value") or a duplicate fails with a reason.
value() {
  local lines n
  lines="$(grep -E "^[[:space:]]*$1[[:space:]]*=" "$file" || true)"
  n="$(printf '%s' "$lines" | grep -c . || true)"
  if [ "$n" = 0 ]; then
    echo "acceptance/SUITE: no '$1=' line" >&2; return 1
  fi
  if [ "$n" != 1 ]; then
    echo "acceptance/SUITE: $n '$1' lines, expected exactly one" >&2; return 1
  fi
  if ! printf '%s\n' "$lines" | grep -qE "^$1=[^[:space:]]+\$"; then
    echo "acceptance/SUITE: '$lines' is not in the form $1=<value> (no spaces)" >&2; return 1
  fi
  printf '%s\n' "${lines#*=}"
}
[ -f "$file" ] || { echo "acceptance/SUITE is missing" >&2; exit 1; }
rev="$(value revision)" || exit 1
tag="$(value conduit-connector-sdk)" || exit 1

fail=0
if [ "$rev" != "$want_rev" ]; then
  echo "acceptance/SUITE: revision=$rev, expected $want_rev" >&2; fail=1
fi
if [ "$tag" != "$want_tag" ]; then
  echo "acceptance/SUITE: conduit-connector-sdk=$tag, expected $want_tag" >&2; fail=1
fi
[ "$fail" = 0 ] || exit 1

src="$(curl -fsSL --retry 3 "https://raw.githubusercontent.com/ConduitIO/conduit-connector-sdk/$tag/acceptance_v2.go")"
at_tag="$(printf '%s\n' "$src" | sed -n 's/^const AcceptanceSuiteV2Revision = "\(.*\)"$/\1/p')"
if [ "$at_tag" != "$rev" ]; then
  echo "conduit-connector-sdk $tag carries suite revision '${at_tag:-none}', not $rev" >&2
  exit 1
fi
echo "acceptance suite pinned at revision $rev (conduit-connector-sdk $tag)"
