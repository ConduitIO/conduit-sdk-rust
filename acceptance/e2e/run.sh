#!/usr/bin/env bash
# Runs the example connectors in a released Conduit and checks delivery across
# a SIGKILL of Conduit:
#
#   generator-source (Rust) -> file-destination (Rust)
#
# 1. start Conduit, let some records through, kill -9 Conduit;
# 2. check that no plugin process outlived it;
# 3. start Conduit again and wait until every position 0..N-1 is in the file;
# 4. stop Conduit with SIGTERM and check: no position missing (duplicates are
#    allowed: delivery is at-least-once), no plugin process left.
#
# Usage: acceptance/e2e/run.sh <conduit version, e.g. 0.22.0> [records]
# Needs the example binaries built (cargo build --workspace) and python3.
set -euo pipefail

version="${1:?conduit version, e.g. 0.22.0}"
records="${2:-2000}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
target="${RUST_TARGET_DIR:-$root/target/debug}"
work="$(mktemp -d)"
trap 'pkill -KILL -f "$work/" 2>/dev/null || true' EXIT

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) asset="conduit_${version}_Linux_x86_64.tar.gz" ;;
  Linux-aarch64) asset="conduit_${version}_Linux_arm64.tar.gz" ;;
  Darwin-arm64) asset="conduit_${version}_Darwin_arm64.tar.gz" ;;
  Darwin-x86_64) asset="conduit_${version}_Darwin_x86_64.tar.gz" ;;
  *) echo "unsupported platform $(uname -s)-$(uname -m)" >&2; exit 2 ;;
esac

base="https://github.com/ConduitIO/conduit/releases/download/v${version}"
mkdir -p "$work/dl" "$work/connectors" "$work/pipelines" "$work/processors"
curl -fsSL --retry 3 "$base/$asset" -o "$work/dl/$asset"
curl -fsSL --retry 3 "$base/checksums.txt" -o "$work/dl/checksums.txt"
(cd "$work/dl" && grep " ${asset}\$" checksums.txt | (sha256sum -c - 2>/dev/null || shasum -a 256 -c -))
tar -xzf "$work/dl/$asset" -C "$work/dl" conduit
cp "$target/generator-source" "$target/file-destination" "$work/connectors/"

cat > "$work/pipelines/pipeline.yaml" <<YAML
version: "2.2"
pipelines:
  - id: rust-sdk-e2e
    status: running
    connectors:
      - id: src
        type: source
        plugin: standalone:generator-source-rust
        settings:
          records: "${records}"
      - id: dst
        type: destination
        plugin: standalone:file-destination-rust
        settings:
          path: ${work}/out.jsonl
    # v0.21 refuses a DLQ that does not preserve records; a file DLQ does.
    dead-letter-queue:
      plugin: builtin:file
      settings:
        path: ${work}/dlq.jsonl
YAML

flags=()
if "$work/dl/conduit" run --help 2>&1 | grep -q -- '--connectors.file.allowed-dirs'; then
  flags+=(--connectors.file.allowed-dirs "$work")
fi

start() {
  "$work/dl/conduit" run \
    --connectors.path "$work/connectors" \
    --processors.path "$work/processors" \
    --pipelines.path "$work/pipelines" \
    --db.type sqlite --db.sqlite.path "$work/conduit.db" \
    --api.http.address 127.0.0.1:0 --api.grpc.address 127.0.0.1:0 \
    --log.format json --log.level info "${flags[@]}" >> "$work/conduit.log" 2>&1 &
  echo $!
}

unique() {
  python3 - "$work/out.jsonl" <<'PY'
import json, os, sys
p = sys.argv[1]
print(len({json.loads(l)["position"] for l in open(p)}) if os.path.exists(p) else 0)
PY
}

plugins_left() { pgrep -f "$work/connectors/" | wc -l | tr -d ' '; }

wait_for() { # <min unique records> <timeout seconds>
  for _ in $(seq 1 $(( $2 * 4 ))); do
    [ "$(unique)" -ge "$1" ] && return 0
    sleep 0.25
  done
  echo "timed out waiting for $1 records (have $(unique))" >&2
  tail -50 "$work/conduit.log" >&2
  return 1
}

pid="$(start)"
wait_for $(( records / 10 )) 120
kill -KILL "$pid"
sleep 3
if [ "$(plugins_left)" != 0 ]; then
  echo "FAIL: $(plugins_left) plugin processes outlived the killed Conduit" >&2
  exit 1
fi
echo "killed Conduit after $(unique) records"

pid="$(start)"
wait_for "$records" 300
kill -TERM "$pid"
for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
sleep 1

python3 - "$work/out.jsonl" "$records" <<'PY'
import json, sys
path, n = sys.argv[1], int(sys.argv[2])
pos = [int(json.loads(l)["position"]) for l in open(path)]
missing = sorted(set(range(n)) - set(pos))
extra = sorted(set(pos) - set(range(n)))
print(f"lines={len(pos)} unique={len(set(pos))} duplicates={len(pos) - len(set(pos))}")
if missing or extra:
    print(f"FAIL: missing={missing[:10]} unexpected={extra[:10]}", file=sys.stderr)
    sys.exit(1)
PY
if [ "$(plugins_left)" != 0 ]; then
  echo "FAIL: $(plugins_left) plugin processes left after SIGTERM" >&2
  exit 1
fi
echo "OK: Conduit v${version}: every record delivered at least once across a SIGKILL"
