#!/usr/bin/env bash
# Tests tools/reserve-crate-names.sh against a fake crates.io and a cargo stub
# that only records what it was asked to publish. Nothing leaves the machine.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="$here/reserve-crate-names.sh"
work="$(mktemp -d)"
server_pid=""
cleanup() { [ -n "$server_pid" ] && kill "$server_pid" 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

# cargo stub: records "<crate> <args>" for each publish.
cat > "$work/cargo" <<'SH'
#!/usr/bin/env bash
echo "$(sed -n 's/^name = "\(.*\)"/\1/p' Cargo.toml) $*" >> "$PUBLISH_LOG"
SH
chmod +x "$work/cargo"

# Fake crates.io: serves $work/api/<path>.json with status from <path>.status
# (default 200); a missing file is a 404.
cat > "$work/server.py" <<'PY'
import http.server, os, sys
root = sys.argv[1]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        p = os.path.join(root, self.path.split("?")[0].lstrip("/").replace("api/v1/", ""))
        status = 404
        body = b'{"errors":[{"detail":"Not Found"}]}'
        if os.path.exists(p + ".json"):
            body = open(p + ".json", "rb").read()
            status = int(open(p + ".status").read()) if os.path.exists(p + ".status") else 200
        self.send_response(status); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
s = http.server.HTTPServer(("127.0.0.1", 0), H)
print(s.server_port, flush=True)
s.serve_forever()
PY
mkdir -p "$work/api/crates"
python3 "$work/server.py" "$work/api" > "$work/port" &
server_pid=$!
for _ in $(seq 1 50); do [ -s "$work/port" ] && break; sleep 0.1; done
api="http://127.0.0.1:$(cat "$work/port")/api/v1"

reset() { rm -rf "$work/api/crates"; mkdir -p "$work/api/crates"; : > "$work/published"; }
exists() { # <crate> <owners json>
  echo '{"crate":{"name":"'"$1"'"},"versions":[{"num":"0.0.0"}]}' > "$work/api/crates/$1.json"
  mkdir -p "$work/api/crates/$1"
  echo "$2" > "$work/api/crates/$1/owners.json"
}
run() { # args...; returns the script's exit code
  set +e
  PUBLISH_LOG="$work/published" CRATES_IO_API="$api" CARGO="$work/cargo" CRATES_IO_OWNER=devaris \
    "${TEST_BASH:-bash}" "$script" "$@" > "$work/out" 2>&1
  local rc=$?
  set -e
  return $rc
}
fail() { echo "FAIL: $*"; cat "$work/out"; exit 1; }
published() { wc -l < "$work/published" | tr -d ' '; }

# 1. A crates.io error (503) on a later name stops the run before any publish.
reset
echo '{}' > "$work/api/crates/conduit-sdk-macros.json"
echo 503 > "$work/api/crates/conduit-sdk-macros.status"
if run --publish; then fail "503: the script succeeded"; fi
[ "$(published)" = 0 ] || fail "503: $(published) crates were published"
grep -q 'HTTP 503' "$work/out" || fail "503: no reason printed"
echo "ok: crates.io 503 aborts before any publish"

# 2. An unreachable crates.io stops the run before any publish.
reset
if PUBLISH_LOG="$work/published" CRATES_IO_API="http://127.0.0.1:1/api/v1" CARGO="$work/cargo" \
  "${TEST_BASH:-bash}" "$script" --publish > "$work/out" 2>&1; then fail "unreachable: the script succeeded"; fi
[ "$(published)" = 0 ] || fail "unreachable: something was published"
echo "ok: unreachable crates.io aborts before any publish"

# 3. A squatter: the name exists, points at this repo, but is owned by someone
#    else. The run stops and nothing is published.
reset
exists conduit-protocol '{"users":[{"kind":"user","login":"squatter"}]}'
if run --publish; then fail "squatter: the script succeeded"; fi
[ "$(published)" = 0 ] || fail "squatter: $(published) crates were published"
grep -q 'owned by someone else' "$work/out" || fail "squatter: no reason printed"
echo "ok: a name owned by someone else aborts before any publish"

# 4. Resume: names owned by the ConduitIO team or the maintainer are skipped,
#    the rest are published once.
reset
exists conduit-opencdc '{"users":[{"kind":"team","login":"github:conduitio:core"}]}'
exists conduit-protocol '{"users":[{"kind":"user","login":"devaris"}]}'
run --publish || fail "resume: exit code $?"
[ "$(published)" = 3 ] || fail "resume: published $(published), want 3"
grep -q '^conduit-opencdc ' "$work/published" && fail "resume: republished conduit-opencdc"
grep -q '^conduit-protocol ' "$work/published" && fail "resume: republished conduit-protocol"
grep -q -- '--dry-run' "$work/published" && fail "resume: --publish ran a dry run"
echo "ok: a rerun skips names ConduitIO owns and publishes the rest"

# 5. Without --publish, every free name is only dry-run packaged.
reset
run || fail "dry run: exit code $?"
[ "$(published)" = 5 ] || fail "dry run: $(published) calls, want 5"
[ "$(grep -c -- '--dry-run' "$work/published")" = 5 ] || fail "dry run: a call without --dry-run"
echo "ok: without --publish nothing is uploaded"

# 6. A bad owners response (not JSON) stops the run.
reset
exists conduit-opencdc 'not json'
if run --publish; then fail "bad owners: the script succeeded"; fi
[ "$(published)" = 0 ] || fail "bad owners: something was published"
echo "ok: an unreadable owners response aborts before any publish"
