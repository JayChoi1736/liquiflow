#!/usr/bin/env bash
# End-to-end Unix-socket isolation check using the production engine and lfbench.
# Requires a built engine and lfbench (make engine gateway, or ENGINE_BIN=/LFBENCH_BIN=)
# and a writable TMPDIR.
set -euo pipefail
cd "$(dirname "$0")/.."
engine=${ENGINE_BIN:-engine/build/liquiflow-engine}
lfbench=${LFBENCH_BIN:-bin/lfbench}
rate=${RATE:-20000}
backlog=${BACKLOG_MB:-1}
hold=${HOLD:-4s}
timeout=${TIMEOUT:-25s}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/liquiflow-isolation.XXXXXX")
pid=
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
socket="$tmp/feed.sock"
"$engine" --listen "unix:$socket" --rate "$rate" --seed 42 --max-backlog-mb "$backlog" >"$tmp/engine.stdout" 2>"$tmp/engine.stderr" &
pid=$!
for _ in {1..100}; do
  [[ -S "$socket" ]] && break
  kill -0 "$pid" 2>/dev/null || { cat "$tmp/engine.stderr"; exit 1; }
  sleep 0.05
done
[[ -S "$socket" ]] || { echo 'engine socket not ready' >&2; exit 1; }
echo "engine: unix socket, rate=$rate actions/s, backlog=$backlog MiB, hold=$hold, timeout=$timeout"
if ! "$lfbench" -engine "unix:$socket" -isolation -hold "$hold" -timeout "$timeout"; then
  cat "$tmp/engine.stderr"
  exit 1
fi
# Must match SocketPublisher::write in engine/src/output.cpp.
drops=$(grep -c 'disconnected: slow consumer (backlog limit exceeded)' "$tmp/engine.stderr" || true)
if [[ "$drops" != 1 ]]; then
  cat "$tmp/engine.stderr"
  echo "expected exactly one backlog-limit disconnect, found $drops" >&2
  exit 1
fi
echo 'engine: confirmed exactly one backlog-limit disconnect in stderr'
