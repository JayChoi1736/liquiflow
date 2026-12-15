#!/usr/bin/env bash
# Reproduces the README performance table on the local machine.
#
#   scripts/bench.sh            # default 5s per scenario
#   DURATION=10s scripts/bench.sh
#
# Requires `make all` and bin/lfbench (built by `make bench`).
set -euo pipefail

cd "$(dirname "$0")/.."
ENGINE=engine/build/liquiflow-engine
GATEWAY=bin/liquiflow
BENCH=bin/lfbench
DURATION=${DURATION:-5s}
ENGINE_PORT=${ENGINE_PORT:-19100}
HTTP_PORT=${HTTP_PORT:-19180}
SOCK=${TMPDIR:-/tmp}/liquiflow-bench.sock
# Throwaway token for the engine's TCP port, removed on exit.
TOKEN_DIR=$(mktemp -d)
TOKEN="$TOKEN_DIR/engine.token"
(umask 077 && od -An -tx1 -N32 /dev/urandom | tr -d ' \n' >"$TOKEN" && echo >>"$TOKEN")

pids=()
cleanup() {
  for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap 'cleanup; rm -rf "$TOKEN_DIR"' EXIT

start_engine() { # addr rate
  local auth=(--auth-token-file "$TOKEN")
  [[ $1 == unix:* ]] && auth=()
  # ${a[@]+...}: bash 3.2 (macOS) treats an empty array as unset under set -u.
  "$ENGINE" --listen "$1" --rate "$2" ${auth[@]+"${auth[@]}"} 2>/dev/null &
  pids+=($!)
  sleep 0.3
}

stop_all() {
  cleanup
  pids=()
}

run() { # title, then lfbench args
  local title=$1
  shift
  echo "=== $title"
  "$BENCH" -d "$DURATION" "$@"
  echo
}

echo "# $(uname -sm), $(date -u +%Y-%m-%dT%H:%MZ)"
echo

start_engine "127.0.0.1:$ENGINE_PORT" 0
run "engine -> client, TCP, unthrottled" -rate 0 -engine "127.0.0.1:$ENGINE_PORT" -engine-token-file "$TOKEN"
stop_all

start_engine "unix:$SOCK" 0
run "engine -> client, Unix socket, unthrottled" -rate 0 -engine "unix:$SOCK"
stop_all

for rate in 2000 20000; do
  start_engine "127.0.0.1:$ENGINE_PORT" "$rate"
  run "engine -> client, TCP, $rate orders/s" -rate "$rate" -engine "127.0.0.1:$ENGINE_PORT" -engine-token-file "$TOKEN"
  stop_all
done

for rate in 2000 20000 0; do
  start_engine "127.0.0.1:$ENGINE_PORT" "$rate"
  "$GATEWAY" -addr "127.0.0.1:$HTTP_PORT" -connect "127.0.0.1:$ENGINE_PORT" -engine-token-file "$TOKEN" -queue 1000000 2>/dev/null &
  pids+=($!)
  sleep 0.5
  label=$([ "$rate" = 0 ] && echo unthrottled || echo "$rate orders/s")
  run "engine -> gateway -> WebSocket client, $label" -rate "$rate" -ws "ws://127.0.0.1:$HTTP_PORT/v1/ws" -subscribers 1
  if [ "$rate" = 2000 ]; then
    run "engine -> gateway -> 10 WebSocket subscribers, $label" -rate "$rate" -ws "ws://127.0.0.1:$HTTP_PORT/v1/ws" -subscribers 10
  fi
  stop_all
done
