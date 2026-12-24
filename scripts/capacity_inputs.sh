#!/bin/sh
# Measures the inputs of cmd/lfcapacity again. It opens at most 50 connections
# and runs no load test. BenchmarkCollect needs about 1 GB of memory.
#
#   scripts/capacity_inputs.sh /tmp/capacity
#
# The directory gets the outputs of the engine and of the benchmarks, and
# inputs.json.
set -eu
cd "$(dirname "$0")/.."
out=${1:?usage: scripts/capacity_inputs.sh DIRECTORY}
mkdir -p "$out"
# The version of Go in go.mod, which also builds the image of the gateway.
GOTOOLCHAIN=go$(sed -n 's/^go //p' go.mod)
export GOTOOLCHAIN

engine/build/liquiflow-engine --rate 0 --max-actions 100000 --seed 1 > "$out/events.ndjson"
: > "$out/benchmarks.txt"
bench() {
	echo "$1 $2"
	go test "$1" -run '^$' -bench "$2" -benchtime "$3" -count "$4" >> "$out/benchmarks.txt" || {
		tail -20 "$out/benchmarks.txt"
		exit 1
	}
}
bench ./internal/fanout 'Publish/receivers=10000$' 3000x 12
bench ./internal/fanout 'Wake$' 200x 12
bench ./internal/fanout 'Deliver|Pong' 50x 12
bench ./internal/fanout 'IdleConnection' 2x 5
bench ./internal/fanout 'Collect$' 5x 5
bench ./internal/spot 'IdleClient' 2x 5
bench ./internal/spot 'Open$' 5x 12
echo "replay of the engine's actions"
go run ./cmd/lfcapacity -events "$out/events.ndjson" -benchmarks "$out/benchmarks.txt" > "$out/inputs.json"
echo "go run ./cmd/lfcapacity -inputs $out/inputs.json"
