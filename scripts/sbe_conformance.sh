#!/usr/bin/env bash
# Checks internal/sbe against the official Binance schema files. Downloads them to
# a temporary directory, because their repository has no license. Needs Go, Python
# 3.10 and network access.
#
# usage: scripts/sbe_conformance.sh [FRAMES]
#
# FRAMES has the frames of a running gateway. They are checked as well:
#   go run ./examples/sbe-decoder -url ws://localhost:8090 -for 10s -record FRAMES
set -euo pipefail
frames=${1:+$(realpath "$1")}
cd "$(dirname "$0")/.."

base=https://raw.githubusercontent.com/binance/binance-spot-api-docs/master/sbe/schemas
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

for schema in spot_3_5 stream_1_0; do
  curl -fsSL --retry 3 --max-time 60 -o "$tmp/$schema.xml" "$base/$schema.xml"
done
SBE_SAMPLES="$tmp/samples.jsonl" go test -count=1 -run '^TestWriteSamples$' ./internal/sbe
python3 scripts/sbe_check.py "$tmp/samples.jsonl" "$tmp/spot_3_5.xml" "$tmp/stream_1_0.xml"
if [[ -n $frames ]]; then
  python3 scripts/sbe_check.py --frames "$frames" "$tmp/stream_1_0.xml"
fi
