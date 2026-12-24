#!/usr/bin/env bash
# Shows that programs for the Binance spot market data API work with liquiflow
# after a change of the address. Starts the stack of compose.yaml with two
# gateways under a project name and on ports of its own, and calls every function
# that docs/spot-api-architecture.md marks as supported:
#
#   scripts/compat_check.sh
#
# The clients are the official connectors for Go and Python, and a plain client
# for what they do not support. The script also moves examples/local-book from one
# gateway to the other and runs scripts/sbe_conformance.sh. It prints a list with
# one line per function and ends with 0 only if nothing has failed or is missing.
#
# It needs Docker, Go, Python 3.11 to 3.15 and curl, and takes about 4 minutes
# after the first build. It installs the connectors in a temporary directory, from
# proxy.golang.org and PyPI, and gets the SBE schema files from GitHub. The
# clients cannot reach another host than this one, so nothing goes to Binance.
#
# At its end the script removes its containers, volumes and images. With KEEP=1 it
# leaves them running and prints the addresses.
set -euo pipefail
cd "$(dirname "$0")/.."

id=liquiflow-compat-$$
tmp=$(mktemp -d)
export COMPOSE_PROJECT_NAME=$id COMPOSE_PROFILES=multi-gateway LIQUIFLOW_TAG=$id KAFKA_RESTART=no
export HTTP_PORT=0 SBE_PORT=0 HTTP_PORT_B=0 SBE_PORT_B=0 CLICKHOUSE_HTTP_PORT=0 # any free port
export PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1

remove() {
	docker rm -fv "$id-local-book" || true
	docker compose down -v -t 1 || true
	docker image rm "liquiflow-engine:$id" "liquiflow-gateway:$id" "liquiflow-bridge:$id" || true
	rm -rf "$tmp"
}
trap 'remove >/dev/null 2>&1' EXIT

step() { echo "[$(date +%T)] $*" >&2; }
address() { docker compose port "$1" "$2"; } # SERVICE PORT
fail() {
	echo "$*" >&2
	docker compose logs --tail 30 >&2
	exit 1
}
wait_for() { # SECONDS WHAT COMMAND...
	local seconds=$1 what=$2
	shift 2
	for _ in $(seq "$seconds"); do "$@" >/dev/null 2>&1 && return; sleep 1; done
	fail "$what: no success within $seconds s"
}
ready() { curl -fsS "http://$(address "$1" 8080)/readyz"; }
connections() { # SERVICE NUMBER: of the spot API
	curl -fsS "http://$(address "$1" 8080)/metrics" | grep -qx "liquiflow_ws_connections $2"
}
result() { # PASS|FAIL NAME [DETAIL]
	printf '%s\tplain\tOther\t%s\t%s\n' "$1" "$2" "${3:-}" >>"$tmp/script.out"
}
run() { # CLIENT COMMAND...: a client that ends early counts as failed
	local client=$1
	shift
	"$@" >>"$tmp/$client.out" 2>"$tmp/$client.err" ||
		printf 'FAIL\t%s\tOther\tthe client has run to its end\t%s\n' "$client" "$(tail -1 "$tmp/$client.err" | tr '\t' ' ')" >>"$tmp/$client.out"
}

step "installing the connectors"
for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11 ''; do
	[ -n "$python" ] || { echo "Python 3.11 to 3.15 is needed" >&2; exit 1; }
	"$python" -c 'import sys; sys.exit(not (3, 11) <= sys.version_info < (3, 16))' 2>/dev/null && break
done
"$python" -m venv "$tmp/venv"
"$tmp/venv/bin/pip" install -q -r scripts/compat/requirements.txt
# The path of the toolchain, because an empty module cache does not have it.
go=$(go env GOROOT)/bin/go
(cd scripts/compat && GOMODCACHE=$tmp/gomod GOFLAGS=-modcacherw GOTOOLCHAIN=local "$go" build -o "$tmp/connector" .)
schemas=https://raw.githubusercontent.com/binance/binance-spot-api-docs/master/sbe/schemas
for schema in spot_3_5 stream_1_0; do
	curl -fsSL --retry 3 --max-time 60 -o "$tmp/$schema.xml" "$schemas/$schema.xml"
done

step "building the images"
for target in engine gateway bridge; do
	docker build -q --target "$target" -t "liquiflow-$target:$id" . >/dev/null
done
CGO_ENABLED=0 GOOS=linux GOARCH=$(docker version --format '{{.Server.Arch}}') \
	go test -c -o "$tmp/local-book.test" ./examples/local-book

step "starting the engine, the bridge, Kafka, ClickHouse and a gateway"
# As in a real deployment, the gateways serve only the source of this ID file.
LIQUIFLOW_SOURCE=$(docker compose run --rm engine-setup 2>/dev/null)
export LIQUIFLOW_SOURCE
docker compose up -d bridge clickhouse gateway >/dev/null 2>&1 || fail "the stack has not started"
wait_for 120 "first gateway" ready gateway

step "moving the local order book from the first gateway to the second"
# "gateways" is the name of both. The client starts while there is only one.
docker run -d --name "$id-local-book" --network "${id}_default" -v "${id}_engine-socket:/run/liquiflow" \
	-v "$tmp/local-book.test:/local-book.test:ro" --entrypoint /local-book.test \
	-e LIQUIFLOW_SPOT_URL=http://gateways:8080 -e LIQUIFLOW_ENGINE_ADDR=unix:/run/liquiflow/engine.sock -e LIQUIFLOW_FOR=100s \
	"liquiflow-gateway:$id" -test.run '^TestRealEngine$' -test.v >/dev/null
wait_for 20 "local order book on the first gateway" connections gateway 1
docker compose up -d gateway-b >/dev/null 2>&1
wait_for 60 "second gateway" ready gateway-b
plain() { # MODE SERVICE
	run plain "$tmp/venv/bin/python" scripts/compat/plain.py "$1" "$(address "$2" 8080)" "$(address "$2" 8090)" "$tmp"
}
plain shutdown gateway &
waiting=$!
wait_for 20 "connections before the stop" connections gateway 6
docker compose stop gateway >/dev/null 2>&1
wait "$waiting"
wait_for 30 "local order book on the second gateway" connections gateway-b 1
name="examples/local-book over two gateways"
if [ "$(docker wait "$id-local-book")" = 0 ]; then
	result PASS "$name"
else
	result FAIL "$name" "$(docker logs "$id-local-book" 2>&1 | grep -m1 -E 'engine_test.go' | tr '\t' ' ')"
fi
docker logs "$id-local-book" 2>&1 | grep -E 'dropped|books are equal' >&2 || true

step "calling every function, Go on the first gateway and Python on the second"
docker compose start gateway >/dev/null 2>&1
wait_for 90 "first gateway after its restart" ready gateway
run go "$tmp/connector" "$(address gateway 8080)" &
run python "$tmp/venv/bin/python" scripts/compat/connector.py "$(address gateway-b 8080)" &
plain calls gateway &
go run ./examples/sbe-decoder -url "ws://$(address gateway-b 8090)" -for 10s -record "$tmp/frames.jsonl" >/dev/null
wait

step "running scripts/sbe_conformance.sh with the frames of the second gateway"
if scripts/sbe_conformance.sh "$tmp/frames.jsonl" >"$tmp/sbe.log" 2>&1; then
	result PASS scripts/sbe_conformance.sh
else
	result FAIL scripts/sbe_conformance.sh "$(tail -1 "$tmp/sbe.log")"
fi

if [ -n "${KEEP:-}" ]; then
	trap - EXIT
	echo "The stack keeps running. REST, streams and WebSocket API: http://$(address gateway 8080) and http://$(address gateway-b 8080)"
	echo "SBE streams: ws://$(address gateway 8090) and ws://$(address gateway-b 8090). Logs of the clients: $tmp"
	echo "Remove it with: docker rm -fv $id-local-book; docker compose -p $id --profile multi-gateway down -v;" \
		"docker image rm liquiflow-engine:$id liquiflow-gateway:$id liquiflow-bridge:$id"
fi
"$tmp/venv/bin/python" scripts/compat/report.py docs/spot-api-architecture.md "$tmp"/{go,python,plain,script}.out
