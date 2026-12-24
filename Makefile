ENGINE_BUILD := engine/build
ENGINE_BIN   := $(ENGINE_BUILD)/liquiflow-engine
GATEWAY_BIN  := bin/liquiflow
ENGINE_ARGS  ?= --rate 500
ENGINE_ADDR  ?= 127.0.0.1:9100
HTTP_ADDR    ?= :8080
# Shared token for the engine's TCP port; created on first use (dev only).
ENGINE_TOKEN ?= .liquiflow-dev/engine.token
# TCP needs the token on both sides; a unix: address takes none.
ENGINE_AUTH  := $(if $(filter unix:%,$(ENGINE_ADDR)),,--auth-token-file $(ENGINE_TOKEN))
GATEWAY_AUTH := $(if $(filter unix:%,$(ENGINE_ADDR)),,-engine-token-file $(ENGINE_TOKEN))
# Every target uses the Go version of go.mod, whichever go is first in PATH.
export GOTOOLCHAIN := go$(shell sed -n 's/^go //p' go.mod)

.PHONY: all submodules engine gateway run run-engine run-gateway test bench isolation-test clean

all: engine gateway

submodules:
	git submodule update --init --recursive

$(ENGINE_BUILD)/CMakeCache.txt:
	cmake -S engine -B $(ENGINE_BUILD) -DCMAKE_BUILD_TYPE=Release

engine: $(ENGINE_BUILD)/CMakeCache.txt
	cmake --build $(ENGINE_BUILD) -j

gateway:
	go build -o $(GATEWAY_BIN) ./cmd/liquiflow
	go build -o bin/lfbench ./cmd/lfbench
	go build -o bin/lfbridge ./cmd/lfbridge

$(ENGINE_TOKEN):
	@mkdir -p $(dir $@)
	@umask 077 && od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > $@ && echo >> $@
	@echo "created engine token $@"

# Single process tree: the gateway spawns the engine.
run: all
	$(GATEWAY_BIN) -addr $(HTTP_ADDR) -engine $(ENGINE_BIN) -- $(ENGINE_ARGS)

# Separate processes: start the engine, then one or more gateways.
run-engine: engine $(if $(ENGINE_AUTH),$(ENGINE_TOKEN))
	$(ENGINE_BIN) --listen $(ENGINE_ADDR) $(ENGINE_AUTH) $(ENGINE_ARGS)

run-gateway: gateway $(if $(GATEWAY_AUTH),$(ENGINE_TOKEN))
	$(GATEWAY_BIN) -addr $(HTTP_ADDR) -connect $(ENGINE_ADDR) $(GATEWAY_AUTH)

test: engine gateway
	scripts/check_notices.sh
	ctest --test-dir $(ENGINE_BUILD) --output-on-failure
	ENGINE_BIN=$(ENGINE_BIN) GATEWAY_BIN=$(GATEWAY_BIN) python3 -m unittest discover -s engine/tests -p 'test_*.py' -v
	go vet ./...
	go test -race ./...
	@if command -v node >/dev/null; then node --test internal/server/viewer.test.cjs; \
	  else echo "viewer: skipped (node not found)"; fi
	$(ENGINE_BIN) --rate 0 --max-actions 100000 --seed 1 \
	  | grep -c '"event":"cancel_reject"' | grep -qx 0 \
	  && echo "engine: ok (no cancel_reject)"

isolation-test: engine gateway
	ENGINE_BIN=$(ENGINE_BIN) scripts/isolation.sh

# Local throughput and latency probe (requires the engine submodule).
bench: all
	scripts/bench.sh

clean:
	rm -rf $(ENGINE_BUILD) bin
