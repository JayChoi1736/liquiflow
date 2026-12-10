ENGINE_BUILD := engine/build
ENGINE_BIN   := $(ENGINE_BUILD)/liquiflow-engine
GATEWAY_BIN  := bin/liquiflow
ENGINE_ARGS  ?= --rate 500
ENGINE_ADDR  ?= 127.0.0.1:9100
HTTP_ADDR    ?= :8080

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

# Single process tree: the gateway spawns the engine.
run: all
	$(GATEWAY_BIN) -addr $(HTTP_ADDR) -engine $(ENGINE_BIN) -- $(ENGINE_ARGS)

# Separate processes: start the engine, then one or more gateways.
run-engine: engine
	$(ENGINE_BIN) --listen $(ENGINE_ADDR) $(ENGINE_ARGS)

run-gateway: gateway
	$(GATEWAY_BIN) -addr $(HTTP_ADDR) -connect $(ENGINE_ADDR)

test: engine
	ctest --test-dir $(ENGINE_BUILD) --output-on-failure
	ENGINE_BIN=$(ENGINE_BIN) python3 -m unittest discover -s engine/tests -p 'test_bind_safety.py' -v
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
