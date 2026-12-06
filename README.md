# liquiflow

[liquibook](https://github.com/enewhuis/liquibook) 매칭엔진으로 시장 데이터를 만들고,
그 데이터를 SSE / WebSocket 스트림으로 내보내는 서버입니다.

```
┌──────────────────────────────┐  NDJSON over      ┌────────────────────────────────┐
│ liquiflow-engine (C++)       │  TCP / unix sock  │ liquiflow gateway (Go) × N     │
│  simulator → liquibook books ├──────────────────►│  hub: 최신 상태 캐시 + 팬아웃      ├─► SSE  /v1/stream
│  (DepthOrderBook per symbol) │  (또는 stdout)     │  재연결 / 엔진 감시               ├─► WS   /v1/ws
└──────────────────────────────┘                   └────────────────────────────────┘─► REST /v1/snapshot, /healthz
```

- `third_party/liquibook`: git submodule로, 원본이 아니라 포크 [JayChoi1736/liquibook](https://github.com/JayChoi1736/liquibook)을 가리킵니다(아래 참고).
- `engine/`: C++17 엔진입니다. 심볼마다 `DepthOrderBook`을 두고, 랜덤워크 mid를 중심으로 limit, market(IOC), cancel 주문을 만들어 넣습니다.
- `cmd/liquiflow`, `internal/`: Go 게이트웨이입니다.

## 빌드 & 실행

필요한 것: CMake ≥ 3.16, C++17 컴파일러, Go ≥ 1.25. liquibook 코어는 header-only라 Boost는 필요 없습니다.

```sh
git submodule update --init --recursive   # 또는 make submodules
make            # engine + gateway 빌드
make run        # http://localhost:8080 (뷰어), ENGINE_ARGS="--rate 2000" 로 조절
make test       # go vet, go test -race, 엔진 sanity check
```

### 엔진과 서버를 따로 띄우기 (권장)

```sh
make run-engine                      # 엔진: 127.0.0.1:9100 에서 대기 (ENGINE_ADDR 로 변경)
make run-gateway                     # 게이트웨이: 엔진에 접속해서 :8080 으로 서빙
make run-gateway HTTP_ADDR=:8081     # 게이트웨이를 여러 대 붙여도 됨

# 직접 실행
engine/build/liquiflow-engine --listen 0.0.0.0:9100 --rate 500
engine/build/liquiflow-engine --listen unix:/tmp/liquiflow.sock
bin/liquiflow -connect 10.0.0.5:9100          # 또는 -connect unix:/tmp/liquiflow.sock
```

- 클라이언트가 엔진에 접속하면 먼저 `hello`와 모든 심볼의 현재 `depth`/`bbo`를 **스냅샷**으로 받고, 이어서 라이브 이벤트를 받습니다.
  스냅샷 이벤트에는 `"snapshot":true`가 붙고 현재 seq를 그대로 씁니다. 다음 라이브 이벤트는 seq+1이므로, 빠진 이벤트 없이 따라잡았는지 확인할 수 있습니다.
- 게이트웨이는 엔진이 내려가면 계속 재연결을 시도합니다(250ms~5s 백오프). 그동안 `/healthz`는 503을 반환합니다.
  게이트웨이를 엔진보다 먼저 띄워도 됩니다.
- 엔진은 single-thread non-blocking I/O라 클라이언트 때문에 매칭이 멈추지 않습니다.
  안 읽어 가는 클라이언트는 미전송 데이터가 `--max-backlog-mb`(기본 64MiB)를 넘으면 연결을 끊습니다.
- 엔진 포트에는 인증이 없습니다. 기본 bind는 `127.0.0.1`로 두고, 외부에 열 때는 내부망이나 방화벽 뒤에 두세요.

### 다른 실행 방식

```sh
make run        # 게이트웨이가 엔진을 하위 프로세스로 실행 (stdout 파이프)
bin/liquiflow -addr :8080 -- --symbols BTC-USD:6500000,ETH-USD:350000 --rate 500 --seed 42
engine/build/liquiflow-engine --rate 0 --max-actions 100000 > events.ndjson   # 엔진만 단독으로
engine/build/liquiflow-engine | bin/liquiflow -stdin                          # 파이프로 연결
```

## API

| Endpoint | 설명 |
|---|---|
| `GET /v1/stream?symbols=A,B&types=trade,bbo` | SSE. `event:`에 이벤트 타입, `id:`에 seq가 들어갑니다 |
| `GET /v1/ws?symbols=...&types=...` | WebSocket. 텍스트 메시지 하나에 이벤트 하나이며, 서버에서 보내기만 합니다 |
| `GET /v1/snapshot/{symbol}` | 가장 최근 depth와 bbo |
| `GET /v1/symbols` | 엔진이 hello에서 알린 심볼 목록 |
| `GET /healthz` | 구독자 수, 처리량, last_seq. 엔진 준비 전에는 503 |
| `GET /` | 간단한 오더북/체결 뷰어 |

구독을 시작하면 **스냅샷(hello → 심볼별 depth, bbo)이 먼저 오고 이어서 라이브 이벤트**가 옵니다.
스냅샷 전송과 구독 등록은 원자적으로 처리하므로 그 사이에 빠지는 이벤트가 없습니다.
큐(`-queue`, 기본 8192)가 넘친 느린 구독자는 끊습니다(WS close 1013, SSE `event: error`).

## 이벤트 포맷 (NDJSON)

모든 이벤트에 `seq`(엔진 전역 단조 증가)와 `ts`(ns)가 들어 있습니다. 가격은 **정수 tick** 단위이며, 뷰어는 1 tick = 0.01로 표시합니다.

```jsonc
{"seq":1,"ts":…,"type":"hello","engine":"liquibook","seed":7,"depth_levels":10,"symbols":["BTC-USD",…]}
{"seq":…,"type":"order","sym":"ETH-USD","event":"accept|cancel|reject|cancel_reject|replace","oid":38,"side":"sell","px":350009,"qty":190,"open":110}
{"seq":…,"type":"trade","sym":"SOL-USD","px":14999,"qty":100,"aggressor":"sell","taker":71,"maker":41}
{"seq":…,"type":"bbo","sym":"ETH-USD","bid":{"px":349960,"qty":1300,"n":10},"ask":{"px":349963,"qty":700,"n":7}}
{"seq":…,"type":"depth","sym":"SOL-USD","bids":[[15008,150,3],…],"asks":[[15009,200,1],…]}   // [px, qty, orders], 상위 10레벨
```

`hello`는 `types` 필터와 상관없이 항상 전달됩니다. 엔진 재시작이나 게이트웨이 재연결 뒤에는 `hello`가 다시 오고 seq가 새로 시작될 수 있으므로,
클라이언트는 `hello`를 받으면 상태를 초기화해야 합니다.

## liquibook 포크

서브모듈은 원본(enewhuis)이 아니라 포크 `JayChoi1736/liquibook`의 `master`를 가리킵니다.
liquibook 수정은 포크에 직접 커밋합니다.

포크에만 있는 수정:
- `OrderBook::find_on_market`/`find_in_stop_orders`가 `std::multimap::find`가 같은 키의 *첫 번째* 원소를 돌려준다고 가정했습니다.
  최신 libc++(Apple clang 21)는 같은 키 중 아무 원소나 돌려줄 수 있어서, 같은 가격에 앞선 주문이 있으면 cancel/replace가 `not found`로 실패했습니다.
  이를 `lower_bound`로 고쳤습니다.

작업 흐름:

```sh
cd third_party/liquibook
git switch master && git pull                 # 포크 최신화
# ... 수정 후 커밋 ...
git push origin master                        # ① 포크에 먼저 push
cd ../.. && git add third_party/liquibook && git commit   # ② 메인 리포에서 서브모듈 커밋 갱신 후 push

# 원본 업데이트 가져오기
cd third_party/liquibook
git remote add upstream https://github.com/enewhuis/liquibook.git   # 최초 1회
git fetch upstream && git merge upstream/master && git push origin master
```

포크에 push하지 않은 서브모듈 커밋을 메인 리포에 push하면, 다른 사람이 클론할 때 그 커밋을 받을 수 없습니다. push할 때 순서를 지켜 주세요.
