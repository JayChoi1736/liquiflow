#!/bin/bash
# Runs the integration tests of internal/history with a real Kafka and
# ClickHouse, on a private Docker network without published ports:
#
#   scripts/history_test.sh
#   scripts/history_test.sh bbo  # only the BBO integration test
#   scripts/history_test.sh depth
#   scripts/history_test.sh symbols
#
# ClickHouse starts with the schema from before the trade IDs and is upgraded as
# deploy/clickhouse/upgrade-trade-ids.sql says. A second one starts with the
# present schema, and both must end up with the same tables. The script removes
# what it has started.
set -euo pipefail
cd "$(dirname "$0")/.."
test_run=Integration
if [[ $# -eq 1 && $1 == bbo ]]; then
	test_run='^TestIntegrationBBO$'
elif [[ $# -eq 1 && $1 == depth ]]; then
	test_run='^TestIntegrationDepth$'
elif [[ $# -eq 1 && $1 == symbols ]]; then
	test_run='^TestIntegrationHistorySymbols$'
elif [[ $# -ne 0 ]]; then
	echo "usage: $0 [bbo|depth|symbols]" >&2
	exit 2
fi
old_schema=e596910:deploy/clickhouse/01-schema.sql # the last one without IDs
id=liquiflow-history-$$
dir=$(mktemp -d)
cleanup() {
	docker rm -fv "$id-kafka" "$id-upgraded" "$id-new" "$id-test" >/dev/null 2>&1 || true
	docker network rm "$id" >/dev/null 2>&1 || true
	rm -r "$dir"
}
trap cleanup EXIT

git show "$old_schema" >"$dir/old.sql"
CGO_ENABLED=0 GOOS=linux GOARCH=$(docker version --format '{{.Server.Arch}}') go test -c -o "$dir/history.test" ./internal/history

docker network create "$id" >/dev/null
docker run -d --name "$id-kafka" --network "$id" --network-alias kafka --memory 1g \
	-e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
	-e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
	-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
	-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_NUM_PARTITIONS=1 \
	-e KAFKA_LOG_FLUSH_INTERVAL_MESSAGES=1 -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" \
	apache/kafka:4.1.0 >/dev/null
clickhouse() { # NAME SCHEMA OPTION...
	docker run -d --name "$id-$1" --network "$id" --memory 3g "${@:3}" \
		-e CLICKHOUSE_USER=liquiflow -e CLICKHOUSE_PASSWORD=liquiflow-dev \
		-v "$2:/docker-entrypoint-initdb.d/01-schema.sql:ro" \
		-v "$PWD/deploy/clickhouse/kafka.xml:/etc/clickhouse-server/config.d/kafka.xml:ro" \
		clickhouse/clickhouse-server:25.8 >/dev/null
}
query() { # NAME, SQL on stdin
	docker exec -i "$id-$1" clickhouse-client --user liquiflow --password liquiflow-dev --multiquery
}
wait_for() { # WHAT COMMAND...
	local what=$1
	shift
	for _ in $(seq 90); do "$@" >/dev/null 2>&1 && return; sleep 1; done
	echo "no answer from $what" >&2
	exit 1
}
wait_for Kafka docker exec "$id-kafka" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

clickhouse upgraded "$dir/old.sql"
# Both are in one consumer group, so this one must not find Kafka.
clickhouse new "$PWD/deploy/clickhouse/01-schema.sql" --add-host kafka:127.0.0.1
for name in upgraded new; do
	# Over the network, because the server that runs the schema has no port.
	wait_for ClickHouse docker exec "$id-$name" wget -qO- "http://$id-$name:8123/ping"
done
query upgraded <<<"INSERT INTO md.trades VALUES ('e', 1, '2026-01-01 00:00:00', 'OLD-USD', 10, 1, 'buy', 1, 2)"
query upgraded <<<"INSERT INTO md.bbo VALUES ('legacy', 1, '2026-01-01 00:00:00', 'OLD-USD', 10, 1, 1, NULL, NULL, NULL, 0)"
empty_url=
if [[ $test_run == Integration || $test_run == '^TestIntegrationHistorySymbols$' ]]; then
	empty_url="http://$id-new:8123"
	# Legacy parts span 32 days so the integration test also exercises backfill.
	query upgraded <<'EOF'
INSERT INTO md.trades (epoch, seq, ts, sym, px, qty, aggressor)
SELECT 'legacy', number, toDateTime64('2010-01-01 00:00:00', 9, 'UTC') + toIntervalDay(number % 32) + toIntervalNanosecond(intDiv(number, 32)), 'OLD-CATALOGUE-USD', 10, 1, 'buy'
FROM numbers(4096);
INSERT INTO md.bbo (epoch, seq, ts, sym, snapshot)
SELECT 'legacy', number, toDateTime64('2010-01-01 00:00:00', 9, 'UTC') + toIntervalDay(number % 32) + toIntervalNanosecond(intDiv(number, 32)), 'OLD-CATALOGUE-USD', 1
FROM numbers(4096);
INSERT INTO md.depth (epoch, seq, ts, sym, snapshot)
SELECT 'legacy', number, toDateTime64('2010-01-01 00:00:00', 9, 'UTC') + toIntervalDay(number % 32) + toIntervalNanosecond(intDiv(number, 32)), 'OLD-CATALOGUE-USD', 1
FROM numbers(4096);
EOF
fi
for _ in 1 2; do # the second time changes nothing
	cat deploy/clickhouse/upgrade-trade-ids.sql deploy/clickhouse/01-schema.sql | query upgraded
done
query upgraded < deploy/clickhouse/materialize-symbol-bounds.sql
tables() {
	query "$1" <<'EOF'
SELECT name, create_table_query FROM system.tables WHERE database = 'md' AND name IN ('trades_mv', 'klines_1m', 'klines_1m_mv', 'recorded_epochs', 'recorded_epochs_mv') ORDER BY name;
SELECT name, type FROM system.columns WHERE database = 'md' AND table = 'trades' ORDER BY position;
SELECT name, type, expr FROM system.data_skipping_indices WHERE database = 'md' ORDER BY name;
SELECT table, name, type, query FROM system.projections WHERE database = 'md' ORDER BY table, name;
EOF
}
diff <(tables upgraded) <(tables new)
[ "$(query upgraded <<<"SELECT count(), max(tid), max(source) FROM md.trades FINAL WHERE sym = 'OLD-USD'")" = "$(printf '1\t0\t')" ]
[ "$(query upgraded <<<"SELECT seq, bid_px, ask_px FROM md.bbo FINAL WHERE sym = 'OLD-USD'")" = "$(printf '1\t10\t\\N')" ]
echo "the upgraded volume has the tables of a new one"

if [[ -z $empty_url ]]; then
	docker rm -fv "$id-new" >/dev/null
fi
docker run --name "$id-test" --network "$id" -v "$dir/history.test:/history.test:ro" \
	-e LIQUIFLOW_TEST_KAFKA=kafka:9092 -e LIQUIFLOW_TEST_CLICKHOUSE="http://$id-upgraded:8123" \
	-e LIQUIFLOW_TEST_HISTORY_SYMBOLS_EMPTY="$empty_url" \
	-e LIQUIFLOW_TEST_CLICKHOUSE_USER=liquiflow -e LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD=liquiflow-dev \
	--entrypoint /history.test clickhouse/clickhouse-server:25.8 -test.run "$test_run" -test.v -test.timeout 10m
