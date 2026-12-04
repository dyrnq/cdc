#!/usr/bin/env bash
#
# The end-to-end verification of the RocketMQ implementation of the message queue.
#
#   ./scripts/rocketmq-e2e.sh
#
# What it verifies:
#   1. switching the message queue is a configuration change only: the capture and the sink are
#      the same jars, only the type of the queue (rocketmq) and its options change;
#   2. the rows of the source arrive at the sink through the broker, none of them is lost;
#   3. the order of the changes of a row survives the round trip (the messages of a key share a
#      queue, a queue is consumed in the order it was written);
#   4. the headers of the messages survive the round trip (the database, the table, the
#      operation) and the name of the topic is rebuilt in the CDC topic space;
#   5. the name of the topic on the broker is the CDC one with a separator: RocketMQ does not
#      accept dots in the name of a topic (flink.demo.t_order -> flink-demo-t_order);
#   6. the sink commits its offsets on the broker, and they are readable (/offsets).
#
# The RocketMQ implementation is an add-on: the jar (cdc-mq-rocketmq) is dropped into the lib/
# directory of the capture and of the sink, the same way the backends of the HA mode are.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), the built capture/sink jars, the
# built cdc-mq-rocketmq jar, curl and python3. When there is no RocketMQ at NAMESRV, the script
# starts one with docker (the image apache/rocketmq:5.3.0) and stops it at the end.
#
# The environment:
#   NAMESRV     the name server of the RocketMQ (default 127.0.0.1:9876)
#   GROUP_ID    the consumer group of the sink (default cdc-sink-rocketmq)
#   ROWS        the rows of the test (default 10)
#   ROCKETMQ_MANAGE  auto (start a RocketMQ when there is none), 1 (always), 0 (never)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
MQ_JAR="$ROOT/cdc-mq-rocketmq/target/cdc-mq-rocketmq.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-rocketmq-e2e}
# the add-on jar of the implementation: it is dropped into the lib/ directory of the applications
LIB_DIR="$WORK/lib"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

# the name server of the RocketMQ
NAMESRV=${NAMESRV:-127.0.0.1:9876}
# the consumer group of the sink
GROUP_ID=${GROUP_ID:-cdc-sink-rocketmq}

PORT=${PORT:-8090}
SINK_PORT=${SINK_PORT:-8095}

# the database and the table of the test
DB=${DB:-demo}
# The table carries a stamp, so that every run has a topic of its own: a topic of a previous run
# still holds its messages on the broker, and the consumer would deliver them again.
OWN_TABLE=0
if [ -z "${TABLE:-}" ]; then
  TABLE="t_rmq_$(date +%s)"
  OWN_TABLE=1
fi
# the rows of the test
ROWS=${ROWS:-10}
# how many times the row that carries the order is updated
UPDATES=${UPDATES:-5}

# the RocketMQ that the script starts when there is none
RMQ_IMAGE=${RMQ_IMAGE:-apache/rocketmq:5.3.0}
RMQ_NETWORK=${RMQ_NETWORK:-cdc-rocketmq}
RMQ_NAMESRV_CONTAINER=${RMQ_NAMESRV_CONTAINER:-cdc-rocketmq-namesrv}
RMQ_BROKER_CONTAINER=${RMQ_BROKER_CONTAINER:-cdc-rocketmq-broker}
# the ports of the containers: they are the same inside and outside, the broker advertises the
# address of the host (127.0.0.1) and the clients reach it through the published port
RMQ_NAMESRV_PORT=${RMQ_NAMESRV_PORT:-9876}
RMQ_BROKER_PORT=${RMQ_BROKER_PORT:-10911}
# auto: start a RocketMQ when there is none, 1: always start one, 0: never
ROCKETMQ_MANAGE=${ROCKETMQ_MANAGE:-auto}

# the topic in the CDC topic space and the one on the broker (RocketMQ has no dots)
CDC_TOPIC="flink.$DB.$TABLE"
PHYSICAL_TOPIC="flink-$DB-$TABLE"

FAILED=0
PIDS=()
STARTED_ROCKETMQ=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$*"; FAILED=1; }

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  if [ "$OWN_TABLE" = "1" ]; then
    mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  fi
  if [ "$STARTED_ROCKETMQ" = "1" ]; then
    stop_rocketmq
  fi
}
trap cleanup EXIT

mysql_root() {
  mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASSWORD" "$@" 2>/dev/null
}

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, e.g. counters.handled; an empty string when the endpoint is unreachable).
json_get() {
  { curl -s --max-time 3 "$1" 2>/dev/null || true; } | python3 -c '
import json, sys
path = sys.argv[1].split(".")
try:
    value = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
for part in path:
    if isinstance(value, dict):
        value = value.get(part)
    else:
        value = None
    if value is None:
        break
if isinstance(value, (dict, list)):
    print(json.dumps(value))
elif value is None:
    print("")
else:
    print(value)
' "$2" 2>/dev/null || true
}

# Whether a TCP port accepts a connection: port_open <host> <port>
port_open() {
  python3 - "$1" "$2" <<'PY'
import socket, sys
try:
    socket.create_connection((sys.argv[1], int(sys.argv[2])), 2).close()
except Exception:
    sys.exit(1)
PY
}

# The messages of the sink that belong to the topic of the test
handled_lines() {
  grep -F "[SINK] topic=$CDC_TOPIC " "$WORK/sink.log" 2>/dev/null || true
}

# The number of the messages of the topic of the test that the sink handled
handled_count() {
  handled_lines | grep -c "" || true
}

# Waits until the sink handled at least <want> messages: wait_for_handled <want> <timeout>
wait_for_handled() {
  local want="$1" timeout="$2" count=0
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    count=$(handled_count)
    [ -n "$count" ] || count=0
    [ "$count" -ge "$want" ] && return 0
    sleep 1
  done
  return 1
}

# The order_no of the messages of the topic of the test, in the order they were handled
handled_order_nos() {
  handled_lines | grep -oE '"order_no":"[^"]*"' | sed 's/^"order_no":"//; s/"$//' || true
}

# ---------------------------------------------------------------------------
# the RocketMQ
# ---------------------------------------------------------------------------

# Starts a RocketMQ (a name server and a broker) with docker.
start_rocketmq() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }

  # The published ports have to be free: when another RocketMQ listens on them, the container
  # fails to start and the message of docker says nothing about the cause.
  for p in "$RMQ_NAMESRV_PORT" "$RMQ_BROKER_PORT" "$((RMQ_BROKER_PORT + 1))"; do
    if port_open 127.0.0.1 "$p"; then
      echo "the port $p is already in use on the host: the RocketMQ cannot be published on it." >&2
      echo "Set RMQ_NAMESRV_PORT / RMQ_BROKER_PORT to free ports, or ROCKETMQ_MANAGE=0 to use the RocketMQ that is already running." >&2
      return 1
    fi
  done

  # The name server listens on the port of the test
  cat > "$WORK/namesrv.conf" <<EOF
listenPort=$RMQ_NAMESRV_PORT
EOF

  # The broker advertises the address of the host (127.0.0.1): the clients that run outside of
  # the container reach it through the published port.
  cat > "$WORK/broker.conf" <<EOF
brokerClusterName = DefaultCluster
brokerName = broker-a
brokerId = 0
brokerRole = ASYNC_MASTER
flushDiskType = ASYNC_FLUSH
namesrvAddr = $RMQ_NAMESRV_CONTAINER:$RMQ_NAMESRV_PORT
brokerIP1 = 127.0.0.1
listenPort = $RMQ_BROKER_PORT
EOF

  docker rm -f "$RMQ_NAMESRV_CONTAINER" "$RMQ_BROKER_CONTAINER" >/dev/null 2>&1 || true
  docker network inspect "$RMQ_NETWORK" >/dev/null 2>&1 || docker network create "$RMQ_NETWORK" >/dev/null

  log "starting the RocketMQ (the image $RMQ_IMAGE)"
  if ! docker run -d --name "$RMQ_NAMESRV_CONTAINER" --network "$RMQ_NETWORK" \
    -p "$RMQ_NAMESRV_PORT:$RMQ_NAMESRV_PORT" \
    -v "$WORK/namesrv.conf:/tmp/namesrv.conf:ro" \
    "$RMQ_IMAGE" nameserver -c /tmp/namesrv.conf >/dev/null; then
    echo "the name server container could not be started" >&2
    return 1
  fi
  if ! docker run -d --name "$RMQ_BROKER_CONTAINER" --network "$RMQ_NETWORK" \
    -e "NAMESRV_ADDR=$RMQ_NAMESRV_CONTAINER:$RMQ_NAMESRV_PORT" \
    -p "$RMQ_BROKER_PORT:$RMQ_BROKER_PORT" -p "$((RMQ_BROKER_PORT + 1)):$((RMQ_BROKER_PORT + 1))" \
    -v "$WORK/broker.conf:/tmp/broker-ci.conf:ro" \
    "$RMQ_IMAGE" broker -c /tmp/broker-ci.conf >/dev/null; then
    echo "the broker container could not be started" >&2
    return 1
  fi
  STARTED_ROCKETMQ=1
  # the clients reach the name server through the published port
  NAMESRV="127.0.0.1:$RMQ_NAMESRV_PORT"
}

stop_rocketmq() {
  docker rm -f "$RMQ_BROKER_CONTAINER" "$RMQ_NAMESRV_CONTAINER" >/dev/null 2>&1 || true
  docker network rm "$RMQ_NETWORK" >/dev/null 2>&1 || true
}

# The name server as the containers see it: the name server is a container of its own, the
# containers of the docker network reach it by its name
RMQ_NAMESRV_ADDR="$RMQ_NAMESRV_CONTAINER:$RMQ_NAMESRV_PORT"

# Waits until the broker is registered with the name server
wait_for_broker() {
  local deadline=$(( $(date +%s) + 90 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if docker exec "$RMQ_BROKER_CONTAINER" sh mqadmin clusterList \
      -n "$RMQ_NAMESRV_ADDR" 2>/dev/null | grep -q "DefaultCluster"; then
      return 0
    fi
    sleep 2
  done
  return 1
}

# Creates the topic of the test on the broker, so that the sink finds it when it starts
create_topic() {
  docker exec "$RMQ_BROKER_CONTAINER" sh mqadmin updateTopic \
    -n "$RMQ_NAMESRV_ADDR" -c DefaultCluster -t "$PHYSICAL_TOPIC" >/dev/null 2>&1 || true
}

# The topics the broker knows about
broker_topics() {
  docker exec "$RMQ_BROKER_CONTAINER" sh mqadmin topicList \
    -n "$RMQ_NAMESRV_ADDR" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
[ -f "$CAPTURE_JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$SINK_JAR" ] || { echo "the sink jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$MQ_JAR" ] || { echo "the RocketMQ add-on is missing: $MQ_JAR, run './mvnw clean install' first" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }

rm -rf "$WORK"
mkdir -p "$LIB_DIR"

# ---------------------------------------------------------------------------
# 1. the RocketMQ
# ---------------------------------------------------------------------------
NAMESRV_HOST=${NAMESRV%%:*}
NAMESRV_PORT=${NAMESRV##*:}

# 1: always start one, auto: start one when there is none at NAMESRV, 0: never
if [ "$ROCKETMQ_MANAGE" = "1" ] \
   || { [ "$ROCKETMQ_MANAGE" = "auto" ] && ! port_open "$NAMESRV_HOST" "$NAMESRV_PORT"; }; then
  start_rocketmq || { echo "the RocketMQ could not be started" >&2; exit 1; }
  if ! wait_for_broker; then
    echo "the broker did not register with the name server" >&2
    docker logs "$RMQ_BROKER_CONTAINER" 2>&1 | tail -30 >&2 || true
    exit 1
  fi
  pass "the RocketMQ is up"
  # the script started its own RocketMQ: the address of the name server has changed
  NAMESRV_HOST=${NAMESRV%%:*}
  NAMESRV_PORT=${NAMESRV##*:}
fi

port_open "$NAMESRV_HOST" "$NAMESRV_PORT" \
  || { echo "the RocketMQ is not reachable on $NAMESRV" >&2; exit 1; }
info "the name server is at $NAMESRV"

if [ "$STARTED_ROCKETMQ" = "1" ]; then
  # The topic of the test is created before the sink starts, so that the consumer knows its route
  # right away (otherwise it takes a poll of the name server to find it)
  create_topic
fi

# ---------------------------------------------------------------------------
# 2. the fixture
# ---------------------------------------------------------------------------
log "preparing the source database"
# The source has to send the column names of the position in the binlog: the capture rebuilds the
# schema of a table from them when the source is ahead of it. Without them the capture blocks on
# the rows of that window: they are not lost, but they are not published either.
if ! enable_row_metadata; then
  fail "the source does not send the row metadata" \
       "the server did not accept binlog_row_metadata=FULL"
fi
# The source has to send the whole row: the columns that did not change are not in the image of a
# row otherwise, and the landing would overwrite them with NULL.
if ! enable_row_image; then
  fail "the source does not send the whole row" \
       "the server did not accept binlog_row_image=FULL"
fi
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
CREATE TABLE IF NOT EXISTS $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  PRIMARY KEY(id),
  UNIQUE KEY uk_order_no(order_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DELETE FROM $DB.$TABLE;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 3. the add-on of the implementation
# ---------------------------------------------------------------------------
# No implementation of the message queue is built into the applications: the jar of the
# implementation is dropped into the lib/ directory, the launcher puts that directory on the
# classpath
log "installing the RocketMQ add-on"
cp "$MQ_JAR" "$LIB_DIR/"
info "$(basename "$MQ_JAR") -> $LIB_DIR"

# ---------------------------------------------------------------------------
# 4. the capture and the sink
# ---------------------------------------------------------------------------
log "starting the capture (mq=rocketmq)"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_DIR" "$CAPTURE_LAUNCHER" \
  --server.port="$PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$CDC_USER" \
  --cdc.capture.mysql.password="$CDC_PASSWORD" \
  --cdc.capture.mysql.server-id=10001 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=rocketmq \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.namesrv="$NAMESRV" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
PIDS+=($!)

log "starting the sink (mq=rocketmq)"
# The pattern is narrowed down to the topic of the test: the broker may still hold the messages
# of the topics of the previous runs, and a message that the sink cannot decode would block the
# topic it belongs to.
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_DIR" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=rocketmq \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="$GROUP_ID" \
  --cdc.sink.mq.topic-pattern="^flink\\.$DB\\.$TABLE.*" \
  --cdc.sink.mq.options.namesrv="$NAMESRV" \
  --cdc.sink.instance-id=rocketmq-e2e \
  > "$WORK/sink.log" 2>&1 &
PIDS+=($!)

# the capture has to be connected and the sink has to be running
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  CONNECTED=$(json_get "localhost:$PORT/status" connected)
  RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
  [ "$CONNECTED" = "True" ] && [ "$RUNNING" = "True" ] && break
  sleep 1
done
CONNECTED=$(json_get "localhost:$PORT/status" connected)
RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
[ "$CONNECTED" = "True" ] || { fail "the capture did not connect to MySQL"; tail -20 "$WORK/capture.log" >&2; exit 1; }
[ "$RUNNING" = "True" ] || { fail "the sink did not start"; tail -20 "$WORK/sink.log" >&2; exit 1; }
pass "the capture and the sink are running"

# the type of the queue and the discovered implementations
MQ_TYPE=$(json_get "localhost:$PORT/status" mq.type)
SINK_MQ_TYPE=$(json_get "localhost:$SINK_PORT/status" mq.type)
[ "$MQ_TYPE" = "rocketmq" ] && pass "the capture uses the RocketMQ implementation" \
                           || fail "the capture uses $MQ_TYPE"
[ "$SINK_MQ_TYPE" = "rocketmq" ] && pass "the sink uses the RocketMQ implementation" \
                                || fail "the sink uses $SINK_MQ_TYPE"
QUEUES=$(json_get "localhost:$PORT/status" spi.messageQueues)
case "$QUEUES" in
  *rocketmq*) pass "the add-on is discovered by the SPI" ;;
  *) fail "the RocketMQ implementation was not discovered: $QUEUES" ;;
esac

# ---------------------------------------------------------------------------
# 5. the workload
# ---------------------------------------------------------------------------
# The rows are inserted in one statement, the row that carries the order is updated several
# times: the messages of a row share a queue, so their order has to survive the round trip.
log "inserting the rows"
VALUES=""
for i in $(seq -w 1 "$ROWS"); do
  [ -n "$VALUES" ] && VALUES="$VALUES,"
  VALUES="$VALUES('RMQ-$i',$i.0000)"
done
mysql_root "$DB" -e "
  INSERT INTO $TABLE(order_no,amount) VALUES $VALUES;
  INSERT INTO $TABLE(order_no,amount) VALUES ('RMQ-ORDER',0.0000);"

log "updating the row that carries the order"
# The row is addressed by its key: the name of the row changes with every update
ORDER_ID=$(mysql_root -N -B "$DB" -e "SELECT id FROM $TABLE WHERE order_no='RMQ-ORDER';")
for i in $(seq 1 "$UPDATES"); do
  mysql_root "$DB" -e "UPDATE $TABLE SET order_no='RMQ-ORDER-$i' WHERE id=$ORDER_ID;"
done

# a row is deleted, the deletion is a message of its own
mysql_root "$DB" -e "DELETE FROM $TABLE WHERE order_no='RMQ-01';"

# the number of the messages: the rows, the row of the order, its updates and the deletion
EXPECTED=$(( ROWS + 1 + UPDATES + 1 ))

if wait_for_handled "$EXPECTED" 120; then
  pass "the sink handled the $EXPECTED messages"
else
  fail "the sink handled only $(handled_count) of the $EXPECTED messages"
  tail -30 "$WORK/sink.log" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# 6. the verification
# ---------------------------------------------------------------------------
log "checking the rows that landed"
LANDED=$(handled_order_nos | wc -l)
info "$LANDED messages were handled"

# every row of the source arrived
MISSING=""
for i in $(seq -w 1 "$ROWS"); do
  handled_order_nos | grep -qx "RMQ-$i" || MISSING="$MISSING RMQ-$i"
done
[ -z "$MISSING" ] && pass "every row of the source arrived" \
                  || fail "the rows are missing:$MISSING"

# the updates of the row that carries the order kept their order
log "checking the order of the changes of a row"
ORDER=$(handled_order_nos | grep "^RMQ-ORDER" | tr '\n' ' ' || true)
EXPECTED_ORDER="RMQ-ORDER"
for i in $(seq 1 "$UPDATES"); do
  EXPECTED_ORDER="$EXPECTED_ORDER RMQ-ORDER-$i"
done
info "delivered: $ORDER"
case "$ORDER" in
  "$EXPECTED_ORDER"*) pass "the changes of the row kept their order" ;;
  *) fail "the changes of the row are out of order (expected:$EXPECTED_ORDER)" ;;
esac

# the headers of the messages survived the round trip
log "checking the headers of the messages"
if grep -q "\[SINK\] topic=$CDC_TOPIC op=insert db=$DB table=$TABLE " "$WORK/sink.log"; then
  pass "the topic and the headers survived the round trip"
else
  fail "the headers of the messages are wrong"
  grep "\[SINK\]" "$WORK/sink.log" | head -3 >&2
fi

# ---------------------------------------------------------------------------
# 7. the offsets
# ---------------------------------------------------------------------------
log "checking the committed offsets"
OFFSETS=$(json_get "localhost:$SINK_PORT/offsets" committed)
info "$OFFSETS"
case "$OFFSETS" in
  *"$CDC_TOPIC"*) pass "the sink committed its offsets on the broker" ;;
  *) fail "the committed offsets are empty" ;;
esac

# ---------------------------------------------------------------------------
# 8. the topic on the broker
# ---------------------------------------------------------------------------
if [ "$STARTED_ROCKETMQ" = "1" ]; then
  log "checking the name of the topic on the broker"
  TOPICS=$(broker_topics)
  if echo "$TOPICS" | grep -q "^$PHYSICAL_TOPIC"; then
    pass "the topic on the broker is $PHYSICAL_TOPIC (RocketMQ has no dots)"
  else
    fail "the topic on the broker is not $PHYSICAL_TOPIC"
    echo "$TOPICS" >&2
  fi
fi

# ---------------------------------------------------------------------------
# result
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe RocketMQ end-to-end test passed\033[0m\n'
else
  printf '\033[1;31mthe RocketMQ end-to-end test FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
