#!/usr/bin/env bash
#
# The end-to-end verification of the permanent refusal of a Kafka broker.
#
#   ./scripts/kafka-refusal-e2e.sh
#
# What it verifies:
#   1. a broker that refuses a record for good (a record that is bigger than the broker
#      accepts) stops the delivery of the capture: the log holds "The delivery stops: a
#      message will never be delivered:" and the readiness answers 503 with the reason;
#   2. the position of the capture does not pass the batch that was not delivered: the file
#      of the offset still holds the position of the last delivered batch;
#   3. the permanent failure is not retried for ever: the log does not fill up with the
#      attempts of the publisher (the number of the attempts does not grow);
#   4. the sink whose landing refuses a change for good stops the consumption: it commits
#      no position and its readiness answers 503 with the reason;
#   5. an outage is a different behaviour: a broker that is not there is a transient
#      failure, the capture retries it (the number of the attempts grows) and it stays
#      ready - the two must not be confused.
#
# The broker of the test is a container of its own: it listens on a port of its own and it
# is thrown away at the end of the run. It refuses the messages for good: the biggest
# message it accepts is "KAFKA_MAX_MESSAGE_BYTES" (16 KiB by default) and the row of the
# test is bigger than that. The broker answers RecordTooLargeException, which is one of the
# failures that a retry cannot fix (the list of the implementation of the queue:
# cdc-mq-kafka/src/main/java/com/dyrnq/cdc/mq/kafka/KafkaErrors.java).
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), docker, the built capture, sink
# and cdc-mq-kafka jars, the built cdc-sink-jdbc jar, the mysql client, curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   CDC_USER, CDC_PASSWORD         the account of the capture
#   DB                             the database of the source (default demo)
#   TABLE                          the table of the source (default t_refusal_<stamp>)
#   DEST                           the database of the destination (default
#                                  cdc_kafka_refusal_dest)
#   PORT, SINK_PORT                the ports of the capture and of the sink (default: a free
#                                  port of the machine)
#   KAFKA_PORT                     the port of the broker of the test (default: a free port of
#                                  the machine)
#   KAFKA_CONTAINER                the container of the broker of the test
#   KAFKA_IMAGE                    the image of the broker (default apache/kafka:3.7.0)
#   KAFKA_REGISTRY                 the registry of the machine (default 192.168.6.130:5000);
#                                  it is the fallback when the image of the Docker Hub
#                                  cannot be pulled
#   KAFKA_MAX_MESSAGE_BYTES        the size of the biggest message the broker accepts
#                                  (default 16384)
#   BIG_VALUE_BYTES                the size of the value that the broker refuses (default
#                                  49152)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
# The implementation of the message queue is an add-on: the jar is dropped into the lib/
# directory of the applications, the launcher puts that directory on the classpath.
MQ_JAR="$ROOT/cdc-mq-kafka/target/cdc-mq-kafka.jar"
# The landing of the sink is an add-on too (the generic JDBC landing).
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-kafka-refusal-e2e}
# The add-on jars: one directory for the capture, one for the sink
LIB_CAPTURE="$WORK/lib-capture"
LIB_SINK="$WORK/lib-sink"
# The file of the checks and the file of the offset of the capture
CHECKS="$WORK/checks.tsv"
OFFSET_FILE="$WORK/offset.json"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

DB=${DB:-demo}
# The table carries a stamp: every run has a topic of its own, and the messages of a
# previous run are still in the topic of the broker of a previous run.
STAMP=$(date +%s)
OWN_TABLE=0
if [ -z "${TABLE:-}" ]; then
  TABLE="t_refusal_$STAMP"
  OWN_TABLE=1
fi
# The database of the destination: the table of the destination is built by the test (the
# landing of the sink would build it out of the schema of the source, and the schema of the
# source fits the value of the row - the refusal of the test needs a destination that does
# not fit it).
DEST=${DEST:-cdc_kafka_refusal_dest}
# Whether the database of the destination was there before the test: a database that the test
# has created is dropped at the end, a database that was there before is not.
OWN_DEST=0

# The ports of the processes of the test: the ones of the machine are taken (3306, 6379, 9200
# and 5432), so they are free ports when the environment does not name them.
PORT=${PORT:-}
SINK_PORT=${SINK_PORT:-}
# The second capture of the test (the outage): it talks to a port that nobody listens on.
OUTAGE_PORT=${OUTAGE_PORT:-}
OUTAGE_OFFSET="$WORK/offset-outage.json"

# The broker of the test: a container of its own, on a port of its own.
KAFKA_CONTAINER=${KAFKA_CONTAINER:-cdc-kafka-refusal-e2e}
KAFKA_PORT=${KAFKA_PORT:-}
# The image of the broker. The plain name is the one of the scripts of the repository: the
# Docker Hub is not reachable from every machine, and the registry of the machine carries the
# same image. The registry is the fallback when the image of the Docker Hub cannot be pulled.
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:3.7.0}
KAFKA_REGISTRY=${KAFKA_REGISTRY:-192.168.6.130:5000}
# The biggest message the broker accepts: the row of the test is bigger than that.
KAFKA_MAX_MESSAGE_BYTES=${KAFKA_MAX_MESSAGE_BYTES:-16384}
# The size of the value that the broker refuses.
BIG_VALUE_BYTES=${BIG_VALUE_BYTES:-49152}

# The topic of the messages: the capture builds it out of the database and of the table.
TOPIC="flink.$DB.$TABLE"

FAILED=0
PIDS=()

# ---------------------------------------------------------------------------
# the output
# ---------------------------------------------------------------------------
log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  record failed "$1" "${2:-}"
  FAILED=1
}

# ---------------------------------------------------------------------------
# the helpers
# ---------------------------------------------------------------------------

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, e.g. counters.handled; an empty string when the endpoint is
# unreachable).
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

# The value of a field of a JSON file: json_file_get <file> <path>
json_file_get() {
  python3 -c '
import json, sys
path = sys.argv[2].split(".")
try:
    with open(sys.argv[1]) as fh:
        value = json.load(fh)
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
' "$1" "$2" 2>/dev/null || true
}

# The HTTP code of an endpoint: http_code <url>
http_code() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 3 "$1" 2>/dev/null || echo "000"
}

# The status of the readiness of a process: ready_code <port>
#
# The liveness (/health) always answers 200: it only tells that the process is alive. The
# readiness (/ready) answers 200 when the process can do its work and 503 when it cannot.
ready_code() {
  http_code "localhost:$1/ready"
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

# Waits until a port accepts a connection: wait_for_port <host> <port> <timeout>
wait_for_port() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    port_open "$1" "$2" && return 0
    sleep 1
  done
  return 1
}

# Waits until the readiness of a process answers a code: wait_for_code <port> <code> <timeout>
wait_for_code() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(ready_code "$1")" = "$2" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until a pattern shows up in a log file: wait_for_log <file> <pattern> <timeout>
wait_for_log() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    grep -q -- "$2" "$1" 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

# The number of the lines of a log that match a pattern: count_lines <file> <pattern>
count_lines() {
  local n
  n=$(grep -c -- "$2" "$1" 2>/dev/null || true)
  echo "${n:-0}"
}

# Whether a topic has a committed offset in the group of the sink:
# has_committed_offset <port> <topic>
has_committed_offset() {
  { curl -s --max-time 5 "localhost:$1/offsets" 2>/dev/null || true; } | python3 -c '
import json, sys
topic = sys.argv[1]
try:
    data = json.load(sys.stdin)
except Exception:
    print("no")
    sys.exit(0)
committed = data.get("committed") or {}
print("yes" if topic in committed else "no")
' "$2" 2>/dev/null || echo "no"
}

# The free ports of the test: free_ports <number>
free_ports() {
  python3 - "$1" <<'PY'
import socket, sys

sockets = []
ports = []
for _ in range(int(sys.argv[1])):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("0.0.0.0", 0))
    sockets.append(sock)
    ports.append(sock.getsockname()[1])
for sock in sockets:
    sock.close()
print(" ".join(str(port) for port in ports))
PY
}

# ---------------------------------------------------------------------------
# the broker of the test
# ---------------------------------------------------------------------------

# Whether the name of an image carries a registry: image_has_registry <image>
#
# "apache/kafka:3.7.0" does not (the Docker Hub), "192.168.6.130:5000/apache/kafka:4.4.0"
# does (the registry of the machine).
image_has_registry() {
  case "$1" in
    */*)
      local first="${1%%/*}"
      case "$first" in
        *.*|*:*|localhost) return 0 ;;
      esac
      ;;
  esac
  return 1
}

# Starts the broker of the test: the biggest message it accepts is small, so that it
# refuses the row of the test for good.
start_kafka() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local image="$KAFKA_IMAGE"
  if ! image_has_registry "$image" && [ -n "$KAFKA_REGISTRY" ]; then
    # The image of the Docker Hub is tried first (the CI pulls it), and the registry of the
    # machine is the fallback (the Docker Hub is not reachable from here).
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      log "pulling the image $image"
      timeout 180 docker pull "$image" >/dev/null 2>&1 || true
    fi
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      image="$KAFKA_REGISTRY/$KAFKA_IMAGE"
      log "the image $KAFKA_IMAGE is not available, the image $image is used"
      timeout 300 docker pull "$image" >/dev/null 2>&1 || true
    fi
  fi
  log "starting the Kafka (the image $image)"
  docker rm -f "$KAFKA_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$KAFKA_CONTAINER" \
    -p "$KAFKA_PORT:9092" \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$KAFKA_PORT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_NUM_PARTITIONS=1 \
    -e "KAFKA_MESSAGE_MAX_BYTES=$KAFKA_MAX_MESSAGE_BYTES" \
    "$image" >/dev/null || {
    echo "the Kafka did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  # the broker needs a moment before it accepts a connection
  wait_for_port 127.0.0.1 "$KAFKA_PORT" 120
}

stop_kafka() {
  docker rm -f "$KAFKA_CONTAINER" >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------------------
# the cleanup
# ---------------------------------------------------------------------------
cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  if [ "$OWN_TABLE" = "1" ]; then
    mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  fi
  if [ "$OWN_DEST" = "1" ]; then
    mysql_root -e "DROP DATABASE IF EXISTS $DEST;" >/dev/null 2>&1 || true
  else
    mysql_root -e "DROP TABLE IF EXISTS $DEST.$TABLE;" >/dev/null 2>&1 || true
  fi
  stop_kafka
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 1. the preconditions
# ---------------------------------------------------------------------------
# The working directory: it holds the logs, the file of the checks and the add-on jars. It is
# created before the preconditions, so that a run that fails right away still leaves its checks
# behind.
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_SINK"
: > "$CHECKS"

log "the preconditions"

for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR" "$JDBC_JAR"; do
  if [ ! -f "$jar" ]; then
    fail "the jars of the test are built" "the jar $jar is missing"
    echo "the jar $jar is missing: build it with './mvnw package'" >&2
    exit 1
  fi
done
pass "the jars of the test are built" "the capture, the sink, the queue and the landing"

for tool in docker mysql curl python3; do
  command -v "$tool" >/dev/null || {
    fail "the tools of the test are installed" "the tool $tool is missing"
    exit 1
  }
done
pass "the tools of the test are installed" "docker, mysql, curl and python3"

if ! port_open "$MYSQL_HOST" "$MYSQL_PORT"; then
  fail "the source MySQL is reachable" "the MySQL does not answer on $MYSQL_HOST:$MYSQL_PORT"
  exit 1
fi
pass "the source MySQL is reachable" "the MySQL answers on $MYSQL_HOST:$MYSQL_PORT"

# The ports of the test: the ones of the machine are taken (3306, 6379, 9200, 5432).
read -r FREE_KAFKA FREE_CAPTURE FREE_SINK FREE_OUTAGE FREE_DEAD <<< "$(free_ports 5)"
KAFKA_PORT=${KAFKA_PORT:-$FREE_KAFKA}
PORT=${PORT:-$FREE_CAPTURE}
SINK_PORT=${SINK_PORT:-$FREE_SINK}
OUTAGE_PORT=${OUTAGE_PORT:-$FREE_OUTAGE}
# The port that nobody listens on: it is the broker that is not there (the outage).
OUTAGE_BROKER_PORT=${OUTAGE_BROKER_PORT:-$FREE_DEAD}
info "the ports of the test: capture=$PORT sink=$SINK_PORT outage=$OUTAGE_PORT kafka=$KAFKA_PORT"

# ---------------------------------------------------------------------------
# 2. the fixture of the test
# ---------------------------------------------------------------------------
log "the fixture of the test"

# The account of the capture: it reads the binlog of the source.
mysql_root <<SQL >/dev/null 2>&1 || true
CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
SQL
mysql_root -e "ALTER USER '$CDC_USER'@'%' IDENTIFIED WITH caching_sha2_password BY '$CDC_PASSWORD';" \
  >/dev/null 2>&1 || true

# The source has to send the column names of the position in the binlog and the whole row.
enable_row_metadata || echo "the source did not accept binlog_row_metadata=FULL" >&2
enable_row_image || echo "the source did not accept binlog_row_image=FULL" >&2

# The table of the source: the "note" column holds the value that the broker refuses.
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
DROP TABLE IF EXISTS $DB.$TABLE;
CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note TEXT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
pass "the table of the source is ready" "$DB.$TABLE"

# The table of the destination: the "order_no" column is an integer, and the value of the row
# of the test is not a number. The landing of the sink refuses that change for good (the
# value does not fit the column of the destination), and it is told apart from a failure
# that a retry could fix.
if ! mysql_root -N -B -e "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$DEST';" \
   2>/dev/null | grep -q .; then
  OWN_DEST=1
fi
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DEST;
DROP TABLE IF EXISTS $DEST.$TABLE;
CREATE TABLE $DEST.$TABLE (
  id BIGINT UNSIGNED NOT NULL,
  order_no INT NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note TEXT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
pass "the table of the destination is ready" "$DEST.$TABLE (order_no is an integer there)"

# ---------------------------------------------------------------------------
# 3. the broker of the test
# ---------------------------------------------------------------------------
log "starting the Kafka of the test"
if ! start_kafka; then
  fail "the broker of the test is running" "the container $KAFKA_CONTAINER did not start"
  exit 1
fi
pass "the broker of the test is running" "the broker answers on 127.0.0.1:$KAFKA_PORT"

# ---------------------------------------------------------------------------
# 4. the capture
# ---------------------------------------------------------------------------
log "installing the add-ons (the queue of Kafka and the landing of JDBC)"
cp "$MQ_JAR" "$LIB_CAPTURE/"
cp "$MQ_JAR" "$LIB_SINK/"
cp "$JDBC_JAR" "$LIB_SINK/"
info "$(basename "$MQ_JAR") -> $LIB_CAPTURE, $LIB_SINK"
info "$(basename "$JDBC_JAR") -> $LIB_SINK"

log "starting the capture (mq=kafka)"
# The client of Kafka writes a line per metadata refresh when the broker does not answer: the
# level of the log of the client is lowered, the log of the application stays the same.
JAVA_OPTS="${JAVA_OPTS:-} -Dorg.slf4j.simpleLogger.defaultLogLevel=warn"
export JAVA_OPTS
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$CDC_USER" \
  --cdc.capture.mysql.password="$CDC_PASSWORD" \
  --cdc.capture.mysql.server-id=10001 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=kafka \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.bootstrap-servers="127.0.0.1:$KAFKA_PORT" \
  --cdc.capture.mq.options.topic-partitions=1 \
  --cdc.capture.mq.options.replication-factor=1 \
  --cdc.capture.offset-options.path="$OFFSET_FILE" \
  > "$WORK/capture.log" 2>&1 &
CAPTURE_PID=$!
PIDS+=("$CAPTURE_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$PORT/status" connected)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$PORT/status" connected)" != "True" ]; then
  fail "the capture is connected to the source" "the capture is not connected to $MYSQL_HOST:$MYSQL_PORT"
  tail -30 "$WORK/capture.log" >&2
  exit 1
fi
if [ "$(ready_code "$PORT")" != "200" ]; then
  fail "the capture is ready before the refusal" "the readiness answers $(ready_code "$PORT")"
  tail -30 "$WORK/capture.log" >&2
  exit 1
fi
pass "the capture is connected to the source and it is ready" "the capture delivers into $TOPIC"

# ---------------------------------------------------------------------------
# 5. the row that the broker accepts
# ---------------------------------------------------------------------------
log "publishing a row that the broker accepts"
mysql_root "$DB" -e "INSERT INTO $TABLE (order_no, amount, qty, note) VALUES ('REFUSAL-1', 1.5, 2, 'small');"

DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_file_get "$OFFSET_FILE" position)" != "" ] && break
  sleep 1
done
OFFSET_BEFORE=$(cat "$OFFSET_FILE" 2>/dev/null || true)
OFFSET_BEFORE_FILE=$(json_file_get "$OFFSET_FILE" file)
OFFSET_BEFORE_POS=$(json_file_get "$OFFSET_FILE" position)
PUBLISHED_BEFORE=$(json_get "localhost:$PORT/status" published)
if [ -z "$OFFSET_BEFORE_POS" ] || [ "$OFFSET_BEFORE_POS" = "0" ]; then
  fail "the capture delivered the row that the broker accepts" "the offset of the capture is empty"
  tail -30 "$WORK/capture.log" >&2
  exit 1
fi
pass "the capture delivered the row that the broker accepts" \
     "the offset of the capture is $OFFSET_BEFORE_FILE:$OFFSET_BEFORE_POS"

# ---------------------------------------------------------------------------
# 6. the row that the broker refuses for good
# ---------------------------------------------------------------------------
log "publishing a row that the broker refuses (the value is $BIG_VALUE_BYTES bytes)"
mysql_root "$DB" -e \
  "INSERT INTO $TABLE (order_no, amount, qty, note) VALUES ('BIG-1', 3.5, 4, REPEAT('x', $BIG_VALUE_BYTES));"

if ! wait_for_log "$WORK/capture.log" "The delivery stops: a message will never be delivered:" 120; then
  fail "the capture stops the delivery when the broker refuses a message for good" \
       "the log of the capture does not hold the stop line"
  tail -40 "$WORK/capture.log" >&2
  exit 1
fi
pass "the capture stops the delivery when the broker refuses a message for good" \
     "the log holds the stop line"

# ---------------------------------------------------------------------------
# 7. the checks on the capture
# ---------------------------------------------------------------------------
log "the checks on the capture"

# The reason of the stop is in the log.
STOP_LINE=$(grep -m 1 "The delivery stops: a message will never be delivered:" "$WORK/capture.log" || true)
if [ -n "$STOP_LINE" ]; then
  pass "the log says that the message will never be delivered" \
       "$(printf '%s' "$STOP_LINE" | cut -c1-160)"
else
  fail "the log says that the message will never be delivered" "the stop line is not in the log"
fi

# The readiness of the capture answers 503 with the reason.
READY_CODE=$(ready_code "$PORT")
READY_REASON=$(json_get "localhost:$PORT/ready" reason)
if [ "$READY_CODE" = "503" ] && printf '%s' "$READY_REASON" | grep -q "will never be delivered"; then
  pass "the readiness of the capture answers 503 with the reason" \
       "$READY_CODE $READY_REASON"
else
  fail "the readiness of the capture answers 503 with the reason" \
       "the readiness answers $READY_CODE ($READY_REASON)"
fi

# The position does not pass the batch that was not delivered.
OFFSET_AFTER=$(cat "$OFFSET_FILE" 2>/dev/null || true)
OFFSET_AFTER_FILE=$(json_file_get "$OFFSET_FILE" file)
OFFSET_AFTER_POS=$(json_file_get "$OFFSET_FILE" position)
LAST_OFFSET=$(json_get "localhost:$PORT/status" lastOffset)
if [ "$OFFSET_AFTER" = "$OFFSET_BEFORE" ] && [ "$OFFSET_AFTER_POS" = "$OFFSET_BEFORE_POS" ] \
   && [ "$LAST_OFFSET" = "$OFFSET_BEFORE_FILE:$OFFSET_BEFORE_POS" ]; then
  pass "the position of the capture does not pass the batch that was not delivered" \
       "the offset is still $OFFSET_AFTER_FILE:$OFFSET_AFTER_POS"
else
  fail "the position of the capture does not pass the batch that was not delivered" \
       "the offset moved from $OFFSET_BEFORE_POS to $OFFSET_AFTER_POS (lastOffset=$LAST_OFFSET)"
fi

# The permanent failure is not retried for ever: the number of the attempts does not grow.
ATTEMPTS_1=$(count_lines "$WORK/capture.log" "Failed to deliver to the MQ (attempt #")
STOPS_1=$(count_lines "$WORK/capture.log" "The delivery stops: a message will never be delivered:")
sleep 10
ATTEMPTS_2=$(count_lines "$WORK/capture.log" "Failed to deliver to the MQ (attempt #")
STOPS_2=$(count_lines "$WORK/capture.log" "The delivery stops: a message will never be delivered:")
if [ "$ATTEMPTS_1" = "$ATTEMPTS_2" ] && [ "$STOPS_1" = "$STOPS_2" ] && [ "$STOPS_1" = "1" ]; then
  pass "the permanent failure is not retried for ever" \
       "$STOPS_1 stop line(s), $ATTEMPTS_2 attempt(s) in the log (the number did not grow in 10s)"
else
  fail "the permanent failure is not retried for ever" \
       "the attempts went from $ATTEMPTS_1 to $ATTEMPTS_2, the stop lines from $STOPS_1 to $STOPS_2"
fi

# The refused record was not published: the counter of the published records did not move.
PUBLISHED_AFTER=$(json_get "localhost:$PORT/status" published)
PUBLISH_FAILURES=$(json_get "localhost:$PORT/status" publishFailures)
if [ "$PUBLISHED_BEFORE" = "$PUBLISHED_AFTER" ] && [ "${PUBLISH_FAILURES:-0}" -ge 1 ]; then
  pass "the refused record was not published" \
       "published=$PUBLISHED_AFTER (it was $PUBLISHED_BEFORE), publishFailures=$PUBLISH_FAILURES"
else
  fail "the refused record was not published" \
       "published went from $PUBLISHED_BEFORE to $PUBLISHED_AFTER, publishFailures=$PUBLISH_FAILURES"
fi

# ---------------------------------------------------------------------------
# 8. the sink
# ---------------------------------------------------------------------------
log "starting the sink (mq=kafka, sink=jdbc)"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_SINK" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=kafka \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="cdc-kafka-refusal-e2e" \
  --cdc.sink.mq.topic-pattern="^flink\\.$DB\\.$TABLE$" \
  --cdc.sink.mq.options.bootstrap-servers="127.0.0.1:$KAFKA_PORT" \
  --cdc.sink.mq.options.metadata.max.age.ms=1000 \
  --cdc.sink.sink.type=jdbc \
  "--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC" \
  "--cdc.sink.sink.options.username=$MYSQL_ROOT_USER" \
  "--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD" \
  "--cdc.sink.sink.options.schema=$DEST" \
  --cdc.sink.landing-policy=block \
  --cdc.sink.dead-letter-dir="$WORK/dead-letter" \
  --cdc.sink.instance-id=sink-kafka-refusal \
  > "$WORK/sink.log" 2>&1 &
SINK_PID=$!
PIDS+=("$SINK_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$SINK_PORT/status" running)" != "True" ]; then
  fail "the sink is running" "the sink did not start"
  tail -30 "$WORK/sink.log" >&2
  exit 1
fi
pass "the sink is running" "the sink reads the topic $TOPIC"

# The landing of the sink refuses the row for good: it waits for an operator, the position is
# not committed and the readiness answers 503.
if wait_for_code "$SINK_PORT" 503 90; then
  SINK_REASON=$(json_get "localhost:$SINK_PORT/ready" reason)
  pass "the readiness of the sink answers 503 when the landing refuses a change for good" \
       "$SINK_REASON"
else
  fail "the readiness of the sink answers 503 when the landing refuses a change for good" \
       "the readiness answers $(ready_code "$SINK_PORT")"
  tail -30 "$WORK/sink.log" >&2
fi

# The position of the sink does not pass the change that was not landed.
COMMITTED=$(has_committed_offset "$SINK_PORT" "$TOPIC")
if [ "$COMMITTED" = "no" ]; then
  pass "the position of the sink does not pass the change that was not landed" \
       "the group of the sink committed nothing"
else
  fail "the position of the sink does not pass the change that was not landed" \
       "the group of the sink committed the topic $TOPIC"
fi

# The sink lands nothing while it waits for an operator.
LANDED=$(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.$TABLE;" 2>/dev/null | head -1 | tr -d '\r')
if [ "${LANDED:-1}" = "0" ]; then
  pass "the sink lands nothing while the refusal lasts" \
       "the table of the destination is empty"
else
  fail "the sink lands nothing while the refusal lasts" \
       "the table of the destination holds ${LANDED:-?} row(s)"
fi

# ---------------------------------------------------------------------------
# 9. the outage is a different behaviour
# ---------------------------------------------------------------------------
log "the outage is a different behaviour: a broker that is not there is retried"
#
# A broker that is not reachable is a transient failure: the capture retries it (the number
# of the attempts grows) and it stays ready. The two must not be confused.
#
log "starting a second capture whose broker is not there (127.0.0.1:$OUTAGE_BROKER_PORT)"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$OUTAGE_PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$CDC_USER" \
  --cdc.capture.mysql.password="$CDC_PASSWORD" \
  --cdc.capture.mysql.server-id=10002 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=kafka \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.bootstrap-servers="127.0.0.1:$OUTAGE_BROKER_PORT" \
  --cdc.capture.mq.options.topic-partitions=1 \
  --cdc.capture.mq.options.replication-factor=1 \
  --cdc.capture.mq.options.max.block.ms=2000 \
  --cdc.capture.mq.options.request.timeout.ms=2000 \
  --cdc.capture.mq.options.delivery.timeout.ms=5000 \
  --cdc.capture.mq.options.ensure-topic-retry-ms=1000 \
  --cdc.capture.offset-options.path="$OUTAGE_OFFSET" \
  > "$WORK/capture-outage.log" 2>&1 &
OUTAGE_PID=$!
PIDS+=("$OUTAGE_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$OUTAGE_PORT/status" connected)" = "True" ] && break
  sleep 1
done
mysql_root "$DB" -e "INSERT INTO $TABLE (order_no, amount, qty, note) VALUES ('OUTAGE-1', 5.5, 6, 'outage');"

OUTAGE_ATTEMPTS_1=$(count_lines "$WORK/capture-outage.log" "Failed to deliver to the MQ (attempt #")
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  OUTAGE_ATTEMPTS_2=$(count_lines "$WORK/capture-outage.log" "Failed to deliver to the MQ (attempt #")
  [ "$OUTAGE_ATTEMPTS_2" -gt "$OUTAGE_ATTEMPTS_1" ] && break
  sleep 2
done
OUTAGE_ATTEMPTS_3=$(count_lines "$WORK/capture-outage.log" "Failed to deliver to the MQ (attempt #")
OUTAGE_READY=$(ready_code "$OUTAGE_PORT")
if [ "$OUTAGE_ATTEMPTS_3" -gt "$OUTAGE_ATTEMPTS_1" ] && [ "$OUTAGE_READY" = "200" ]; then
  pass "an unreachable broker is retried (a transient failure, not a permanent refusal)" \
       "$OUTAGE_ATTEMPTS_3 attempts in the log, the readiness answers $OUTAGE_READY"
else
  fail "an unreachable broker is retried (a transient failure, not a permanent refusal)" \
       "$OUTAGE_ATTEMPTS_3 attempts in the log, the readiness answers $OUTAGE_READY"
fi

kill -9 "$OUTAGE_PID" 2>/dev/null || true

# ---------------------------------------------------------------------------
# 10. the summary
# ---------------------------------------------------------------------------
log "the summary"
TOTAL=$(count_lines "$CHECKS" ".")
OK=$(count_lines "$CHECKS" "^ok")
KO=$(count_lines "$CHECKS" "^failed")
info "$OK check(s) passed, $KO failed (of $TOTAL)"
info "the logs of the test: $WORK"

if [ "$KO" != "0" ]; then
  FAILED=1
fi
exit "$FAILED"
