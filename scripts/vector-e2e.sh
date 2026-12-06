#!/usr/bin/env bash
#
# The end-to-end verification of the VECTOR column of MySQL 9.7.
#
#   ./scripts/vector-e2e.sh
#
# The VECTOR type arrived with MySQL 9.0: a column of that type holds a vector of floats, and
# the server keeps it as the bytes of the floats (a float32 in the little endian order, one
# after the other). The binlog carries those bytes, and the capture has to decode them and to
# carry them without losing one of them.
#
# What it verifies:
#   1. the capture reads a VECTOR column of a MySQL 9.7 and publishes the bytes of the vector:
#      the value of the message is the base64 of the bytes of the source, byte for byte;
#   2. the type of the column is carried by the schema of the message (the cdc.schema header),
#      and it is the binary one: a vector is not a text, and a landing that reads it as a text
#      would mangle it;
#   3. the JDBC landing carries the vector in a binary column of the destination, and the bytes
#      of the destination are the bytes of the source;
#   4. the Elasticsearch landing carries the vector in a binary field of the index, and the bytes
#      of the document are the bytes of the source.
#
# The script starts a MySQL of its own: the VECTOR type is only in MySQL 9.0 and later, and the
# version of the source is a property of the whole run in the matrix of the combinations (there
# the cells of the 9.7 read a MySQL of the 9.7 as well, but the matrix does not have a column
# of that type). It starts an Elasticsearch when there is none.
#
# The environment:
#   MYSQL_IMAGE             the image of the source (default mysql:9.7.4)
#   MYSQL_PORT              the port of the source (default 3319)
#   MYSQL_CONTAINER         the container of the source
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT  the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX            the prefix of the keys of the queue (default cdc-vector-e2e)
#   ES_URL                  the cluster of the landing (default http://127.0.0.1:9200)
#   ES_IMAGE                the image of the cluster (default library/elasticsearch:8.15.5)
#   ES_PORT                 the port of the cluster (default 9200)
#   CAPTURE_PORT            the port of the capture (default 8130)
#   SINK_JDBC_PORT          the port of the JDBC landing (default 8131)
#   SINK_ES_PORT            the port of the Elasticsearch landing (default 8132)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
ES_JAR="$ROOT/cdc-sink-es/target/cdc-sink-es.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-vector-e2e}
# The add-on jars: one directory per landing, so that the classpath of a sink holds one landing
# only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_JDBC="$WORK/lib-jdbc"
LIB_ES="$WORK/lib-es"

# The source: a MySQL of its own, because the VECTOR type is only in MySQL 9.0 and later.
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql:9.7.4}
MYSQL_CONTAINER=${MYSQL_CONTAINER:-cdc-vector-mysql}
MYSQL_PORT=${MYSQL_PORT:-3319}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
# The flags of the source: the binary log is on, in the row format, with the whole image of the
# row.
MYSQL_FLAGS=(--server-id=1 --binlog-format=ROW --binlog-row-image=FULL --log-bin=binlog)

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-vector-e2e}

# The cluster of the landing of Elasticsearch: the one that is there is used, and one is started
# when there is none.
ES_URL=${ES_URL:-http://127.0.0.1:9200}
ES_IMAGE=${ES_IMAGE:-library/elasticsearch:8.15.5}
ES_CONTAINER=${ES_CONTAINER:-cdc-vector-es}
ES_PORT=${ES_PORT:-9200}
STARTED_ES=0

CAPTURE_PORT=${CAPTURE_PORT:-8130}
SINK_JDBC_PORT=${SINK_JDBC_PORT:-8131}
SINK_ES_PORT=${SINK_ES_PORT:-8132}

# The database of the source and the table that holds the vector
DB=${DB:-vecdemo}
TABLE=${TABLE:-tvec}
# The database of the JDBC landing and the index of the Elasticsearch landing
DEST=${DEST:-vecdest}
INDEX=${INDEX:-$DB.$TABLE}

# The vector of the test: the floats are exactly representable in a float32, so the bytes of
# the source are the bytes of the values.
VECTOR_TEXT=${VECTOR_TEXT:-'[1,2,3]'}
VECTOR_ID=${VECTOR_ID:-1}

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; FAILED=1; }

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  if [ "${STARTED_ES:-0}" = "1" ]; then
    docker rm -f "$ES_CONTAINER" >/dev/null 2>&1 || true
  fi
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The bytes of the vector in the source, in hexadecimal: the server keeps the vector as the
# bytes of the floats, and those bytes are what has to survive the trip.
source_bytes() {
  mysql_root -N -B "$DB" -e "SELECT HEX(v) FROM $TABLE WHERE id = $VECTOR_ID;" 2>/dev/null | tr -d '\r' || true
}

# The bytes of the vector in a message, in hexadecimal: the value of the message is the base64
# of the bytes.
message_bytes() {
  printf '%s' "$1" | python3 -c '
import base64, sys
value = sys.stdin.read().strip()
print(base64.b64decode(value).hex().upper())
'
}

# The value of the column of a message: the body of the message is JSON.
message_value() {
  printf '%s' "$1" | python3 -c '
import json, sys
print(json.load(sys.stdin)["row"]["v"])
'
}

# The type of the column of the schema of a message: the schema is the header of the message.
schema_type() {
  printf '%s' "$1" | python3 -c '
import json, sys
for column in json.load(sys.stdin)["columns"]:
    if column["name"] == "v":
        print(column["type"])
'
}

# The body of the first message of the table of the test.
first_message() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" --field body stream 2>/dev/null | head -1
}

# The schema of the first message of the table of the test.
first_schema() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" --field cdc.schema stream 2>/dev/null | head -1
}

# The value of the column of the document of the index: the documents are found by the value of
# the column of the primary key.
es_value() {
  curl -s --max-time 10 "$ES_URL/$INDEX/_search" -H 'Content-Type: application/json' \
    -d "{\"query\":{\"term\":{\"id\":$VECTOR_ID}}}" 2>/dev/null | python3 -c '
import json, sys
try:
    hits = json.load(sys.stdin).get("hits", {}).get("hits", [])
except Exception:
    hits = []
print(hits[0]["_source"]["v"] if hits else "")
'
}

# The type of the field of the column in the mapping of the index.
es_field_type() {
  curl -s --max-time 10 "$ES_URL/$INDEX/_mapping" 2>/dev/null | python3 -c '
import json, sys
try:
    mapping = json.load(sys.stdin)
except Exception:
    mapping = {}
for body in mapping.values():
    field = body.get("mappings", {}).get("properties", {}).get("v", {})
    print(field.get("type", ""))
'
}

# Waits until the message of the row of the test is in the stream: wait_for_message <timeout>
wait_for_message() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ -n "$(first_message)" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the answer of an endpoint of the capture is 200: wait_for_ready <port> <timeout>
wait_for_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "localhost:$1/ready" 2>/dev/null || echo 000)" = "200" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_JDBC" "$LIB_ES"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
done
for jar in "$JDBC_JAR" "$ES_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source
# ---------------------------------------------------------------------------
log "the source (a MySQL of the image $MYSQL_IMAGE)"
command -v docker >/dev/null || { echo "docker is missing" >&2; exit 1; }
docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
docker run -d --name "$MYSQL_CONTAINER" \
  -p "$MYSQL_PORT:3306" \
  -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
  "$MYSQL_IMAGE" "${MYSQL_FLAGS[@]}" >/dev/null \
  || { echo "the source did not start: the image $MYSQL_IMAGE could not be pulled or run" >&2; exit 1; }

# The server needs a moment before it accepts the connections: the first start writes the data
# directory.
deadline=$(( $(date +%s) + 180 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if mysql_root -e "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source did not become ready on 127.0.0.1:$MYSQL_PORT" >&2; exit 1; }
info "the source is a MySQL $(mysql_root -N -B -e 'SELECT VERSION();' | tr -d '\r')"

# The table of the test: a column of the VECTOR type of MySQL 9.
mysql_root -e "
  DROP DATABASE IF EXISTS $DB;
  CREATE DATABASE $DB;
  CREATE TABLE $DB.$TABLE (
    id INT NOT NULL PRIMARY KEY,
    name VARCHAR(32) NULL,
    v VECTOR(3) NULL
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE holds a column of the VECTOR type"

# ---------------------------------------------------------------------------
# 2. the cluster of Elasticsearch
# ---------------------------------------------------------------------------
log "the cluster of Elasticsearch"
if curl -s --max-time 5 "$ES_URL" >/dev/null 2>&1; then
  info "the cluster $ES_URL is used as it is"
else
  docker rm -f "$ES_CONTAINER" >/dev/null 2>&1 || true
  # The cluster refuses to start when the default of Linux is left alone
  sysctl -w vm.max_map_count=262144 >/dev/null 2>&1 || true
  docker run -d --name "$ES_CONTAINER" \
    -p "$ES_PORT:9200" \
    -e "discovery.type=single-node" \
    -e "xpack.security.enabled=false" \
    -e "xpack.security.http.ssl.enabled=false" \
    -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
    -e "cluster.name=cdc-vector" \
    "$ES_IMAGE" >/dev/null \
    || { echo "the cluster did not start: the image $ES_IMAGE could not be pulled or run" >&2; exit 1; }
  STARTED_ES=1
  deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if curl -s --max-time 10 "$ES_URL/_cluster/health?wait_for_status=yellow&timeout=10s" 2>/dev/null \
       | grep -q '"status"'; then
      break
    fi
    sleep 2
  done
  curl -s --max-time 10 "$ES_URL/_cluster/health" 2>/dev/null | grep -q '"status"' \
    || { echo "the cluster did not become ready on $ES_URL" >&2; exit 1; }
  info "the cluster $ES_URL is ready"
fi

# ---------------------------------------------------------------------------
# 3. the capture
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$CAPTURE_PORT" \
  --cdc.capture.mysql.host=127.0.0.1 \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
  --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.capture.mysql.server-id=4444 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 4. the vector
# ---------------------------------------------------------------------------
log "the row that holds the vector"
mysql_root "$DB" -e "
  INSERT INTO $TABLE(id, name, v) VALUES
    ($VECTOR_ID, 'vec-a', string_to_vector('$VECTOR_TEXT'));"

if wait_for_message 60; then
  pass "the capture published the row that holds the vector"
else
  fail "the capture did not publish the row that holds the vector" \
       "the stream of the table is empty"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

BODY=$(first_message || true)
SCHEMA=$(first_schema || true)
SOURCE=$(source_bytes || true)

# The bytes of the vector are the ones of the source: the value of the message is the base64 of
# the bytes of the server.
MESSAGE=$(message_bytes "$(message_value "$BODY" || true)" || true)
if [ -n "$SOURCE" ] && [ "$MESSAGE" = "$SOURCE" ]; then
  pass "the capture publishes the bytes of the vector ($SOURCE)"
else
  fail "the capture does not publish the bytes of the vector" \
       "the source holds $SOURCE, the message holds $MESSAGE"
fi

# The type of the column is the binary one: a vector is not a text, and a landing that reads it
# as a text would mangle it.
TYPE=$(schema_type "$SCHEMA" || true)
if [ "$TYPE" = "BLOB" ]; then
  pass "the schema of the message carries the column as a binary one (BLOB)"
else
  fail "the schema of the message does not carry the column as a binary one" \
       "the type of the column is $TYPE"
fi

# The capture did not complain about the column.
if grep -qiE "cannot decode|undecodable|cannot be decoded" "$WORK/capture.log"; then
  fail "the capture complained about the column of the vector" \
       "$(grep -iE "cannot decode|undecodable|cannot be decoded" "$WORK/capture.log" | head -1)"
else
  pass "the capture did not complain about the column of the vector"
fi

# ---------------------------------------------------------------------------
# 5. the JDBC landing
# ---------------------------------------------------------------------------
log "the JDBC landing"
cp "$MQ_JAR" "$LIB_JDBC/"
cp "$JDBC_JAR" "$LIB_JDBC/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_JDBC" "$SINK_LAUNCHER" \
  --server.port="$SINK_JDBC_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.group-id=cdc-vector-e2e-jdbc \
  --cdc.sink.mq.topic-pattern="^flink\\..*" \
  --cdc.sink.sink.type=jdbc \
  "--cdc.sink.sink.options.url=jdbc:mysql://127.0.0.1:$MYSQL_PORT/$DB?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC" \
  --cdc.sink.sink.options.username="$MYSQL_ROOT_USER" \
  --cdc.sink.sink.options.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.sink.sink.options.schema="$DEST" \
  --cdc.sink.sink.options.apply-ddl=true \
  > "$WORK/sink-jdbc.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$SINK_JDBC_PORT" 90; then
  pass "the JDBC landing is ready"
else
  fail "the JDBC landing is not ready" "the log of the landing is in $WORK/sink-jdbc.log"
  tail -20 "$WORK/sink-jdbc.log" >&2 || true
  exit 1
fi

# The row lands in the destination, and its bytes are the ones of the source.
deadline=$(( $(date +%s) + 90 ))
LANDED=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  LANDED=$(mysql_root -N -B "$DEST" -e "SELECT HEX(v) FROM $TABLE WHERE id = $VECTOR_ID;" 2>/dev/null | tr -d '\r' || true)
  [ -n "$LANDED" ] && break
  sleep 1
done
if [ -n "$LANDED" ] && [ "$LANDED" = "$SOURCE" ]; then
  pass "the JDBC landing holds the bytes of the vector ($LANDED)"
else
  fail "the JDBC landing does not hold the bytes of the vector" \
       "the source holds $SOURCE, the destination holds ${LANDED:-nothing}"
fi

# The column of the destination is a binary one: a text column would mangle the bytes.
COLUMN_TYPE=$(mysql_root -N -B "$DEST" -e "
  SELECT DATA_TYPE FROM information_schema.COLUMNS
   WHERE TABLE_SCHEMA = '$DEST' AND TABLE_NAME = '$TABLE' AND COLUMN_NAME = 'v';" 2>/dev/null | tr -d '\r' || true)
case "$COLUMN_TYPE" in
  *blob* | *binary*)
    pass "the column of the destination is a binary one ($COLUMN_TYPE)"
    ;;
  *)
    fail "the column of the destination is not a binary one" \
         "the column v of $DEST.$TABLE is of the type ${COLUMN_TYPE:-unknown}"
    ;;
esac

# ---------------------------------------------------------------------------
# 6. the Elasticsearch landing
# ---------------------------------------------------------------------------
log "the Elasticsearch landing"
cp "$MQ_JAR" "$LIB_ES/"
cp "$ES_JAR" "$LIB_ES/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_ES" "$SINK_LAUNCHER" \
  --server.port="$SINK_ES_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.group-id=cdc-vector-e2e-es \
  --cdc.sink.mq.topic-pattern="^flink\\..*" \
  --cdc.sink.sink.type=es \
  --cdc.sink.sink.options.hosts="$ES_URL" \
  > "$WORK/sink-es.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$SINK_ES_PORT" 90; then
  pass "the Elasticsearch landing is ready"
else
  fail "the Elasticsearch landing is not ready" "the log of the landing is in $WORK/sink-es.log"
  tail -20 "$WORK/sink-es.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + 90 ))
DOCUMENT=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  DOCUMENT=$(es_value)
  [ -n "$DOCUMENT" ] && break
  sleep 1
done
if [ -n "$DOCUMENT" ]; then
  ES_BYTES=$(message_bytes "$DOCUMENT" || true)
  if [ "$ES_BYTES" = "$SOURCE" ]; then
    pass "the Elasticsearch landing holds the bytes of the vector ($ES_BYTES)"
  else
    fail "the Elasticsearch landing does not hold the bytes of the vector" \
         "the source holds $SOURCE, the document holds $ES_BYTES"
  fi
else
  fail "the Elasticsearch landing did not index the row that holds the vector" \
       "the index $INDEX has no document"
fi

# The field of the index is a binary one: the cluster stores the base64 of the bytes, and it
# gives them back byte for byte.
FIELD_TYPE=$(es_field_type)
if [ "$FIELD_TYPE" = "binary" ]; then
  pass "the field of the index is a binary one (binary)"
else
  fail "the field of the index is not a binary one" \
       "the field v of the index $INDEX is of the type ${FIELD_TYPE:-unknown}"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the VECTOR column passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the VECTOR column FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
