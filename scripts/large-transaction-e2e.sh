#!/usr/bin/env bash
#
# The end-to-end verification of the boundary of a big transaction and of big rows.
#
#   ./scripts/large-transaction-e2e.sh
#
# What it verifies:
#   1. a transaction that is bigger than the limit of the capture
#      (cdc.capture.mysql.max-transaction-bytes) does not pass the capture: the capture says so
#      in its log, it does not publish the rows of that transaction, and it does not die with an
#      OutOfMemoryError;
#   2. the position of the capture does not pass the transaction that was not published: the
#      offset that is stored is still before it;
#   3. the capture reads the transaction again by itself (it cuts the connection and it
#      reconnects), and the memory it uses stays bounded while it does so;
#   4. with the limit raised, the capture publishes the rows of the transaction and the offset
#      moves past it: the transaction is read again from its beginning;
#   5. the PostgreSQL landing reads a batch of big rows with COPY and with a small heap: the
#      rows land, they are the rows of the source, and the sink does not die with an
#      OutOfMemoryError;
#   6. the same rows land the same way with the COPY turned off (the slow path), and the two
#      destinations hold the same rows;
#   7. the fast path does not build the whole batch in memory: the heap of the fast path is not
#      bigger than the one of the slow path by the size of the batch, and the COPY is fed with a
#      reader that renders one row at a time (the source of the landing is checked).
#
# The limit of the size of a transaction is read once, at the startup of the capture: there is no
# way to raise it while the capture runs, so the capture has to be restarted. The test says so.
#
# The environment:
#   MYSQL_IMAGE                 the image of the source (default mysql:8.0.46)
#   MYSQL_CONTAINER             the name of the container of the source
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source (default root/root)
#   CDC_USER, CDC_PASSWORD      the account of the capture (default cdc/cdc123)
#   REDIS_HOST, REDIS_PORT      the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                the prefix of the keys of the queue (default
#                               cdc-large-transaction-e2e)
#   PG_HOST, PG_PORT            the destination PostgreSQL (default 127.0.0.1:5432)
#   PG_USER, PG_PASSWORD, PG_DATABASE      the account of the destination (default
#                               postgres/postgres/postgres)
#   PG_CONTAINER                the container of the PostgreSQL, used when the psql client is not
#                               installed on the host
#   MAX_TRANSACTION_BYTES       the limit of the size of a transaction of the capture that
#                               blocks (default 1048576, one MiB)
#   RECOVERED_MAX_TRANSACTION_BYTES  the limit of the capture that recovers (default 0, no
#                               limit at all)
#   CAPTURE_HEAP                the heap of the capture that blocks (default -Xmx64m)
#   CAPTURE_HEAP_RECOVERED      the heap of the capture that recovers (default -Xmx512m)
#   SINK_HEAP                   the heap of the sinks of the landing (default -Xmx64m)
#   BIG_ROWS, BIG_ROW_SIZE      the rows of the transaction that is too big (default 2048 rows
#                               of 32768 bytes)
#   COPY_ROWS, COPY_ROW_SIZE    the rows of the batch of the COPY (default 200 rows of 65536
#                               bytes; a body is passed as an argument of a command, so a row
#                               cannot be bigger than 128 KiB)
#   WORK                        the directory of the run (default
#                               /tmp/cdc-large-transaction-e2e)
#
# It needs: docker (the source of the test is a container of its own), the built capture and sink
# jars, the built cdc-sink-postgresql and cdc-mq-redis jars, a running Redis, a running
# PostgreSQL, the mysql and the psql clients, curl, python3 and jcmd (the memory of the capture
# is measured with it).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
PG_JAR="$ROOT/cdc-sink-postgresql/target/cdc-sink-postgresql.jar"
# The implementation of the message queue is an add-on: the jar is dropped into the lib/
# directory of the capture and of the sink.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# The source of the landing: the reader that renders the rows of the COPY one at a time.
COPY_READER="$ROOT/cdc-sink-postgresql/src/main/java/com/dyrnq/cdc/sink/postgresql/CopyReader.java"
POSTGRES_WRITER="$ROOT/cdc-sink-postgresql/src/main/java/com/dyrnq/cdc/sink/postgresql/PostgresSinkWriter.java"

# shellcheck source=scripts/lib/matrix-common.sh
. "$ROOT/scripts/lib/matrix-common.sh"

WORK=${WORK:-/tmp/cdc-large-transaction-e2e}
# The file of the checks and the two directories of the add-ons (one per application, so that
# the classpath of the sink holds the landing of PostgreSQL only).
CHECKS="$WORK/checks.tsv"
LIB_CAPTURE="$WORK/lib-capture"
LIB_PG="$WORK/lib-pg"

# The image of the source. Docker Hub is not reachable from every machine: the registry that
# holds the image is a variable, and the plain name of the image is the default.
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql:8.0.46}
MYSQL_CONTAINER=${MYSQL_CONTAINER:-cdc-large-transaction-mysql}
MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-large-transaction-e2e}

PG_HOST=${PG_HOST:-127.0.0.1}
PG_PORT=${PG_PORT:-5432}
PG_USER=${PG_USER:-postgres}
PG_PASSWORD=${PG_PASSWORD:-postgres}
PG_DATABASE=${PG_DATABASE:-postgres}
# The container of the PostgreSQL: it is used when the psql client is not installed on the host
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}

# The limit of the size of a transaction of the capture (bytes); 0 means no limit at all.
MAX_TRANSACTION_BYTES=${MAX_TRANSACTION_BYTES:-1048576}
# The limit of the capture that recovers: the transaction has to fit in the heap this time.
RECOVERED_MAX_TRANSACTION_BYTES=${RECOVERED_MAX_TRANSACTION_BYTES:-0}
# The heap of the capture that blocks, and the one of the capture that recovers (it buffers the
# whole transaction this time, so it needs more room).
CAPTURE_HEAP=${CAPTURE_HEAP:--Xmx64m}
CAPTURE_HEAP_RECOVERED=${CAPTURE_HEAP_RECOVERED:--Xmx512m}
# The heap of the sinks of the landing: the batch of the big rows has to fit in it.
SINK_HEAP=${SINK_HEAP:--Xmx64m}
# The rows of the transaction that is too big, and the rows of the batch of the COPY.
BIG_ROWS=${BIG_ROWS:-2048}
BIG_ROW_SIZE=${BIG_ROW_SIZE:-32768}
COPY_ROWS=${COPY_ROWS:-200}
COPY_ROW_SIZE=${COPY_ROW_SIZE:-65536}

# The names carry a stamp, so that every run has topics of its own: the messages of a run that
# is over are still in the streams of the Redis.
STAMP=$(date +%s)
# The database of the source
DB=${DB:-cdc_lt}
# The table of the small transaction (the one that has to pass the capture)
SMALL_TABLE=${SMALL_TABLE:-t_small_$STAMP}
# The table of the transaction that is too big
BIG_TABLE=${BIG_TABLE:-t_big_$STAMP}
# The table of the batch of the COPY (it is only a topic of the queue: the messages are written
# into the stream of the Redis directly, so that the whole batch is in one poll of the sink)
COPY_TABLE=${COPY_TABLE:-t_copy_$STAMP}
# The schemas of the destination: one for the fast path (the COPY), one for the slow path.
COPY_SCHEMA=${COPY_SCHEMA:-cdc_lt_copy}
NOCOPY_SCHEMA=${NOCOPY_SCHEMA:-cdc_lt_nocopy}
# The topics of the queue
BIG_TOPIC="flink.$DB.$BIG_TABLE"
COPY_TOPIC="flink.$DB.$COPY_TABLE"
# The groups of the sinks: one for the fast path, one for the slow path. They are two groups, so
# that both of them see every message of the batch.
GROUP_COPY=${GROUP_COPY:-cdc-large-transaction-e2e-copy}
GROUP_NOCOPY=${GROUP_NOCOPY:-cdc-large-transaction-e2e-nocopy}
# The JDBC URL of the destination
PG_URL=${PG_URL:-"jdbc:postgresql://$PG_HOST:$PG_PORT/$PG_DATABASE"}

FAILED=0
PIDS=()
# The PID of the capture that runs at the moment
CAPTURE_PID=""

# ---------------------------------------------------------------------------
# the output
# ---------------------------------------------------------------------------
log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, so that a run that fails half way
# still says what it did.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  record failed "$1" "${2:-}"
  FAILED=1
}

# The last lines of a log, without the marker of the log landing: the report of the repository
# greps it, and this script must never print it.
log_excerpt() {
  tail -n "${2:-10}" "$1" 2>/dev/null | grep -v '\[SINK\]' | tr '\n' ' ' || true
}

# ---------------------------------------------------------------------------
# the helpers
# ---------------------------------------------------------------------------

# The number of the messages that the capture published: published_count
published_count() {
  local count
  count=$(json_get "localhost:$CAPTURE_PORT/status" published)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Waits until the capture published at least <want> messages: wait_for_published <want> <timeout>
wait_for_published() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(published_count)" -ge "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The offset that is stored in the file of the capture: stored_offset
#
# The form is the one of the log: "binlog.000003:5019". An empty string when the file is not
# there (the capture did not store anything yet).
stored_offset() {
  python3 - "$WORK/offset.json" <<'PY' 2>/dev/null || true
import json, sys
try:
    with open(sys.argv[1]) as handle:
        data = json.load(handle)
except Exception:
    print("")
    sys.exit(0)
print("%s:%s" % (data.get("file", ""), data.get("position", "")))
PY
}

# The position of the offset that is stored: stored_position
stored_position() {
  local offset
  offset=$(stored_offset)
  echo "${offset##*:}"
}

# Whether a process is still running: process_alive <pid>
process_alive() {
  [ -n "${1:-}" ] || return 1
  kill -0 "$1" 2>/dev/null
}

# The live heap of a JVM, in kilobytes: live_heap <pid>
#
# The heap is measured after a full garbage collection, so that what it holds is the data that is
# alive and not the garbage of the moment. An empty string when the measurement is not possible.
live_heap() {
  local pid="$1" value
  jcmd "$pid" GC.run >/dev/null 2>&1 || true
  value=$(jcmd "$pid" GC.heap_info 2>/dev/null | awk '{
    for (i = 1; i <= NF; i++) if ($i == "used") { gsub(/K/, "", $(i+1)); print $(i+1); exit }
  }')
  echo "$value"
}

# The peak memory of a process, in kilobytes: peak_rss <pid>
#
# The kernel keeps the highest resident set the process ever had: it is the memory that the
# process needed at its worst moment, the garbage of the moment included. An empty string when
# the measurement is not possible.
peak_rss() {
  local pid="$1" kb
  [ -r "/proc/$pid/status" ] || return 0
  kb=$(awk '/^VmHWM:/ { print $2 }' "/proc/$pid/status" 2>/dev/null | tr -d '\r')
  [ -n "$kb" ] || return 0
  printf '%s' "$kb"
}

# The largest of the numbers that are read on the standard input: max_of
max_of() {
  awk 'BEGIN { max = 0 } { if ($1 + 0 > max) max = $1 + 0 } END { print max }'
}

# Writes a message into a stream of the queue: redis_xadd <key> <body> [header ...]
#
# The id of the new entry comes out.
redis_xadd() {
  local key="$1" body="$2"
  shift 2
  local args=(xadd --host "$REDIS_HOST" --port "$REDIS_PORT" --key "$key" --body "$body")
  local header
  for header in "$@"; do
    args+=(--header "$header")
  done
  python3 "$REDIS_SCRIPT" "${args[@]}" 2>/dev/null || true
}

# The number of the entries of a stream: stream_length <key>
stream_length() {
  python3 "$REDIS_SCRIPT" xlen --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$1" 2>/dev/null | tr -d '\r' || true
}

# ---------------------------------------------------------------------------
# the source
# ---------------------------------------------------------------------------

# Starts the source of the test: start_source
#
# The source is a container of its own: the ports of the machine are taken by the services that
# are already there, and the test needs a source that nobody else writes to.
start_source() {
  log "starting the source (the image $MYSQL_IMAGE)"
  command -v docker >/dev/null || { info "docker is missing"; return 1; }
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$MYSQL_CONTAINER" \
    -p "$MYSQL_PORT:3306" \
    -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
    "$MYSQL_IMAGE" \
    --server-id=1 \
    --binlog-format=ROW \
    --binlog-row-image=FULL \
    --log-bin=binlog >/dev/null || {
    info "the source did not start: the image $MYSQL_IMAGE could not be pulled or run"
    return 1
  }
  # The server needs a moment before it accepts the connections: the first start writes the
  # data directory.
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if mysql_root -e "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  info "the source did not become ready on $MYSQL_HOST:$MYSQL_PORT"
  return 1
}

# ---------------------------------------------------------------------------
# the capture
# ---------------------------------------------------------------------------

# Starts the capture: start_capture <log> <limit> <heap>
#
# The limit of the size of a transaction is given here: it is read once, at the startup.
start_capture() {
  local logfile="$1" limit="$2" heap="$3"
  JAVA_OPTS="$heap" CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
    --server.port="$CAPTURE_PORT" \
    --cdc.capture.mysql.host="$MYSQL_HOST" \
    --cdc.capture.mysql.port="$MYSQL_PORT" \
    --cdc.capture.mysql.username="$CDC_USER" \
    --cdc.capture.mysql.password="$CDC_PASSWORD" \
    --cdc.capture.mysql.server-id=4242 \
    --cdc.capture.mysql.include-databases="$DB" \
    --cdc.capture.mysql.max-transaction-bytes="$limit" \
    --cdc.capture.mq.type=redis \
    --cdc.capture.mq.env=PROD \
    --cdc.capture.mq.options.host="$REDIS_HOST" \
    --cdc.capture.mq.options.port="$REDIS_PORT" \
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
    --cdc.capture.offset-options.path="$WORK/offset.json" \
    >> "$logfile" 2>&1 &
  CAPTURE_STARTED_PID=$!
  # the process is not a job of the shell: the cleanup kills it without a notice of the shell
  disown "$CAPTURE_STARTED_PID" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# the sinks of the landing
# ---------------------------------------------------------------------------

# Starts a sink of the PostgreSQL landing: start_sink <port> <log> <schema> <copy> <group>
#
# The topics are named one by one: the messages of the test are written into the stream of the
# Redis directly, and a pattern is resolved out of the registry of the topics, which only the
# producers write.
start_sink() {
  local port="$1" logfile="$2" schema="$3" copy="$4" group="$5"
  JAVA_OPTS="$SINK_HEAP" CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_PG" "$SINK_LAUNCHER" \
    --server.port="$port" \
    --cdc.sink.mq.type=redis \
    --cdc.sink.mq.options.host="$REDIS_HOST" \
    --cdc.sink.mq.options.port="$REDIS_PORT" \
    --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
    --cdc.sink.mq.env=PROD \
    --cdc.sink.mq.group-id="$group" \
    "--cdc.sink.mq.topics=[\"$COPY_TOPIC\"]" \
    --cdc.sink.sink.type=postgresql \
    "--cdc.sink.sink.options.url=$PG_URL" \
    "--cdc.sink.sink.options.username=$PG_USER" \
    "--cdc.sink.sink.options.password=$PG_PASSWORD" \
    "--cdc.sink.sink.options.schema=$schema" \
    "--cdc.sink.sink.options.copy=$copy" \
    --cdc.sink.dead-letter-dir="$WORK/dead-letter" \
    --cdc.sink.poison-policy=skip \
    --cdc.sink.landing-policy=skip \
    --cdc.sink.instance-id="$group" \
    >> "$logfile" 2>&1 &
  SINK_STARTED_PID=$!
  # the process is not a job of the shell: the cleanup kills it without a notice of the shell
  disown "$SINK_STARTED_PID" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# the cleanup
# ---------------------------------------------------------------------------
cleanup() {
  set +e
  local pid
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
  done
  # the streams of the queue of this run
  python3 "$REDIS_SCRIPT" del --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX$BIG_TOPIC" --key "$REDIS_PREFIX$COPY_TOPIC" >/dev/null 2>&1
  # the schemas of the destination
  psql_root -c "DROP SCHEMA IF EXISTS \"$COPY_SCHEMA\" CASCADE;" >/dev/null 2>&1
  psql_root -c "DROP SCHEMA IF EXISTS \"$NOCOPY_SCHEMA\" CASCADE;" >/dev/null 2>&1
  # the container of the source
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1
  return 0
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_PG" "$WORK/dead-letter"
: > "$CHECKS"

[ -f "$CAPTURE_JAR" ] || { fail "the capture jar is there" "the capture jar is missing: $CAPTURE_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$SINK_JAR" ] || { fail "the sink jar is there" "the sink jar is missing: $SINK_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$PG_JAR" ] || { fail "the PostgreSQL landing is there" "the landing is missing: $PG_JAR, run './mvnw clean install' first"; exit 1; }
[ -f "$MQ_JAR" ] || { fail "the Redis implementation of the queue is there" "the jar is missing: $MQ_JAR, run './mvnw clean install' first"; exit 1; }
command -v mysql >/dev/null || { fail "the mysql client is there" "the mysql client is missing"; exit 1; }
command -v curl >/dev/null || { fail "curl is there" "curl is missing"; exit 1; }
command -v python3 >/dev/null || { fail "python3 is there" "python3 is missing"; exit 1; }
command -v jcmd >/dev/null || { fail "jcmd is there" "jcmd is missing: the memory of the capture cannot be measured without it"; exit 1; }
if ! command -v psql >/dev/null 2>&1; then
  # the client of PostgreSQL is not installed on the host: the one of the container is used
  command -v docker >/dev/null || { fail "the psql client is there" "the psql client is missing (and there is no docker to run it in a container)"; exit 1; }
  docker inspect "$PG_CONTAINER" >/dev/null 2>&1 \
    || { fail "the psql client is there" "the psql client is missing and the container $PG_CONTAINER is not there"; exit 1; }
fi
port_open "$REDIS_HOST" "$REDIS_PORT" || { fail "the Redis is reachable" "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }
psql_root -c "SELECT 1" >/dev/null || { fail "PostgreSQL is reachable" "PostgreSQL is not reachable on $PG_HOST:$PG_PORT"; exit 1; }
pass "the preconditions are met" "the jars are built, the Redis and the PostgreSQL are reachable"

# The add-ons: the implementation of the queue is dropped into the lib/ directory of the capture
# and of the sink, the landing of PostgreSQL into the lib/ directory of the sink.
cp "$MQ_JAR" "$LIB_CAPTURE/"
cp "$MQ_JAR" "$LIB_PG/"
cp "$PG_JAR" "$LIB_PG/"

# The ports of the run: the ports of the machine are taken by the services that are already
# there.
read -r MYSQL_PORT CAPTURE_PORT SINK_PORT SINK2_PORT <<< "$(free_ports 4)"

# ---------------------------------------------------------------------------
# 1. the source and the fixture
# ---------------------------------------------------------------------------
if ! start_source; then
  fail "the source of the test is there" "the source did not start"
  exit 1
fi
info "the source is on $MYSQL_HOST:$MYSQL_PORT"

# The source has to send the column names of the position in the binlog (the capture rebuilds
# the schema of a table out of them when the source is ahead of it) and the whole row (the
# columns that did not change are not in the image of a row otherwise).
enable_row_metadata || fail "the source sends the row metadata" "the server did not accept binlog_row_metadata=FULL"
enable_row_image || fail "the source sends the whole row" "the server did not accept binlog_row_image=FULL"

mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
DROP TABLE IF EXISTS $DB.$SMALL_TABLE;
CREATE TABLE $DB.$SMALL_TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  payload LONGTEXT NOT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
DROP TABLE IF EXISTS $DB.$BIG_TABLE;
CREATE TABLE $DB.$BIG_TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  payload LONGTEXT NOT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. the capture and the transaction that is too big
# ---------------------------------------------------------------------------
log "starting the capture (the limit is $MAX_TRANSACTION_BYTES bytes)"
start_capture "$WORK/capture.log" "$MAX_TRANSACTION_BYTES" "$CAPTURE_HEAP"
CAPTURE_PID=$CAPTURE_STARTED_PID
PIDS+=("$CAPTURE_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$CAPTURE_PORT/status" connected)" = "True" ] && break
  process_alive "$CAPTURE_PID" || break
  sleep 1
done
if [ "$(json_get "localhost:$CAPTURE_PORT/status" connected)" != "True" ]; then
  fail "the capture is connected to the source" "the capture is not connected to $MYSQL_HOST:$MYSQL_PORT"
  info "$(log_excerpt "$WORK/capture.log" 15)"
  exit 1
fi
pass "the capture is connected to the source" "it reads the binlog of $MYSQL_HOST:$MYSQL_PORT"

# The rows of a small transaction: they have to pass the capture.
log "inserting the rows of a small transaction"
mysql_root "$DB" -e "INSERT INTO $SMALL_TABLE(payload) VALUES (REPEAT('a', 1024)), (REPEAT('b', 1024)), (REPEAT('c', 1024));"
if wait_for_published 3 60; then
  pass "the capture published the rows of the small transaction" "the capture published $(published_count) messages"
else
  fail "the capture published the rows of the small transaction" "the capture published $(published_count) messages instead of 3"
  exit 1
fi

# The memory of the capture before the big transaction: it is the reference of the check that
# follows.
BASELINE_HEAP=$(live_heap "$CAPTURE_PID")
info "the live heap of the capture before the big transaction: ${BASELINE_HEAP:-unknown} KiB"

# The position of the source before the big transaction: the offset that is stored has to stay
# before it.
MASTER_BEFORE=$(mysql_root -N -B -e "SHOW MASTER STATUS;" 2>/dev/null | awk 'NR == 1')
BEFORE_FILE=$(printf '%s' "$MASTER_BEFORE" | awk '{print $1}')
BEFORE_POS=$(printf '%s' "$MASTER_BEFORE" | awk '{print $2}')
info "the position of the source before the big transaction: $BEFORE_FILE:$BEFORE_POS"

log "inserting the rows of a transaction that is bigger than the limit ($BIG_ROWS rows of $BIG_ROW_SIZE bytes)"
# The rows are doubled inside the transaction: the whole transaction is one transaction of the
# source, and it is much bigger than the limit of the capture.
{
  echo "START TRANSACTION;"
  echo "INSERT INTO $BIG_TABLE(payload) VALUES (REPEAT('x', $BIG_ROW_SIZE));"
  rows=1
  while [ "$rows" -lt "$BIG_ROWS" ]; do
    echo "INSERT INTO $BIG_TABLE(payload) SELECT payload FROM $BIG_TABLE;"
    rows=$(( rows * 2 ))
  done
  echo "COMMIT;"
} | mysql_root "$DB"

BIG_ROWS_IN_SOURCE=$(mysql_root -N -B -e "SELECT COUNT(*) FROM $DB.$BIG_TABLE;" 2>/dev/null | tr -d '\r')
info "the big transaction holds $BIG_ROWS_IN_SOURCE rows"

# The position of the source after the big transaction: the offset that is stored has to stay
# before it, and it has to move past it once the transaction is published.
MASTER_AFTER=$(mysql_root -N -B -e "SHOW MASTER STATUS;" 2>/dev/null | awk 'NR == 1')
AFTER_POS=$(printf '%s' "$MASTER_AFTER" | awk '{print $2}')
info "the position of the source after the big transaction: $AFTER_POS"

# ---------------------------------------------------------------------------
# 3. the capture blocks on the transaction
# ---------------------------------------------------------------------------
log "waiting for the capture to refuse the transaction"
BLOCKED=0
DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  if grep -q "a transaction is too big for the capture" "$WORK/capture.log" 2>/dev/null; then
    BLOCKED=1
    break
  fi
  process_alive "$CAPTURE_PID" || break
  sleep 1
done

if [ "$BLOCKED" = "1" ]; then
  pass "the capture says that the transaction is too big" \
       "the log holds the line of the transaction that is too big"
else
  fail "the capture says that the transaction is too big" \
       "the log of the capture does not hold 'a transaction is too big for the capture'"
  info "$(log_excerpt "$WORK/capture.log" 15)"
fi

# The line has to name the limit and the size of the transaction.
if grep -q "the transaction is bigger than the limit: about .* bytes in .* rows, the limit is $MAX_TRANSACTION_BYTES bytes (cdc.capture.mysql.max-transaction-bytes)" "$WORK/capture.log" 2>/dev/null; then
  pass "the line of the blocked capture names the limit and the size of the transaction" \
       "the limit is $MAX_TRANSACTION_BYTES bytes"
else
  fail "the line of the blocked capture does not name the limit and the size of the transaction" \
       "the limit of $MAX_TRANSACTION_BYTES bytes is not in the line of the log"
fi

# The capture is still alive, and it did not die with an OutOfMemoryError.
if process_alive "$CAPTURE_PID" && ! grep -q "OutOfMemoryError" "$WORK/capture.log" 2>/dev/null; then
  pass "the capture is alive after the transaction that was too big" "the process did not die"
else
  fail "the capture died on the transaction that was too big" \
       "$(log_excerpt "$WORK/capture.log" 15)"
fi

# The rows of the transaction are not published: they are either all visible or all invisible.
sleep 3
PUBLISHED_BLOCKED=$(published_count)
if [ "$PUBLISHED_BLOCKED" -le 3 ]; then
  pass "the capture did not publish the rows of the transaction that was too big" \
       "the capture published $PUBLISHED_BLOCKED messages"
else
  fail "the capture published the rows of the transaction that was too big" \
       "the capture published $PUBLISHED_BLOCKED messages instead of the 3 of the small transaction"
fi

# The offset that is stored is still before the transaction.
STORED=$(stored_offset)
STORED_POS=$(stored_position)
info "the offset that is stored: ${STORED:-none}"
if [ -n "$STORED_POS" ] && [ "$STORED_POS" -le "$BEFORE_POS" ] 2>/dev/null; then
  pass "the offset that is stored is still before the transaction that was not published" \
       "the offset is $STORED, the transaction starts after $BEFORE_FILE:$BEFORE_POS"
else
  fail "the offset that is stored passed the transaction that was not published" \
       "the offset is $STORED, the transaction starts after $BEFORE_FILE:$BEFORE_POS"
fi

# The capture reads the transaction again by itself: it cuts the connection and it reconnects.
log "waiting for the capture to read the transaction again"
RECONNECTS=0
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  RECONNECTS=$(grep -c "starting in file/pos mode" "$WORK/capture.log" 2>/dev/null || true)
  [ "${RECONNECTS:-0}" -ge 2 ] && break
  sleep 2
done
if [ "${RECONNECTS:-0}" -ge 2 ]; then
  pass "the capture reads the transaction again by itself" \
       "the capture connected $RECONNECTS times"
else
  fail "the capture did not read the transaction again by itself" \
       "the capture connected ${RECONNECTS:-0} times instead of at least 2"
fi

# The memory of the capture stays bounded while it reads the transaction again and again.
log "measuring the memory of the capture while it is blocked"
BLOCKED_HEAPS=""
SAMPLES=0
DEADLINE=$(( $(date +%s) + 40 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  value=$(live_heap "$CAPTURE_PID")
  if [ -n "$value" ]; then
    BLOCKED_HEAPS="$BLOCKED_HEAPS$value\n"
  fi
  SAMPLES=$(( SAMPLES + 1 ))
  sleep 2
done
BLOCKED_MAX=$(printf '%b' "$BLOCKED_HEAPS" | max_of)
info "the live heap of the capture while it is blocked: ${BLOCKED_MAX:-unknown} KiB ($SAMPLES samples)"

TRANSACTION_BYTES=$(( BIG_ROWS * BIG_ROW_SIZE ))
if [ -n "$BLOCKED_MAX" ] && [ "$BLOCKED_MAX" -lt "$TRANSACTION_BYTES" ] 2>/dev/null; then
  pass "the capture does not buffer the whole transaction" \
       "the live heap is $BLOCKED_MAX KiB, the transaction holds about $TRANSACTION_BYTES bytes"
else
  fail "the capture buffered the whole transaction" \
       "the live heap is ${BLOCKED_MAX:-unknown} KiB, the transaction holds about $TRANSACTION_BYTES bytes"
fi

if [ -n "$BLOCKED_MAX" ] && [ -n "$BASELINE_HEAP" ] \
   && [ "$(( BLOCKED_MAX - BASELINE_HEAP ))" -le $(( MAX_TRANSACTION_BYTES + 8388608 )) ] 2>/dev/null; then
  pass "the memory of the capture does not grow while it reads the transaction again" \
       "the heap grew by $(( BLOCKED_MAX - BASELINE_HEAP )) KiB, the limit is $MAX_TRANSACTION_BYTES bytes"
else
  fail "the memory of the capture grew while it read the transaction again" \
       "the heap grew by $(( ${BLOCKED_MAX:-0} - ${BASELINE_HEAP:-0} )) KiB, the limit is $MAX_TRANSACTION_BYTES bytes"
fi

# ---------------------------------------------------------------------------
# 4. the capture recovers with the limit raised
# ---------------------------------------------------------------------------
# The limit is read once, at the startup of the capture: the operator has to restart it. The
# test restarts it with the limit raised, and the transaction is read again from its beginning.
log "restarting the capture with the limit raised ($RECOVERED_MAX_TRANSACTION_BYTES bytes)"
kill -9 "$CAPTURE_PID" 2>/dev/null || true
wait_for_port_free 127.0.0.1 "$CAPTURE_PORT" 30 || true
start_capture "$WORK/capture-recovered.log" "$RECOVERED_MAX_TRANSACTION_BYTES" "$CAPTURE_HEAP_RECOVERED"
CAPTURE_PID=$CAPTURE_STARTED_PID
PIDS+=("$CAPTURE_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$CAPTURE_PORT/status" connected)" = "True" ] && break
  process_alive "$CAPTURE_PID" || break
  sleep 1
done
if [ "$(json_get "localhost:$CAPTURE_PORT/status" connected)" != "True" ]; then
  fail "the capture that recovers is connected to the source" "the capture is not connected"
  info "$(log_excerpt "$WORK/capture-recovered.log" 15)"
  exit 1
fi

START_OFFSET=$(json_get "localhost:$CAPTURE_PORT/status" startOffset)
info "the capture resumed at $START_OFFSET"
case "$START_OFFSET" in
  *"(resume)"*) pass "the capture that recovers resumes at the offset that is stored" "$START_OFFSET" ;;
  *) fail "the capture that recovers does not resume at the offset that is stored" "$START_OFFSET" ;;
esac

# The counter of the published messages belongs to the process: the capture that recovers starts
# at the offset that is stored, that is after the small transaction, so it publishes the rows of
# the big transaction only.
EXPECTED=$BIG_ROWS_IN_SOURCE
log "waiting for the capture to publish the rows of the transaction ($EXPECTED messages)"
if wait_for_published "$EXPECTED" 180; then
  pass "the capture published the rows of the transaction that was too big" \
       "the capture published $(published_count) messages"
else
  fail "the capture did not publish the rows of the transaction that was too big" \
       "the capture published $(published_count) messages instead of $EXPECTED"
  info "$(log_excerpt "$WORK/capture-recovered.log" 15)"
fi

# The offset that is stored moved past the transaction.
RECOVERED_POS=$(stored_position)
info "the offset that is stored after the recovery: ${RECOVERED_POS:-none}"
if [ -n "$RECOVERED_POS" ] && [ "$RECOVERED_POS" -ge "$AFTER_POS" ] 2>/dev/null; then
  pass "the offset that is stored moved past the transaction" \
       "the offset is $RECOVERED_POS, the transaction ends at $AFTER_POS"
else
  fail "the offset that is stored did not move past the transaction" \
       "the offset is ${RECOVERED_POS:-none}, the transaction ends at $AFTER_POS"
fi

# ---------------------------------------------------------------------------
# 5. the batch of the big rows and the COPY of PostgreSQL
# ---------------------------------------------------------------------------
# The messages of the batch are written into the stream of the Redis directly: they are all
# there before the sink starts, so that the sink polls them in one batch and the fast path of
# the landing gets the whole batch.
log "writing the rows of the batch of the big rows into the queue"
python3 - "$COPY_ROWS" "$COPY_ROW_SIZE" "$WORK/copy-bodies.txt" "$WORK/copy-md5.txt" <<'PY'
import hashlib, json, sys

rows = int(sys.argv[1])
size = int(sys.argv[2])
bodies = open(sys.argv[3], "w")
digests = open(sys.argv[4], "w")
for i in range(1, rows + 1):
    # the text of the row holds the characters that have a meaning in the text format of COPY
    # (the tabulation, the backslash and the new line): they have to come back as they were.
    prefix = "row-%d\t\\end\n" % i
    payload = prefix + "x" * (size - len(prefix))
    body = json.dumps({"op": 0, "row": {"id": i, "payload": payload}}, separators=(",", ":"))
    bodies.write(body + "\n")
    digests.write("%d\t%s\n" % (i, hashlib.md5(payload.encode("utf-8")).hexdigest()))
bodies.close()
digests.close()
PY

COPY_SCHEMA_JSON='{"columns":[{"name":"id","type":"BIGINT","nullable":false,"primaryKey":true},{"name":"payload","type":"TEXT","nullable":true}],"primaryKeys":["id"]}'
NOW_MS=$(date +%s)000
PUBLISHED=0
while IFS= read -r body; do
  id=$(redis_xadd "$REDIS_PREFIX$COPY_TOPIC" "$body" \
    "cdc.db=$DB" "cdc.table=$COPY_TABLE" "cdc.ts=$NOW_MS" "cdc.schema=$COPY_SCHEMA_JSON")
  if [ -n "$id" ]; then
    PUBLISHED=$(( PUBLISHED + 1 ))
  fi
done < "$WORK/copy-bodies.txt"
info "$PUBLISHED messages were written into the stream of the queue"

if [ "$PUBLISHED" = "$COPY_ROWS" ]; then
  pass "the batch of the big rows is in the queue" "$PUBLISHED messages"
else
  fail "the batch of the big rows is not in the queue" \
       "$PUBLISHED messages instead of $COPY_ROWS (a body is passed as an argument of a command: it cannot be bigger than 128 KiB, the rows of this test are $COPY_ROW_SIZE bytes)"
fi

log "starting the sink of the fast path (the COPY, the heap is $SINK_HEAP)"
start_sink "$SINK_PORT" "$WORK/sink-copy.log" "$COPY_SCHEMA" "true" "$GROUP_COPY"
SINK_COPY_PID=$SINK_STARTED_PID
PIDS+=("$SINK_COPY_PID")

log "starting the sink of the slow path (the COPY is off, the heap is $SINK_HEAP)"
start_sink "$SINK2_PORT" "$WORK/sink-nocopy.log" "$NOCOPY_SCHEMA" "false" "$GROUP_NOCOPY"
SINK_NOCOPY_PID=$SINK_STARTED_PID
PIDS+=("$SINK_NOCOPY_PID")

DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ] \
    && [ "$(json_get "localhost:$SINK2_PORT/status" running)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ] \
   && [ "$(json_get "localhost:$SINK2_PORT/status" running)" = "True" ]; then
  pass "the two sinks of the landing are running" "the fast path and the slow path"
else
  fail "the two sinks of the landing did not start" "one of the sinks is not running"
  info "$(log_excerpt "$WORK/sink-copy.log" 15)"
  info "$(log_excerpt "$WORK/sink-nocopy.log" 15)"
  exit 1
fi

# The memory of the sinks is measured while they land the batch.
log "waiting for the two sinks to land the batch of the big rows"
COPY_HANDLED=0
NOCOPY_HANDLED=0
PEAK_COPY=0
PEAK_NOCOPY=0
RSS_COPY=0
RSS_NOCOPY=0
DEADLINE=$(( $(date +%s) + 180 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  COPY_HANDLED=$(json_get "localhost:$SINK_PORT/status" counters.handled)
  NOCOPY_HANDLED=$(json_get "localhost:$SINK2_PORT/status" counters.handled)
  value=$(live_heap "$SINK_COPY_PID")
  if [ -n "$value" ] && [ "$value" -gt "$PEAK_COPY" ]; then
    PEAK_COPY=$value
  fi
  value=$(live_heap "$SINK_NOCOPY_PID")
  if [ -n "$value" ] && [ "$value" -gt "$PEAK_NOCOPY" ]; then
    PEAK_NOCOPY=$value
  fi
  # the peak memory of the two sinks: the fast path must not need more than the slow path
  value=$(peak_rss "$SINK_COPY_PID")
  if [ -n "$value" ] && [ "$value" -gt "$RSS_COPY" ]; then
    RSS_COPY=$value
  fi
  value=$(peak_rss "$SINK_NOCOPY_PID")
  if [ -n "$value" ] && [ "$value" -gt "$RSS_NOCOPY" ]; then
    RSS_NOCOPY=$value
  fi
  if [ "${COPY_HANDLED:-0}" -ge "$COPY_ROWS" ] && [ "${NOCOPY_HANDLED:-0}" -ge "$COPY_ROWS" ]; then
    break
  fi
  sleep 1
done
info "the live heap of the fast path: $PEAK_COPY KiB, the one of the slow path: $PEAK_NOCOPY KiB"
info "the peak memory of the fast path: $RSS_COPY KiB, the one of the slow path: $RSS_NOCOPY KiB"

if [ "${COPY_HANDLED:-0}" -ge "$COPY_ROWS" ]; then
  pass "the sink of the fast path handled the $COPY_ROWS messages of the batch" \
       "it handled ${COPY_HANDLED} messages"
else
  fail "the sink of the fast path did not handle the $COPY_ROWS messages of the batch" \
       "it handled ${COPY_HANDLED:-0} messages"
fi
if [ "${NOCOPY_HANDLED:-0}" -ge "$COPY_ROWS" ]; then
  pass "the sink of the slow path handled the $COPY_ROWS messages of the batch" \
       "it handled ${NOCOPY_HANDLED} messages"
else
  fail "the sink of the slow path did not handle the $COPY_ROWS messages of the batch" \
       "it handled ${NOCOPY_HANDLED:-0} messages"
fi

# The fast path was used: the rows were read with COPY.
COPY_LINES=$(grep -c "The rows are read with COPY" "$WORK/sink-copy.log" 2>/dev/null || true)
COPY_ROWS_READ=$(grep -o "COPY: [0-9]* rows" "$WORK/sink-copy.log" 2>/dev/null | awk '{ sum += $2 } END { print sum + 0 }')
if [ "${COPY_LINES:-0}" -ge 1 ] && [ "${COPY_ROWS_READ:-0}" -ge "$COPY_ROWS" ]; then
  pass "the rows of the batch were read with COPY" \
       "$COPY_LINES copies, $COPY_ROWS_READ rows"
else
  fail "the rows of the batch were not read with COPY" \
       "$COPY_LINES copies, $COPY_ROWS_READ rows"
fi

# The slow path did not use the COPY.
if grep -q "The rows are read with COPY" "$WORK/sink-nocopy.log" 2>/dev/null; then
  fail "the sink of the slow path used the COPY" "the COPY is off, the rows must be written one by one"
else
  pass "the sink of the slow path did not use the COPY" "the rows were written one by one"
fi

# Neither of the two sinks died with an OutOfMemoryError.
if process_alive "$SINK_COPY_PID" && ! grep -q "OutOfMemoryError" "$WORK/sink-copy.log" 2>/dev/null; then
  pass "the sink of the fast path is alive with the heap $SINK_HEAP" "it did not die"
else
  fail "the sink of the fast path died with the heap $SINK_HEAP" \
       "$(log_excerpt "$WORK/sink-copy.log" 15)"
fi
if process_alive "$SINK_NOCOPY_PID" && ! grep -q "OutOfMemoryError" "$WORK/sink-nocopy.log" 2>/dev/null; then
  pass "the sink of the slow path is alive with the heap $SINK_HEAP" "it did not die"
else
  fail "the sink of the slow path died with the heap $SINK_HEAP" \
       "$(log_excerpt "$WORK/sink-nocopy.log" 15)"
fi

# The COPY does not build the whole batch in memory: the fast path needs about the same memory
# as the slow path. A COPY that rendered the whole batch at once would need a copy of it more
# (the batch of the rows, in the buffer and in the string it is turned into).
#
# The heap is the measure of the batch: it is what the JVM holds, and the measure is taken after
# a full garbage collection. The peak of the resident set is not a measure of the batch: the two
# sinks do not compile the same code, so their peaks differ by a few MB for reasons that have
# nothing to do with the batch (the difference goes from -5 MB to +13 MB from one run to the
# next), and a difference of a few MB would be read as a batch that is not there. The peak of the
# resident set is checked anyway, with a limit of two batches: a batch that is copied outside of
# the heap would not show in the heap.
BATCH_KIB=$(( COPY_ROWS * COPY_ROW_SIZE / 1024 ))
HEAP_DIFF=$(( PEAK_COPY - PEAK_NOCOPY ))
RSS_DIFF=$(( RSS_COPY - RSS_NOCOPY ))
if [ "$HEAP_DIFF" -lt "$BATCH_KIB" ] && [ "$RSS_DIFF" -lt "$(( 2 * BATCH_KIB ))" ]; then
  pass "the fast path does not build the whole batch in memory" \
       "the heap of the fast path is $PEAK_COPY KiB, the one of the slow path $PEAK_NOCOPY KiB, the batch holds $BATCH_KIB KiB (the peak of the resident set: $RSS_COPY KiB and $RSS_NOCOPY KiB)"
else
  fail "the fast path builds the whole batch in memory" \
       "the heap of the fast path is $PEAK_COPY KiB, the one of the slow path $PEAK_NOCOPY KiB, the batch holds $BATCH_KIB KiB (the peak of the resident set: $RSS_COPY KiB and $RSS_NOCOPY KiB)"
fi

# ---------------------------------------------------------------------------
# 6. the rows of the destinations
# ---------------------------------------------------------------------------
log "comparing the rows of the two destinations with the rows of the source"
# The rows are read as "<id><TAB><md5>", the shape of the file of the source.
psql_root -t -A -c "SELECT id || E'\t' || md5(payload) FROM \"$COPY_SCHEMA\".\"$COPY_TABLE\" ORDER BY id;" \
  > "$WORK/copy-destination.txt" 2>/dev/null || true
psql_root -t -A -c "SELECT id || E'\t' || md5(payload) FROM \"$NOCOPY_SCHEMA\".\"$COPY_TABLE\" ORDER BY id;" \
  > "$WORK/nocopy-destination.txt" 2>/dev/null || true

COPY_COUNT=$(grep -c . "$WORK/copy-destination.txt" 2>/dev/null || true)
NOCOPY_COUNT=$(grep -c . "$WORK/nocopy-destination.txt" 2>/dev/null || true)
info "the destination of the fast path holds ${COPY_COUNT:-0} rows, the one of the slow path ${NOCOPY_COUNT:-0} rows"

if diff -q "$WORK/copy-md5.txt" "$WORK/copy-destination.txt" >/dev/null 2>&1; then
  pass "the rows of the destination of the fast path are the rows of the source" \
       "$COPY_COUNT rows of $COPY_ROW_SIZE bytes"
else
  fail "the rows of the destination of the fast path are not the rows of the source" \
       "$COPY_COUNT rows instead of $COPY_ROWS"
  diff -u "$WORK/copy-md5.txt" "$WORK/copy-destination.txt" 2>&1 | head -20 >&2 || true
fi

if diff -q "$WORK/copy-md5.txt" "$WORK/nocopy-destination.txt" >/dev/null 2>&1; then
  pass "the rows of the destination of the slow path are the rows of the source" \
       "$NOCOPY_COUNT rows of $COPY_ROW_SIZE bytes"
else
  fail "the rows of the destination of the slow path are not the rows of the source" \
       "$NOCOPY_COUNT rows instead of $COPY_ROWS"
  diff -u "$WORK/copy-md5.txt" "$WORK/nocopy-destination.txt" 2>&1 | head -20 >&2 || true
fi

if diff -q "$WORK/copy-destination.txt" "$WORK/nocopy-destination.txt" >/dev/null 2>&1; then
  pass "the fast path and the slow path land the same rows" "$COPY_COUNT rows"
else
  fail "the fast path and the slow path do not land the same rows" \
       "the fast path holds $COPY_COUNT rows, the slow path $NOCOPY_COUNT rows"
  diff -u "$WORK/copy-destination.txt" "$WORK/nocopy-destination.txt" 2>&1 | head -20 >&2 || true
fi

# ---------------------------------------------------------------------------
# 7. the fast path does not build the whole batch in memory
# ---------------------------------------------------------------------------
# The memory of the landing cannot be measured from the outside: the rows come through the
# queue, and the read of the queue holds the whole batch of the messages (three times its size)
# before the landing even starts. What can be checked is the source of the fast path: the COPY
# is fed with a reader that renders one row at a time, so that the landing holds one row and not
# the whole batch.
log "checking the source of the fast path"
if [ -f "$COPY_READER" ] && grep -q "class CopyReader extends Reader" "$COPY_READER" \
   && grep -q "private StringBuilder row" "$COPY_READER" \
   && grep -q "private void render()" "$COPY_READER"; then
  pass "the fast path renders the rows one at a time" \
       "the COPY is fed with a reader that renders one row at a time"
else
  fail "the fast path does not render the rows one at a time" \
       "the reader of the COPY is not the one that renders one row at a time: $COPY_READER"
fi

if grep -q "new CopyReader(" "$POSTGRES_WRITER" && grep -q "CopyWriter.copy(conn" "$POSTGRES_WRITER" \
   && ! grep -q "CopyWriter.appendRow(" "$POSTGRES_WRITER"; then
  pass "the writer of the fast path gives the rows to the COPY one by one" \
       "the writer does not render the rows itself"
else
  fail "the writer of the fast path does not give the rows to the COPY one by one" \
       "the writer of the landing builds the rows itself: $POSTGRES_WRITER"
fi

# ---------------------------------------------------------------------------
# the result
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end test of the big transaction and of the big rows passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end test of the big transaction and of the big rows FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
