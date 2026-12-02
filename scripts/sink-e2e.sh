#!/usr/bin/env bash
#
# The end-to-end verification of the landings of the sink.
#
#   ./scripts/sink-e2e.sh
#
# What it verifies:
#   1. a landing is an add-on: its jar is dropped into the lib/ directory of the sink, which
#      discovers it with the Java SPI (the sink itself is not rebuilt);
#   2. the rows of the source land in a MySQL (the generic JDBC landing);
#   3. the rows of the source land in a PostgreSQL (the specialized landing: the types of
#      PostgreSQL and the DDL of MySQL translated);
#   4. the table of the destination is built out of the schema of the source (the cdc.schema
#      header), so the types are the ones of the destination and not the ones of the source;
#   5. an update lands as an upsert: the row is overwritten, it is not duplicated;
#   6. a delete removes the row;
#   7. a table of the source without a primary key lands in the technical key column
#      (__cdc_key);
#   8. a column that is added in the source is added in the destinations;
#   9. the sink commits its offsets;
#  10. a message that cannot be decoded (a poison message) does not block the partition: it is
#      skipped, counted, written to the dead letter, and the messages behind it land all the same.
#
# A markdown summary of the run is rendered at the end: the checks, the state of the three
# processes and the rows of the source and of the two destinations. It is written into
# $WORK/report.md, and it is appended to the summary of the job when the CI runs it (the variable
# GITHUB_STEP_SUMMARY).
#
# The landings are add-ons: the jars (cdc-sink-jdbc, cdc-sink-postgresql) are dropped into the
# lib/ directory of the sink, the same way the backends of the HA mode are. The implementation of
# the message queue is an add-on too (cdc-mq-redis): no implementation of the queue is built in.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running PostgreSQL on
# 127.0.0.1:5432 (postgres/postgres), a running Redis on 127.0.0.1:6379, the built capture and
# sink jars, the built cdc-sink-jdbc, cdc-sink-postgresql and cdc-mq-redis jars, the mysql and the
# psql clients, curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   PG_HOST, PG_PORT               the destination PostgreSQL (default 127.0.0.1:5432)
#   PG_USER, PG_PASSWORD, PG_DATABASE      the account of the destination
#   PG_CONTAINER                   the container of the PostgreSQL, used when the psql client is
#                                  not installed on the host
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-sink-e2e)
#   DB                             the database of the source (default demo)
#   TABLE                          the table of the source (default t_sink_<stamp>)
#   NOPK_TABLE                     the table of the source without a primary key
#   DEST                           the database (MySQL) and the schema (PostgreSQL) of the
#                                  destination (default cdc_sink_dest)
#   ROWS                           the rows of the test (default 10)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
PG_JAR="$ROOT/cdc-sink-postgresql/target/cdc-sink-postgresql.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the
# lib/ directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REPORT="$ROOT/scripts/sink-e2e-report.py"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-sink-e2e}
# The add-on jars: one directory per landing, so that the classpath of a sink holds one landing
# only (the jar of the PostgreSQL landing carries the generic one with it).
LIB_JDBC="$WORK/lib-jdbc"
LIB_PG="$WORK/lib-pg"
LIB_CAPTURE="$WORK/lib-capture"
# The file of the checks (the report is rendered out of it) and the file of the workload
CHECKS="$WORK/checks.tsv"
WORKLOAD="$WORK/workload.env"
# The dead letter of the sinks: the messages that cannot be decoded are written there
DEAD_LETTER="$WORK/dead-letter"
# What the sinks do with a message that cannot be decoded: skip (the default) or block. The test
# expects the default: with 'block' the partition waits for an operator, the messages behind the
# poison message do not land and the test fails (that is what it is there for).
POISON_POLICY=${POISON_POLICY:-skip}

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

PG_HOST=${PG_HOST:-127.0.0.1}
PG_PORT=${PG_PORT:-5432}
PG_USER=${PG_USER:-postgres}
PG_PASSWORD=${PG_PASSWORD:-postgres}
PG_DATABASE=${PG_DATABASE:-postgres}
# The container of the PostgreSQL: it is used when the psql client is not installed on the host
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-sink-e2e}

PORT=${PORT:-8090}
SINK_PORT=${SINK_PORT:-8095}
PG_SINK_PORT=${PG_SINK_PORT:-8096}

# The database of the source
DB=${DB:-demo}
# The tables carry a stamp, so that every run has topics of its own: the messages of a previous
# run are still in the streams of the Redis.
STAMP=$(date +%s)
OWN_TABLE=0
if [ -z "${TABLE:-}" ]; then
  TABLE="t_sink_$STAMP"
  OWN_TABLE=1
fi
# The table without a primary key: it lands in the technical key column
NOPK_TABLE=${NOPK_TABLE:-"t_nopk_$STAMP"}
# The database (MySQL) and the schema (PostgreSQL) of the destination
DEST=${DEST:-cdc_sink_dest}
# Whether the destination is created by the test: it is dropped at the end when it is
OWN_DEST=0
# The rows of the test
ROWS=${ROWS:-10}
# The rows of the table without a primary key
NOPK_ROWS=${NOPK_ROWS:-3}

# The JDBC URLs of the destinations
MYSQL_URL=${MYSQL_URL:-"jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DB?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"}
PG_URL=${PG_URL:-"jdbc:postgresql://$PG_HOST:$PG_PORT/$PG_DATABASE"}

# The consumer groups: the two sinks read the same stream, but each of them has its own group,
# so both of them see every message.
GROUP_MYSQL=${GROUP_MYSQL:-cdc-sink-e2e-mysql}
GROUP_PG=${GROUP_PG:-cdc-sink-e2e-pg}
# The topics of this run only: the sinks of a previous run may have left messages that were not
# acknowledged (a run that was killed in the middle), and they would be delivered again and
# counted, so that the counters of the run would not be the counters of the run.
TOPIC_PATTERN="^flink\\.$DB\\.($TABLE|$NOPK_TABLE)$"

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, the report is rendered out of it.
# The detail is optional.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; record failed "$1" "${2:-}"; FAILED=1; }

# The state of the three processes, before they are stopped: it goes into the report.
save_status() {
  { curl -s --max-time 3 "localhost:$PORT/status" 2>/dev/null || true; } > "$WORK/capture-status.json"
  { curl -s --max-time 3 "localhost:$SINK_PORT/status" 2>/dev/null || true; } > "$WORK/sink-status.json"
  { curl -s --max-time 3 "localhost:$PG_SINK_PORT/status" 2>/dev/null || true; } > "$WORK/pg-status.json"
}

# The summary of the run: it is rendered even when the test fails, and it is appended to the
# summary of the job of the CI when it runs there.
render_report() {
  [ -f "$REPORT" ] || return 0
  local args=(
    --checks "$CHECKS"
    --source "$WORK/source.txt"
    --mysql "$WORK/mysql.txt"
    --postgresql "$WORK/postgresql.txt"
    --workload "$WORKLOAD"
    --capture-status "$WORK/capture-status.json"
    --sink-status "$WORK/sink-status.json"
    --pg-status "$WORK/pg-status.json"
    --capture-log "$WORK/capture.log"
    --sink-log "$WORK/sink-mysql.log"
    --pg-log "$WORK/sink-postgresql.log"
    --out "$WORK/report.md"
  )
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    args+=(--summary "$GITHUB_STEP_SUMMARY")
  fi
  python3 "$REPORT" "${args[@]}" >/dev/null 2>&1 || true
}

# The workload of the test: it goes into the report. It is written again when the state of the
# test changes, so that a run that fails half way still describes what it did.
write_workload() {
  local published source_rows
  published=$(json_get "localhost:$PORT/status" published)
  source_rows=0
  if [ -f "$WORK/source.txt" ]; then
    source_rows=$(grep -c . "$WORK/source.txt" || true)
  fi
  {
    echo "db=$DB"
    echo "table=$TABLE"
    echo "nopk_table=$NOPK_TABLE"
    echo "dest=$DEST"
    echo "rows=$ROWS"
    echo "nopk_rows=$NOPK_ROWS"
    echo "expected=${EXPECTED:-0}"
    echo "handled=$(handled_count "$SINK_PORT")"
    echo "poisoned=$(poisoned_count "$SINK_PORT")"
    echo "published=${published:-0}"
    echo "source_rows=$source_rows"
  } > "$WORKLOAD"
}

cleanup() {
  set +e
  save_status
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  if [ "$OWN_TABLE" = "1" ]; then
    mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE; DROP TABLE IF EXISTS $NOPK_TABLE;" >/dev/null 2>&1 || true
  fi
  if [ "$OWN_DEST" = "1" ]; then
    mysql_root -e "DROP DATABASE IF EXISTS $DEST;" >/dev/null 2>&1 || true
    psql_root -c "DROP SCHEMA IF EXISTS \"$DEST\" CASCADE;" >/dev/null 2>&1 || true
  fi
  render_report
}
trap cleanup EXIT

# The working directory: it holds the logs, the snapshots of the rows, the file of the checks and
# the report. It is created before the preconditions, so that a run that fails right away still
# leaves a report behind.
rm -rf "$WORK"
mkdir -p "$LIB_JDBC" "$LIB_PG" "$LIB_CAPTURE"
: > "$CHECKS"

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The client of PostgreSQL: the binary of the host when it is installed, the one of the
# container otherwise (the image of PostgreSQL always carries it).
psql_root() {
  if command -v psql >/dev/null 2>&1; then
    PGPASSWORD="$PG_PASSWORD" psql -v ON_ERROR_STOP=1 -h "$PG_HOST" -p "$PG_PORT" \
      -U "$PG_USER" -d "$PG_DATABASE" "$@"
  else
    docker exec -i -e PGPASSWORD="$PG_PASSWORD" "$PG_CONTAINER" psql -v ON_ERROR_STOP=1 \
      -h 127.0.0.1 -p "$PG_PORT" -U "$PG_USER" -d "$PG_DATABASE" "$@"
  fi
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

# The number of the messages that a sink handled: handled_count <port>
handled_count() {
  local count
  count=$(json_get "localhost:$1/status" counters.handled)
  [ -n "$count" ] || count=0
  echo "$count"
}

# The number of the messages that a sink could not decode: poisoned_count <port>
poisoned_count() {
  local count
  count=$(json_get "localhost:$1/status" counters.poisoned)
  [ -n "$count" ] || count=0
  echo "$count"
}

# The number of the messages that the capture wrote into the queue: published_count
published_count() {
  local count
  count=$(json_get "localhost:$PORT/status" published)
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

# The offset that a sink committed for a topic: committed_offset <port> <topic>
# (the offset of the Redis Streams is the time of the last entry that was acknowledged)
committed_offset() {
  json_get "localhost:$1/offsets" committed | python3 -c '
import json, sys
topic = sys.argv[1]
try:
    data = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
values = data.get(topic) if isinstance(data, dict) else None
if isinstance(values, dict):
    numbers = [v for v in values.values() if isinstance(v, (int, float))]
    print(int(max(numbers)) if numbers else "")
elif isinstance(values, (int, float)):
    print(int(values))
else:
    print("")
' "$2" 2>/dev/null || true
}

# Writes a message into a stream of the queue: redis_xadd <key> <body> [name=value ...]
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

# The topics that a sink committed the offsets of: the JSON of the offsets goes in, the names of
# the topics come out.
offset_topics() {
  python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
if isinstance(data, dict):
    print(", ".join(sorted(data.keys())))
'
}

# Waits until the two sinks handled at least <want> messages: wait_for_handled <want> <timeout>
wait_for_handled() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(handled_count "$SINK_PORT")" -ge "$want" ] \
       && [ "$(handled_count "$PG_SINK_PORT")" -ge "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The type of a column of the destination of MySQL: mysql_type <table> <column>
mysql_type() {
  mysql_root -N -B -e "SELECT COLUMN_TYPE FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA='$DEST' AND TABLE_NAME='$1' AND COLUMN_NAME='$2';"
}

# The type of a column of the destination of PostgreSQL: pg_type <table> <column>
pg_type() {
  psql_root -t -A -c "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '$DEST' AND c.relname = '$1' AND a.attname = '$2' AND a.attnum > 0;"
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
# The workload of the test goes into the report, before the preconditions: a run that fails right
# away still describes what it was going to do.
write_workload

# A missing precondition is a check that failed: it goes into the file of the checks, so that the
# report of the run says what was missing.
[ -f "$CAPTURE_JAR" ] || { fail "the capture jar is there" "the capture jar is missing: $CAPTURE_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$SINK_JAR" ] || { fail "the sink jar is there" "the sink jar is missing: $SINK_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$JDBC_JAR" ] || { fail "the JDBC landing is there" "the landing is missing: $JDBC_JAR, run './mvnw clean install' first"; exit 1; }
[ -f "$PG_JAR" ] || { fail "the PostgreSQL landing is there" "the landing is missing: $PG_JAR, run './mvnw clean install' first"; exit 1; }
command -v mysql >/dev/null || { fail "the mysql client is there" "the mysql client is missing"; exit 1; }
command -v curl >/dev/null || { fail "curl is there" "curl is missing"; exit 1; }
command -v python3 >/dev/null || { fail "python3 is there" "python3 is missing"; exit 1; }
if ! command -v psql >/dev/null 2>&1; then
  # the client of PostgreSQL is not installed on the host: the one of the container is used
  command -v docker >/dev/null || { fail "the psql client is there" "the psql client is missing (and there is no docker to run it in a container)"; exit 1; }
  docker inspect "$PG_CONTAINER" >/dev/null 2>&1 \
    || { fail "the psql client is there" "the psql client is missing and the container $PG_CONTAINER is not there"; exit 1; }
fi
mysql_root -e "SELECT 1" >/dev/null || { fail "MySQL is reachable" "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT"; exit 1; }
psql_root -c "SELECT 1" >/dev/null || { fail "PostgreSQL is reachable" "PostgreSQL is not reachable on $PG_HOST:$PG_PORT"; exit 1; }
port_open "$REDIS_HOST" "$REDIS_PORT" || { fail "the Redis is reachable" "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }
pass "the preconditions are met" "MySQL, PostgreSQL and Redis are reachable"

# The destination is dropped at the end of the test when the test created it
if [ "$(mysql_root -N -B -e "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$DEST';")" = "0" ] \
   && [ "$(psql_root -t -A -c "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='$DEST';")" = "0" ]; then
  OWN_DEST=1
fi

# ---------------------------------------------------------------------------
# 1. the fixture
# ---------------------------------------------------------------------------
log "preparing the source database"
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;

DROP TABLE IF EXISTS $DB.$TABLE;
CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note VARCHAR(64) NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS $DB.$NOPK_TABLE;
CREATE TABLE $DB.$NOPK_TABLE (
  tag VARCHAR(32) NOT NULL,
  payload VARCHAR(128) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. the add-ons of the landings and of the message queue
# ---------------------------------------------------------------------------
# The landings are not built into the sink, and the implementation of the message queue is not
# built into it either: the jars are dropped into the lib/ directory, the launcher puts that
# directory on the classpath.
log "installing the landings and the message queue"
cp "$JDBC_JAR" "$LIB_JDBC/"
cp "$PG_JAR" "$LIB_PG/"
cp "$MQ_JAR" "$LIB_JDBC/"
cp "$MQ_JAR" "$LIB_PG/"
cp "$MQ_JAR" "$LIB_CAPTURE/"
info "$(basename "$JDBC_JAR") -> $LIB_JDBC"
info "$(basename "$PG_JAR") -> $LIB_PG"
info "$(basename "$MQ_JAR") -> $LIB_JDBC, $LIB_PG, $LIB_CAPTURE"

# ---------------------------------------------------------------------------
# 3. the capture and the two sinks
# ---------------------------------------------------------------------------
log "starting the capture (mq=redis)"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$CDC_USER" \
  --cdc.capture.mysql.password="$CDC_PASSWORD" \
  --cdc.capture.mysql.server-id=10001 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
PIDS+=($!)

log "starting the sink of the MySQL landing (sink=jdbc)"
# The DDL of the source is not applied: the table of the destination is built out of the schema
# of the source (the cdc.schema header), the way the Debezium JDBC sink does it.
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_JDBC" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="$GROUP_MYSQL" \
  --cdc.sink.mq.topic-pattern="$TOPIC_PATTERN" \
  --cdc.sink.sink.type=jdbc \
  "--cdc.sink.sink.options.url=$MYSQL_URL" \
  --cdc.sink.sink.options.username="$MYSQL_ROOT_USER" \
  --cdc.sink.sink.options.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.sink.sink.options.schema="$DEST" \
  --cdc.sink.dead-letter-dir="$DEAD_LETTER" \
  --cdc.sink.poison-policy="$POISON_POLICY" \
  --cdc.sink.instance-id=sink-e2e-mysql \
  > "$WORK/sink-mysql.log" 2>&1 &
PIDS+=($!)

log "starting the sink of the PostgreSQL landing (sink=postgresql)"
# The DDL of the source is applied: the statement of MySQL is translated into the statement of
# PostgreSQL.
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_PG" "$SINK_LAUNCHER" \
  --server.port="$PG_SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="$GROUP_PG" \
  --cdc.sink.mq.topic-pattern="$TOPIC_PATTERN" \
  --cdc.sink.sink.type=postgresql \
  "--cdc.sink.sink.options.url=$PG_URL" \
  --cdc.sink.sink.options.username="$PG_USER" \
  --cdc.sink.sink.options.password="$PG_PASSWORD" \
  --cdc.sink.sink.options.schema="$DEST" \
  --cdc.sink.sink.options.apply-ddl=true \
  --cdc.sink.dead-letter-dir="$DEAD_LETTER" \
  --cdc.sink.poison-policy="$POISON_POLICY" \
  --cdc.sink.instance-id=sink-e2e-postgresql \
  > "$WORK/sink-postgresql.log" 2>&1 &
PIDS+=($!)

# the capture has to be connected and the sinks have to be running
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  CONNECTED=$(json_get "localhost:$PORT/status" connected)
  RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
  PG_RUNNING=$(json_get "localhost:$PG_SINK_PORT/status" running)
  [ "$CONNECTED" = "True" ] && [ "$RUNNING" = "True" ] && [ "$PG_RUNNING" = "True" ] && break
  sleep 1
done
CONNECTED=$(json_get "localhost:$PORT/status" connected)
RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
PG_RUNNING=$(json_get "localhost:$PG_SINK_PORT/status" running)
[ "$CONNECTED" = "True" ] || { fail "the capture did not connect to MySQL" "the capture is not connected to $MYSQL_HOST:$MYSQL_PORT"; tail -20 "$WORK/capture.log" >&2; exit 1; }
[ "$RUNNING" = "True" ] || { fail "the sink of MySQL did not start" "the sink of MySQL is not running"; tail -20 "$WORK/sink-mysql.log" >&2; exit 1; }
[ "$PG_RUNNING" = "True" ] || { fail "the sink of PostgreSQL did not start" "the sink of PostgreSQL is not running"; tail -20 "$WORK/sink-postgresql.log" >&2; exit 1; }
pass "the capture and the two sinks are running" "the capture is connected to $MYSQL_HOST:$MYSQL_PORT"

# the type of the queue and the discovered implementations
MQ_TYPE=$(json_get "localhost:$PORT/status" mq.type)
SINK_TYPE=$(json_get "localhost:$SINK_PORT/status" sink.type)
PG_SINK_TYPE=$(json_get "localhost:$PG_SINK_PORT/status" sink.type)
[ "$MQ_TYPE" = "redis" ] && pass "the capture uses the Redis implementation" \
                       "the queue is $MQ_TYPE on $REDIS_HOST:$REDIS_PORT" \
                       || fail "the capture uses $MQ_TYPE" "the queue is $MQ_TYPE"
[ "$SINK_TYPE" = "jdbc" ] && pass "the sink of MySQL uses the JDBC landing" \
                         "the landing is $SINK_TYPE" \
                         || fail "the sink of MySQL uses $SINK_TYPE" "the landing is $SINK_TYPE"
[ "$PG_SINK_TYPE" = "postgresql" ] && pass "the sink of PostgreSQL uses the PostgreSQL landing" \
                                   "the landing is $PG_SINK_TYPE" \
                                   || fail "the sink of PostgreSQL uses $PG_SINK_TYPE" "the landing is $PG_SINK_TYPE"
SINKS=$(json_get "localhost:$SINK_PORT/status" spi.sinks)
case "$SINKS" in
  *jdbc*) pass "the JDBC landing is discovered by the SPI" "$SINKS" ;;
  *) fail "the JDBC landing was not discovered: $SINKS" "$SINKS" ;;
esac
PG_SINKS=$(json_get "localhost:$PG_SINK_PORT/status" spi.sinks)
case "$PG_SINKS" in
  *postgresql*) pass "the PostgreSQL landing is discovered by the SPI" "$PG_SINKS" ;;
  *) fail "the PostgreSQL landing was not discovered: $PG_SINKS" "$PG_SINKS" ;;
esac

# ---------------------------------------------------------------------------
# 4. the workload
# ---------------------------------------------------------------------------
log "inserting the rows"
VALUES=""
for i in $(seq -w 1 "$ROWS"); do
  [ -n "$VALUES" ] && VALUES="$VALUES,"
  if [ "$i" = "01" ]; then
    VALUES="$VALUES('SINK-$i',$i.0000,$i,NULL)"
  else
    VALUES="$VALUES('SINK-$i',$i.0000,$i,'note-$i')"
  fi
done
mysql_root "$DB" -e "INSERT INTO $TABLE(order_no, amount, qty, note) VALUES $VALUES;"

log "updating a row"
mysql_root "$DB" -e "UPDATE $TABLE SET amount=999.0000, note='updated' WHERE order_no='SINK-02';"

log "deleting a row"
mysql_root "$DB" -e "DELETE FROM $TABLE WHERE order_no='SINK-03';"

log "inserting the rows of the table without a primary key"
NOPK_VALUES=""
for i in $(seq 1 "$NOPK_ROWS"); do
  [ -n "$NOPK_VALUES" ] && NOPK_VALUES="$NOPK_VALUES,"
  if [ "$i" = "$NOPK_ROWS" ]; then
    NOPK_VALUES="$NOPK_VALUES('tag-$i',NULL)"
  else
    NOPK_VALUES="$NOPK_VALUES('tag-$i','payload-$i')"
  fi
done
mysql_root "$DB" -e "INSERT INTO $NOPK_TABLE(tag, payload) VALUES $NOPK_VALUES;"

log "adding a column to the table of the source"
mysql_root "$DB" -e "ALTER TABLE $TABLE ADD COLUMN extra VARCHAR(32) NULL;"
mysql_root "$DB" -e "UPDATE $TABLE SET extra='extra-1' WHERE order_no='SINK-01';"

# the rows, the update, the delete, the rows of the table without a primary key, the DDL and the
# update that follows it
EXPECTED=$(( ROWS + 1 + 1 + NOPK_ROWS + 1 + 1 ))
info "the test waits for $EXPECTED messages"
write_workload

if wait_for_handled "$EXPECTED" 180; then
  pass "the two sinks handled the $EXPECTED messages" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $EXPECTED"
else
  fail "the sink of MySQL handled $(handled_count "$SINK_PORT") and the sink of PostgreSQL handled $(handled_count "$PG_SINK_PORT") of the $EXPECTED messages" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $EXPECTED"
  tail -30 "$WORK/sink-mysql.log" >&2
  tail -30 "$WORK/sink-postgresql.log" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# 5. a message that cannot be decoded (the poison message)
# ---------------------------------------------------------------------------
# The message is written into the stream of the table directly: its body is not a change of this
# protocol, so the sink cannot decode it. Such a message is broken for good, so retrying it never
# succeeds and it must not block the partition: the message that is published behind it has to
# land all the same.
log "publishing a message that cannot be decoded"
POISON_BODY="this is not a change of this protocol"
POISON_TOPIC="flink.$DB.$TABLE"

# the message before the poison message: it makes sure that the poison message is in the middle
# of the stream and not at its end
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='before-poison' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message before the poison message is published"
else
  fail "the capture published the message before the poison message" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

POISON_ID=$(redis_xadd "$REDIS_PREFIX$POISON_TOPIC" "$POISON_BODY" "cdc.db=$DB" "cdc.table=$TABLE")
if [ -n "$POISON_ID" ]; then
  info "the message that cannot be decoded is $POISON_ID"
else
  fail "the message that cannot be decoded was published" \
       "the message could not be written into the stream of $POISON_TOPIC"
fi
POISON_MS=${POISON_ID%%-*}

# the message behind the poison message: it lands only when the partition is not blocked
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='after-poison' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message behind the poison message is published"
else
  fail "the capture published the message behind the poison message" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

# the sinks have to handle the two messages: the one before the poison message and the one behind
# it (the poison message itself is skipped, it is not landed)
if wait_for_handled $(( EXPECTED + 2 )) 120; then
  pass "the sinks handled the messages around the message that cannot be decoded" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $(( EXPECTED + 2 ))"
else
  fail "the sinks did not handle the messages around the message that cannot be decoded" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $(( EXPECTED + 2 )): the partition is blocked by the message that cannot be decoded"
fi

# the message that cannot be decoded is counted
MYSQL_POISONED=$(poisoned_count "$SINK_PORT")
PG_POISONED=$(poisoned_count "$PG_SINK_PORT")
[ "$MYSQL_POISONED" -ge 1 ] && pass "the sink of MySQL counted the message that could not be decoded" \
                            "$MYSQL_POISONED messages" \
                            || fail "the sink of MySQL counted no message that could not be decoded" \
                                    "$MYSQL_POISONED messages"
[ "$PG_POISONED" -ge 1 ] && pass "the sink of PostgreSQL counted the message that could not be decoded" \
                         "$PG_POISONED messages" \
                         || fail "the sink of PostgreSQL counted no message that could not be decoded" \
                                 "$PG_POISONED messages"

# the message that cannot be decoded is in the dead letter, so that it is not lost
DEAD_FILES=$(find "$DEAD_LETTER" -type f -name '*.json' 2>/dev/null | wc -l || true)
DEAD_CONTENT=$(cat "$DEAD_LETTER"/*.json 2>/dev/null || true)
if [ "$DEAD_FILES" -ge 1 ] && printf '%s' "$DEAD_CONTENT" | grep -q "$POISON_BODY"; then
  pass "the message that could not be decoded is in the dead letter" \
       "$DEAD_FILES files in $DEAD_LETTER"
else
  fail "the message that could not be decoded is not in the dead letter" \
       "$DEAD_FILES files in $DEAD_LETTER"
fi

# the offset moved past the message that could not be decoded: the partition is not blocked
MYSQL_OFFSET=$(committed_offset "$SINK_PORT" "$POISON_TOPIC")
PG_OFFSET=$(committed_offset "$PG_SINK_PORT" "$POISON_TOPIC")
if [ -n "$MYSQL_OFFSET" ] && [ -n "$POISON_MS" ] && [ "$MYSQL_OFFSET" -ge "$POISON_MS" ]; then
  pass "the sink of MySQL committed its offset past the message that could not be decoded" \
       "the offset is $MYSQL_OFFSET, the message was $POISON_ID"
else
  fail "the sink of MySQL did not commit its offset past the message that could not be decoded" \
       "the offset is $MYSQL_OFFSET, the message was $POISON_ID"
fi
if [ -n "$PG_OFFSET" ] && [ -n "$POISON_MS" ] && [ "$PG_OFFSET" -ge "$POISON_MS" ]; then
  pass "the sink of PostgreSQL committed its offset past the message that could not be decoded" \
       "the offset is $PG_OFFSET, the message was $POISON_ID"
else
  fail "the sink of PostgreSQL did not commit its offset past the message that could not be decoded" \
       "the offset is $PG_OFFSET, the message was $POISON_ID"
fi

# the message behind the poison message landed: the note of the row is the one of the last update
MYSQL_NOTE=$(mysql_root -N -B "$DEST" -e "SELECT note FROM $TABLE WHERE order_no='SINK-01';")
PG_NOTE=$(psql_root -t -A -c "SELECT note FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-01';")
[ "$MYSQL_NOTE" = "after-poison" ] && pass "the message behind the message that could not be decoded landed in MySQL" \
                                        "the note is $MYSQL_NOTE" \
                                    || fail "the message behind the message that could not be decoded did not land in MySQL" \
                                            "the note is $MYSQL_NOTE"
[ "$PG_NOTE" = "after-poison" ] && pass "the message behind the message that could not be decoded landed in PostgreSQL" \
                                 "the note is $PG_NOTE" \
                                 || fail "the message behind the message that could not be decoded did not land in PostgreSQL" \
                                         "the note is $PG_NOTE"
write_workload

# ---------------------------------------------------------------------------
# 6. the verification
# ---------------------------------------------------------------------------
log "comparing the rows of the source with the rows of the destinations"
SOURCE_ROWS=$(mysql_root -N -B "$DB" -e "SELECT CONCAT_WS('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM $TABLE ORDER BY id;")
MYSQL_ROWS=$(mysql_root -N -B "$DEST" -e "SELECT CONCAT_WS('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM $TABLE ORDER BY id;")
PG_ROWS=$(psql_root -t -A -c "SELECT concat_ws('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM \"$DEST\".\"$TABLE\" ORDER BY id;")
printf '%s\n' "$SOURCE_ROWS" > "$WORK/source.txt"
printf '%s\n' "$MYSQL_ROWS" > "$WORK/mysql.txt"
printf '%s\n' "$PG_ROWS" > "$WORK/postgresql.txt"
write_workload

SOURCE_COUNT=$(grep -c . "$WORK/source.txt" || true)
MYSQL_LINE_COUNT=$(grep -c . "$WORK/mysql.txt" || true)
PG_LINE_COUNT=$(grep -c . "$WORK/postgresql.txt" || true)

if [ "$SOURCE_ROWS" = "$MYSQL_ROWS" ]; then
  pass "the rows of the source are the rows of the MySQL destination" "$MYSQL_LINE_COUNT rows"
else
  fail "the rows of the MySQL destination are not the rows of the source" \
       "the source holds $SOURCE_COUNT rows, the MySQL destination holds $MYSQL_LINE_COUNT rows"
  diff -u "$WORK/source.txt" "$WORK/mysql.txt" >&2 || true
fi

if [ "$SOURCE_ROWS" = "$PG_ROWS" ]; then
  pass "the rows of the source are the rows of the PostgreSQL destination" "$PG_LINE_COUNT rows"
else
  fail "the rows of the PostgreSQL destination are not the rows of the source" \
       "the source holds $SOURCE_COUNT rows, the PostgreSQL destination holds $PG_LINE_COUNT rows"
  diff -u "$WORK/source.txt" "$WORK/postgresql.txt" >&2 || true
fi

# the update landed as an upsert: the row is overwritten, it is not duplicated
MYSQL_COUNT=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE;")
PG_COUNT=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\";")
[ "$MYSQL_COUNT" = "$(( ROWS - 1 ))" ] && pass "the update did not duplicate the row in MySQL" \
                                     "$MYSQL_COUNT rows" \
                                     || fail "the MySQL destination holds $MYSQL_COUNT rows (expected $(( ROWS - 1 )))" "$MYSQL_COUNT rows"
[ "$PG_COUNT" = "$(( ROWS - 1 ))" ] && pass "the update did not duplicate the row in PostgreSQL" \
                                  "$PG_COUNT rows" \
                                  || fail "the PostgreSQL destination holds $PG_COUNT rows (expected $(( ROWS - 1 )))" "$PG_COUNT rows"

# the deleted row is gone
MYSQL_DELETED=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE order_no='SINK-03';")
PG_DELETED=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-03';")
[ "$MYSQL_DELETED" = "0" ] && pass "the deleted row is gone from MySQL" \
                          "SINK-03 is not there" \
                          || fail "the deleted row is still in MySQL" "$MYSQL_DELETED rows still hold SINK-03"
[ "$PG_DELETED" = "0" ] && pass "the deleted row is gone from PostgreSQL" \
                         "SINK-03 is not there" \
                         || fail "the deleted row is still in PostgreSQL" "$PG_DELETED rows still hold SINK-03"

log "checking the types of the destinations"
# the types are the ones of the destination: the unsigned bigint of MySQL does not fit into the
# integer of PostgreSQL, so it becomes a numeric
MYSQL_ID=$(mysql_type "$TABLE" id)
PG_ID=$(pg_type "$TABLE" id)
info "MySQL: id is a $MYSQL_ID, PostgreSQL: id is a $PG_ID"
[ "$MYSQL_ID" = "bigint unsigned" ] && pass "the type of MySQL is kept in MySQL" \
                                    "the id column is $MYSQL_ID" \
                                    || fail "the type of the id column of MySQL is $MYSQL_ID" "the id column is $MYSQL_ID"
[ "$PG_ID" = "numeric(20,0)" ] && pass "the type of PostgreSQL is the type of PostgreSQL" \
                               "the id column is $PG_ID" \
                               || fail "the type of the id column of PostgreSQL is $PG_ID" "the id column is $PG_ID"

PG_NAME=$(pg_type "$TABLE" order_no)
PG_AMOUNT=$(pg_type "$TABLE" amount)
info "PostgreSQL: order_no is a $PG_NAME, amount is a $PG_AMOUNT"
[ "$PG_NAME" = "character varying(64)" ] && pass "the text of MySQL becomes a text of PostgreSQL" \
                                         "the order_no column is $PG_NAME" \
                                         || fail "the type of the order_no column of PostgreSQL is $PG_NAME" "the order_no column is $PG_NAME"
[ "$PG_AMOUNT" = "numeric(18,4)" ] && pass "the decimal of MySQL becomes a numeric of PostgreSQL" \
                                    "the amount column is $PG_AMOUNT" \
                                    || fail "the type of the amount column of PostgreSQL is $PG_AMOUNT" "the amount column is $PG_AMOUNT"

log "checking the evolution of the schema"
MYSQL_EXTRA=$(mysql_type "$TABLE" extra)
PG_EXTRA=$(pg_type "$TABLE" extra)
[ -n "$MYSQL_EXTRA" ] && pass "the column that was added in the source is in the MySQL destination" \
                       "the extra column is $MYSQL_EXTRA" \
                       || fail "the column that was added in the source is not in the MySQL destination" "the extra column is not there"
[ -n "$PG_EXTRA" ] && pass "the column that was added in the source is in the PostgreSQL destination" \
                    "the extra column is $PG_EXTRA" \
                    || fail "the column that was added in the source is not in the PostgreSQL destination" "the extra column is not there"

log "checking the table without a primary key"
MYSQL_KEY=$(mysql_type "$NOPK_TABLE" __cdc_key)
PG_KEY=$(pg_type "$NOPK_TABLE" __cdc_key)
[ -n "$MYSQL_KEY" ] && pass "the technical key column is in the MySQL destination" \
                     "the __cdc_key column is $MYSQL_KEY" \
                     || fail "the technical key column is not in the MySQL destination" "the __cdc_key column is not there"
[ -n "$PG_KEY" ] && pass "the technical key column is in the PostgreSQL destination" \
                  "the __cdc_key column is $PG_KEY" \
                  || fail "the technical key column is not in the PostgreSQL destination" "the __cdc_key column is not there"

MYSQL_NOPK=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $NOPK_TABLE;")
PG_NOPK=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$NOPK_TABLE\";")
[ "$MYSQL_NOPK" = "$NOPK_ROWS" ] && pass "the $NOPK_ROWS rows without a primary key landed in MySQL" \
                                  "$MYSQL_NOPK rows" \
                                  || fail "the MySQL destination holds $MYSQL_NOPK rows without a primary key" "$MYSQL_NOPK rows"
[ "$PG_NOPK" = "$NOPK_ROWS" ] && pass "the $NOPK_ROWS rows without a primary key landed in PostgreSQL" \
                               "$PG_NOPK rows" \
                               || fail "the PostgreSQL destination holds $PG_NOPK rows without a primary key" "$PG_NOPK rows"

# the technical key column holds the key of the message: the values of the row joined with a bar
MYSQL_TECH=$(mysql_root -N -B "$DEST" -e "SELECT __cdc_key FROM $NOPK_TABLE WHERE tag='tag-1';")
[ "$MYSQL_TECH" = "tag-1|payload-1" ] && pass "the technical key column holds the key of the message" \
                                        "$MYSQL_TECH" \
                                        || fail "the technical key column holds '$MYSQL_TECH'" "$MYSQL_TECH"

# ---------------------------------------------------------------------------
# 7. the offsets
# ---------------------------------------------------------------------------
log "checking the committed offsets"
OFFSETS=$(json_get "localhost:$SINK_PORT/offsets" committed)
PG_OFFSETS=$(json_get "localhost:$PG_SINK_PORT/offsets" committed)
OFFSET_TOPICS=$(printf '%s' "$OFFSETS" | offset_topics)
PG_OFFSET_TOPICS=$(printf '%s' "$PG_OFFSETS" | offset_topics)
info "MySQL: $OFFSET_TOPICS"
case "$OFFSETS" in
  *"flink.$DB.$TABLE"*) pass "the sink of MySQL committed its offsets" "$OFFSET_TOPICS" ;;
  *) fail "the committed offsets of the sink of MySQL are empty" "$OFFSET_TOPICS" ;;
esac
case "$PG_OFFSETS" in
  *"flink.$DB.$TABLE"*) pass "the sink of PostgreSQL committed its offsets" "$PG_OFFSET_TOPICS" ;;
  *) fail "the committed offsets of the sink of PostgreSQL are empty" "$PG_OFFSET_TOPICS" ;;
esac

# ---------------------------------------------------------------------------
# result
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end test of the landings passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end test of the landings FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
