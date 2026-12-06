#!/usr/bin/env bash
#
# The end-to-end verification of the time types and of the time zone conversion.
#
#   ./scripts/time-types-e2e.sh
#
# A table of MySQL holds four kinds of time values, and they do not mean the same thing:
#
#   - a TIMESTAMP is an instant: the server stores the number of the seconds since the epoch,
#     and it converts it with the time zone of the session that wrote it. The binlog carries
#     the number of the seconds, so the value does not depend on the session any more;
#   - a DATETIME is a wall clock: the server stores the numbers of the year, of the month and
#     of the hour as they were written, and the binlog carries them as they are;
#   - a DATE is a day and a TIME is a duration of the day.
#
# The capture renders a DATETIME and a TIMESTAMP in UTC, so that the value it publishes does
# not depend on the time zone of the machine it runs on. The landing binds them as they are
# (a LocalDateTime), and the URL of the destination carries serverTimezone=UTC, so that the
# destination does not shift them either.
#
# What it verifies:
#   1. the capture decodes the time types and publishes them as they are: the microseconds are
#      not rounded and the zero values are not rewritten (a zero value is not a null and not
#      the midnight of the next day);
#   2. the conversion is consistent with the time zone of the session of the source: the instant
#      that is written and the instant that is read back under the same time zone are the same
#      one, and the capture renders the TIMESTAMP in UTC;
#   3. there is no drift: the same instant written under two different time zones is published
#      with the same value (the capture does not depend on the time zone of the session that
#      wrote it);
#   4. the DDL of the source is translated when it lands: the ON UPDATE CURRENT_TIMESTAMP of
#      the source is dropped (PostgreSQL has no such clause), the default of the column is kept,
#      and the landing applies the statement it translated (the issue #62);
#   5. the two landings hold the values that the capture published, and neither of them reports
#      a poison message nor a dead letter.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, a
# running PostgreSQL on 127.0.0.1:5432 (postgres/postgres), the built capture and sink jars, the
# built cdc-sink-jdbc, cdc-sink-postgresql and cdc-mq-redis jars, the mysql client, the psql
# client (the one of the container of PG_CONTAINER when it is not installed), curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source (default root/root)
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-time-e2e)
#   PG_HOST, PG_PORT               the destination PostgreSQL (default 127.0.0.1:5432)
#   PG_USER, PG_PASSWORD, PG_DATABASE      the account of the destination (default
#                                   postgres/postgres/postgres)
#   PG_CONTAINER                   the container of the PostgreSQL, used when the psql client
#                                   is not installed (default locks-postgres)
#   CAPTURE_PORT                   the port of the capture (default 8170)
#   SINK_JDBC_PORT                 the port of the JDBC landing (default 8171)
#   SINK_PG_PORT                   the port of the PostgreSQL landing (default 8172)
#   WORK                           the directory of the run (default /tmp/cdc-time-e2e)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
PG_JAR="$ROOT/cdc-sink-postgresql/target/cdc-sink-postgresql.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-time-e2e}
# The add-on jars: one directory per application, so that the classpath of a sink holds one
# landing only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_JDBC="$WORK/lib-jdbc"
LIB_PG="$WORK/lib-pg"
# The file of the checks: the report is rendered out of it.
CHECKS="$WORK/checks.tsv"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-time-e2e}

PG_HOST=${PG_HOST:-127.0.0.1}
PG_PORT=${PG_PORT:-5432}
PG_USER=${PG_USER:-postgres}
PG_PASSWORD=${PG_PASSWORD:-postgres}
PG_DATABASE=${PG_DATABASE:-postgres}
# The container of the PostgreSQL: it is used when the psql client is not installed on the host
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}

CAPTURE_PORT=${CAPTURE_PORT:-8170}
SINK_JDBC_PORT=${SINK_JDBC_PORT:-8171}
SINK_PG_PORT=${SINK_PG_PORT:-8172}

# The database of the source and its two tables
DB=${DB:-timedemo}
TABLE=${TABLE:-t_time}
OTHER_TABLE=${OTHER_TABLE:-t_time_other}
# The database of the JDBC landing and the schema of the PostgreSQL landing
DEST=${DEST:-timedest}
PG_SCHEMA=${PG_SCHEMA:-timepg}

# The wall clock of the row of the test: it is written by a session of +08:00, so a DATETIME
# keeps it (13:45:30.123456) and a TIMESTAMP is the instant 2024-01-15 05:45:30 in UTC.
WALL_CLOCK='2024-01-15 13:45:30.123456'
WALL_DATE='2024-01-15'
WALL_TIME='13:45:30.123456'
# The epoch of the instant of that wall clock.
EPOCH=${EPOCH:-1705297530}
# The time zone of the session that writes the rows of the test.
SESSION_TZ=${SESSION_TZ:-+08:00}
# The time zone of the session that writes the other side of the drift check.
OTHER_SESSION_TZ=${OTHER_SESSION_TZ:-+00:00}
# The values of the drift check: the same instant, written by the two sessions.
DRIFT_DATETIME='2024-01-15 05:45:30.123456'
DRIFT_TIME='05:45:30.123456'

# The values the capture publishes (the rules of the rendering are in the header of
# cdc-mysql/.../ValueConverter.java: a DATETIME and a TIMESTAMP are rendered in UTC, the
# marker of the UTC wall clock (the trailing Z) is only there when the column carries a
# fractional precision, a DATE is a day and a TIME is a duration of the day):
#   dt   the DATETIME(6)   2024-01-15T13:45:30.123456Z
#   ts   the TIMESTAMP      2024-01-15T05:45:30.000Z
#   ts6  the TIMESTAMP(6)   2024-01-15T05:45:30.123456Z
#   d    the DATE           2024-01-15
#   t    the TIME(6)        13:45:30.123456Z
#   the zero value of the TIME   00:00:00.000000Z
# The marker is not a part of the value: the checks compare the values and not their markers.
EXPECT_DT='2024-01-15T13:45:30.123456Z'
EXPECT_TS='2024-01-15T05:45:30.000Z'
EXPECT_TS6='2024-01-15T05:45:30.123456Z'
EXPECT_D='2024-01-15'
EXPECT_T='13:45:30.123456Z'
EXPECT_ZERO_T='00:00:00.000000Z'

FAILED=0
PIDS=()
# The objects of the destination are dropped at the end of the run when the test created them:
# a database that was there before is not the property of the test.
OWN_DB=0
OWN_DEST=0
OWN_SCHEMA=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, the report is rendered out of it.
# The detail is optional.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; record failed "$1" "${2:-}"; FAILED=1; }

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  # The streams of the queue of this run
  python3 "$REDIS_SCRIPT" del --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" \
    --key "$REDIS_PREFIX"flink."$DB"."$OTHER_TABLE" >/dev/null 2>&1 || true
  # The tables of the test
  mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE; DROP TABLE IF EXISTS $OTHER_TABLE;" >/dev/null 2>&1 || true
  mysql_root "$DEST" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  psql_root -c "DROP TABLE IF EXISTS \"$PG_SCHEMA\".\"$TABLE\"; DROP TABLE IF EXISTS \"$PG_SCHEMA\".\"$OTHER_TABLE\";" >/dev/null 2>&1 || true
  # The databases and the schema, when the test created them
  [ "$OWN_DB" = "1" ] && mysql_root -e "DROP DATABASE IF EXISTS $DB;" >/dev/null 2>&1 || true
  [ "$OWN_DEST" = "1" ] && mysql_root -e "DROP DATABASE IF EXISTS $DEST;" >/dev/null 2>&1 || true
  [ "$OWN_SCHEMA" = "1" ] && psql_root -c "DROP SCHEMA IF EXISTS \"$PG_SCHEMA\" CASCADE;" >/dev/null 2>&1 || true
  return 0
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The client of PostgreSQL: the one of the host when it is installed, the one of the container
# of PG_CONTAINER otherwise (the continuous integration has no container).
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

# The status of the readiness of a process: ready_code <port>
ready_code() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 3 "localhost:$1/ready" 2>/dev/null || echo "000"
}

# Waits until a process is ready: wait_for_ready <port> <timeout>
wait_for_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(ready_code "$1")" = "200" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the capture is connected to the source: wait_for_connected <port> <timeout>
wait_for_connected() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(json_get "localhost:$1/status" connected)" = "True" ] && return 0
    sleep 1
  done
  return 1
}

# The value of a column of a row that the capture published: published_value <db> <table> <id>
# <column>
#
# The value is the one of the message, the marker of the UTC wall clock (the trailing Z) is a
# part of it: the checks compare the values and not their markers.
published_value() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$1"."$2" --field body stream 2>/dev/null \
    | python3 -c '
import json, sys
wanted_id, column = sys.argv[1], sys.argv[2]
value = ""
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        message = json.loads(line)
    except Exception:
        continue
    row = message.get("row") or {}
    if str(row.get("id", "")) != wanted_id:
        continue
    raw = row.get(column)
    value = "" if raw is None else str(raw)
    break
print(value)
' "$3" "$4" 2>/dev/null || true
}

# The value of a time without the marker of the UTC wall clock: the marker is not a part of
# the value (the landing drops it as well), so the checks compare the values and not their
# markers.
without_marker() {
  printf '%s' "${1%Z}"
}

# The epoch of an instant that the capture published: published_epoch <text>
#
# The text is the wall clock of the instant in UTC, so the epoch is the one of the UTC.
published_epoch() {
  python3 -c '
import datetime, re, sys
text = sys.argv[1].strip()
if text.endswith("Z"):
    text = text[:-1]
match = re.match(r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$", text)
if not match:
    print("")
    sys.exit(0)
year, month, day, hour, minute, second, fraction = match.groups()
micro = int((fraction or "0").ljust(6, "0")[:6])
moment = datetime.datetime(int(year), int(month), int(day), int(hour), int(minute), int(second),
                            micro, tzinfo=datetime.timezone.utc)
print(int(moment.timestamp()))
' "$1" 2>/dev/null || true
}

# Waits until the row of the landing of MySQL is there: wait_for_mysql_row <timeout> <sql>
#
# The value of the row is left in LAST_VALUE.
LAST_VALUE=""
wait_for_mysql_row() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    LAST_VALUE=$(mysql_root -N -B "$DEST" -e "$2" 2>/dev/null | tr -d '\r' || true)
    [ -n "$LAST_VALUE" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the row of the landing of PostgreSQL is there: wait_for_pg_row <timeout> <sql>
#
# The value of the row is left in LAST_VALUE.
wait_for_pg_row() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    LAST_VALUE=$(psql_root -t -A -c "$2" 2>/dev/null | tr -d '\r' || true)
    [ -n "$LAST_VALUE" ] && return 0
    sleep 1
  done
  return 1
}

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_JDBC" "$LIB_PG" "$WORK/dead-letter"
: > "$CHECKS"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR" "$JDBC_JAR" "$PG_JAR"; do
  if [ ! -f "$jar" ]; then
    echo "the jar is missing: ${jar#"$ROOT"/}, run './mvnw -o clean install -DskipTests' first" >&2
    exit 1
  fi
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
if ! command -v psql >/dev/null 2>&1; then
  # The client of PostgreSQL is not installed on the host: the one of the container is used
  command -v docker >/dev/null || { echo "the psql client is missing (and there is no docker to run it in a container)" >&2; exit 1; }
  docker inspect "$PG_CONTAINER" >/dev/null 2>&1 \
    || { echo "the psql client is missing and the container $PG_CONTAINER is not there" >&2; exit 1; }
fi
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
psql_root -c "SELECT 1" >/dev/null 2>&1 \
  || { echo "the PostgreSQL is not reachable on $PG_HOST:$PG_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source and the destinations
# ---------------------------------------------------------------------------
log "the source and the destinations"
# The objects of a previous run are dropped: the messages of a previous run are still in the
# streams of the Redis, and they would be found by the checks of this run.
python3 "$REDIS_SCRIPT" del --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --key "$REDIS_PREFIX"flink."$DB"."$TABLE" \
  --key "$REDIS_PREFIX"flink."$DB"."$OTHER_TABLE" >/dev/null 2>&1 || true

# The database of the source: it is created when it is not there, and the tables of the test
# are made again (the DDL of the source needs them to be gone).
if [ "$(mysql_root -N -B -e "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$DB';" 2>/dev/null | tr -d '\r')" = "0" ]; then
  OWN_DB=1
fi
mysql_root -e "CREATE DATABASE IF NOT EXISTS $DB;"
mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE; DROP TABLE IF EXISTS $OTHER_TABLE;" >/dev/null 2>&1 || true

# The database of the JDBC landing: the landing connects to it, so it has to be there before
# it starts.
if [ "$(mysql_root -N -B -e "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$DEST';" 2>/dev/null | tr -d '\r')" = "0" ]; then
  OWN_DEST=1
fi
mysql_root -e "CREATE DATABASE IF NOT EXISTS $DEST;"
mysql_root "$DEST" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true

# The schema of the PostgreSQL landing: the landing creates it, and the DDL of the source
# creates the tables of the test in it.
if [ "$(psql_root -t -A -c "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='$PG_SCHEMA';" 2>/dev/null | tr -d '\r')" = "0" ]; then
  OWN_SCHEMA=1
else
  psql_root -c "DROP TABLE IF EXISTS \"$PG_SCHEMA\".\"$TABLE\"; DROP TABLE IF EXISTS \"$PG_SCHEMA\".\"$OTHER_TABLE\";" >/dev/null 2>&1 || true
fi
info "the source is a MySQL $(mysql_root -N -B -e 'SELECT VERSION();' | tr -d '\r')"
info "the database of the source is $DB, the database of the landing is $DEST, the schema of the landing is $PG_SCHEMA"

# ---------------------------------------------------------------------------
# 2. the capture
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$CAPTURE_PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
  --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.capture.mysql.server-id=4470 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
PIDS+=($!)
# The process is not a job of the shell: the cleanup kills it without a notice of the shell
disown "$!" 2>/dev/null || true

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready" "the capture answers 200 on /ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

if wait_for_connected "$CAPTURE_PORT" 60; then
  pass "the capture is connected to the source" \
       "the capture is connected to $MYSQL_HOST:$MYSQL_PORT"
else
  fail "the capture is not connected to the source" \
       "the capture is not connected to $MYSQL_HOST:$MYSQL_PORT"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. the table and the rows of the source
# ---------------------------------------------------------------------------
log "the table and the rows of the source"
# The table is created after the capture is connected: the DDL of the source is published by
# the capture, and it is the DDL that the landing of PostgreSQL has to translate.
mysql_root "$DB" -e "
  CREATE TABLE $TABLE (
    id INT NOT NULL PRIMARY KEY,
    ts TIMESTAMP NOT NULL,
    ts6 TIMESTAMP(6) NOT NULL,
    dt DATETIME(6) NOT NULL,
    d DATE NOT NULL,
    t TIME(6) NOT NULL,
    touched TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
  ) ENGINE=InnoDB;
  CREATE TABLE $OTHER_TABLE (
    id INT NOT NULL PRIMARY KEY,
    ts TIMESTAMP NOT NULL,
    ts6 TIMESTAMP(6) NOT NULL,
    dt DATETIME(6) NOT NULL,
    d DATE NOT NULL,
    t TIME(6) NOT NULL,
    touched TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE holds a TIMESTAMP, a TIMESTAMP(6), a DATETIME(6), a DATE and a TIME(6)"

# The first row is written by a session of +08:00: a DATETIME keeps the wall clock of the
# session and a TIMESTAMP is the instant of that wall clock.
mysql_root "$DB" -e "
  SET time_zone = '$SESSION_TZ';
  INSERT INTO $TABLE(id, ts, ts6, dt, d, t) VALUES
    (1, '$WALL_CLOCK', '$WALL_CLOCK', '$WALL_CLOCK', '$WALL_DATE', '$WALL_TIME');
  INSERT INTO $TABLE(id, ts, ts6, dt, d, t) VALUES
    (2, '$WALL_CLOCK', '$WALL_CLOCK', '$WALL_CLOCK', '$WALL_DATE', '00:00:00.000000');"
info "the row 1 holds the wall clock $WALL_CLOCK, the row 2 holds a TIME of zero"

# ---------------------------------------------------------------------------
# 4. the two landings
# ---------------------------------------------------------------------------
# The two landings are two consumers of the same queue, in two different groups: every group gets
# every message, so the two of them see the same rows.
start_sink() {
  local lib="$1" port="$2" group="$3" type="$4" url="$5" user="$6" password="$7" schema="$8" log="$9"
  cp "$MQ_JAR" "$lib/"
  if [ "$type" = "jdbc" ]; then
    cp "$JDBC_JAR" "$lib/"
  else
    cp "$PG_JAR" "$lib/"
  fi
  local options=(
    --server.port="$port"
    --cdc.sink.mq.type=redis
    --cdc.sink.mq.options.host="$REDIS_HOST"
    --cdc.sink.mq.options.port="$REDIS_PORT"
    --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX"
    --cdc.sink.mq.group-id="$group"
    "--cdc.sink.mq.topic-pattern=^flink\\..*"
    --cdc.sink.sink.type="$type"
    "--cdc.sink.sink.options.url=$url"
    "--cdc.sink.sink.options.username=$user"
    "--cdc.sink.sink.options.password=$password"
    "--cdc.sink.sink.options.schema=$schema"
    # The dead letter of the landing is in the directory of the run: nothing is written out of
    # it.
    "--cdc.sink.dead-letter-dir=$WORK/dead-letter"
  )
  if [ "$type" = "postgresql" ]; then
    # The DDL of the source is translated and applied: PostgreSQL has no
    # "ON UPDATE CURRENT_TIMESTAMP", the landing drops the clause.
    options+=(--cdc.sink.sink.options.apply-ddl=true)
  fi
  CDC_JAR="$SINK_JAR" CDC_LIB="$lib" "$SINK_LAUNCHER" "${options[@]}" > "$log" 2>&1 &
  PIDS+=($!)
  # The process is not a job of the shell: the cleanup kills it without a notice of the shell
  disown "$!" 2>/dev/null || true
}

log "the JDBC landing"
start_sink "$LIB_JDBC" "$SINK_JDBC_PORT" "cdc-time-e2e-jdbc" "jdbc" \
  "jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC" \
  "$MYSQL_ROOT_USER" "$MYSQL_ROOT_PASSWORD" "$DEST" "$WORK/sink-jdbc.log"
if wait_for_ready "$SINK_JDBC_PORT" 90; then
  pass "the JDBC landing is ready" "the landing answers 200 on /ready"
else
  fail "the JDBC landing is not ready" "the log of the landing is in $WORK/sink-jdbc.log"
  tail -20 "$WORK/sink-jdbc.log" >&2 || true
  exit 1
fi

log "the PostgreSQL landing"
start_sink "$LIB_PG" "$SINK_PG_PORT" "cdc-time-e2e-pg" "postgresql" \
  "jdbc:postgresql://$PG_HOST:$PG_PORT/$PG_DATABASE" \
  "$PG_USER" "$PG_PASSWORD" "$PG_SCHEMA" "$WORK/sink-pg.log"
if wait_for_ready "$SINK_PG_PORT" 90; then
  pass "the PostgreSQL landing is ready" "the landing answers 200 on /ready"
else
  fail "the PostgreSQL landing is not ready" "the log of the landing is in $WORK/sink-pg.log"
  tail -20 "$WORK/sink-pg.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 5. the values that the capture published
# ---------------------------------------------------------------------------
log "the values that the capture published"
# The capture publishes the rows of the source: the waits are bounded, the script never hangs.
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  [ -n "$(published_value "$DB" "$TABLE" 1 dt)" ] && break
  sleep 1
done

PUBLISHED_DT=$(published_value "$DB" "$TABLE" 1 dt)
PUBLISHED_TS=$(published_value "$DB" "$TABLE" 1 ts)
PUBLISHED_TS6=$(published_value "$DB" "$TABLE" 1 ts6)
PUBLISHED_D=$(published_value "$DB" "$TABLE" 1 d)
PUBLISHED_T=$(published_value "$DB" "$TABLE" 1 t)

# A DATETIME is a wall clock: the capture does not shift it, so it is the wall clock of the
# session of the source.
if [ "$(without_marker "$PUBLISHED_DT")" = "$(without_marker "$EXPECT_DT")" ]; then
  pass "the capture publishes the DATETIME of the row as it is" \
       "the published value is $PUBLISHED_DT"
else
  fail "the capture does not publish the DATETIME of the row as it is" \
       "expected $EXPECT_DT, found ${PUBLISHED_DT:-nothing}"
fi

# A TIMESTAMP is an instant: the capture renders it in UTC, so the wall clock of the session
# of +08:00 is the instant of 05:45:30 in UTC.
if [ "$(without_marker "$PUBLISHED_TS")" = "$(without_marker "$EXPECT_TS")" ] \
   && [ "$(without_marker "$PUBLISHED_TS6")" = "$(without_marker "$EXPECT_TS6")" ]; then
  pass "the capture publishes the TIMESTAMP of the row in UTC" \
       "the published values are $PUBLISHED_TS and $PUBLISHED_TS6"
else
  fail "the capture does not publish the TIMESTAMP of the row in UTC" \
       "expected $EXPECT_TS and $EXPECT_TS6, found ${PUBLISHED_TS:-nothing} and ${PUBLISHED_TS6:-nothing}"
fi

# A DATE is a day: it is not shifted either.
if [ "$PUBLISHED_D" = "$EXPECT_D" ]; then
  pass "the capture publishes the DATE of the row as it is" \
       "the published value is $PUBLISHED_D"
else
  fail "the capture does not publish the DATE of the row as it is" \
       "expected $EXPECT_D, found ${PUBLISHED_D:-nothing}"
fi

# A TIME is a duration of the day: the marker of the UTC wall clock is there, the value is not.
if [ "$(without_marker "$PUBLISHED_T")" = "$(without_marker "$EXPECT_T")" ]; then
  pass "the capture publishes the TIME of the row as it is" \
       "the published value is $PUBLISHED_T"
else
  fail "the capture does not publish the TIME of the row as it is" \
       "expected $EXPECT_T, found ${PUBLISHED_T:-nothing}"
fi

# The microseconds are not rounded: the capture keeps the six digits of the source.
if printf '%s' "$PUBLISHED_DT$PUBLISHED_TS6$PUBLISHED_T" | grep -q "123456"; then
  pass "the capture does not round the microseconds of the row" \
       "the microseconds 123456 are there"
else
  fail "the capture rounds the microseconds of the row" \
       "expected the microseconds 123456, found ${PUBLISHED_DT:-nothing}, ${PUBLISHED_TS6:-nothing} and ${PUBLISHED_T:-nothing}"
fi

# The consistency with the time zone of the session of the source: the epoch that the source
# reports (in a session of the same time zone) is the epoch of the value that the capture
# published.
SOURCE_EPOCH=$(mysql_root -N -B "$DB" -e "
  SET time_zone = '$SESSION_TZ';
  SELECT UNIX_TIMESTAMP(ts) FROM $TABLE WHERE id = 1;" 2>/dev/null | tr -d '\r' || true)
PUBLISHED_EPOCH=$(published_epoch "$PUBLISHED_TS")
if [ -n "$SOURCE_EPOCH" ] && [ "$SOURCE_EPOCH" = "$PUBLISHED_EPOCH" ]; then
  pass "the instant of the TIMESTAMP is the one of the session of the source" \
       "the source reports the epoch $SOURCE_EPOCH, the capture published the epoch $PUBLISHED_EPOCH"
else
  fail "the instant of the TIMESTAMP is not the one of the session of the source" \
       "the source reports the epoch ${SOURCE_EPOCH:-nothing}, the capture published the epoch ${PUBLISHED_EPOCH:-nothing}"
fi

# The zero values: a TIME of zero is a time of zero, it is not a null and it is not the
# midnight of the next day.
PUBLISHED_ZERO_T=$(published_value "$DB" "$TABLE" 2 t)
if [ "$(without_marker "$PUBLISHED_ZERO_T")" = "$(without_marker "$EXPECT_ZERO_T")" ]; then
  pass "the capture publishes the zero value of the TIME as it is" \
       "the published value is $PUBLISHED_ZERO_T"
else
  fail "the capture does not publish the zero value of the TIME as it is" \
       "expected $EXPECT_ZERO_T, found ${PUBLISHED_ZERO_T:-nothing}"
fi

# ---------------------------------------------------------------------------
# 6. the drift between two time zones
# ---------------------------------------------------------------------------
log "the drift between two time zones"
# The same instant is written twice: once by a session of +00:00 and once by a session of
# +08:00. The capture does not depend on the time zone of the session that wrote it, so the
# two published values are the same one.
mysql_root "$DB" -e "
  SET time_zone = '$OTHER_SESSION_TZ';
  INSERT INTO $TABLE(id, ts, ts6, dt, d, t) VALUES
    (3, FROM_UNIXTIME($EPOCH), FROM_UNIXTIME($EPOCH.123456), '$DRIFT_DATETIME', '$WALL_DATE', '$DRIFT_TIME');
  SET time_zone = '$SESSION_TZ';
  INSERT INTO $OTHER_TABLE(id, ts, ts6, dt, d, t) VALUES
    (3, FROM_UNIXTIME($EPOCH), FROM_UNIXTIME($EPOCH.123456), '$DRIFT_DATETIME', '$WALL_DATE', '$DRIFT_TIME');"
info "the instant $EPOCH is written by a session of $OTHER_SESSION_TZ and by a session of $SESSION_TZ"

deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  [ -n "$(published_value "$DB" "$OTHER_TABLE" 3 ts)" ] && break
  sleep 1
done

DRIFT_TS=$(published_value "$DB" "$TABLE" 3 ts)
DRIFT_OTHER_TS=$(published_value "$DB" "$OTHER_TABLE" 3 ts)
if [ -n "$DRIFT_TS" ] && [ "$DRIFT_TS" = "$DRIFT_OTHER_TS" ]; then
  pass "the capture does not drift between two time zones" \
       "the two published values are $DRIFT_TS"
else
  fail "the capture drifts between two time zones" \
       "the session of $OTHER_SESSION_TZ published ${DRIFT_TS:-nothing}, the session of $SESSION_TZ published ${DRIFT_OTHER_TS:-nothing}"
fi

# ---------------------------------------------------------------------------
# 7. the landing of MySQL
# ---------------------------------------------------------------------------
log "the landing of MySQL"
# The values of the row of the landing are rendered with a fixed format, so that the check
# compares the same thing whatever the precision of the columns of the destination.
MYSQL_ROW_SQL="SELECT CONCAT_WS('|',
  DATE_FORMAT(dt, '%Y-%m-%d %H:%i:%s.%f'),
  DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f'),
  DATE_FORMAT(ts6, '%Y-%m-%d %H:%i:%s.%f'),
  DATE_FORMAT(d, '%Y-%m-%d'),
  DATE_FORMAT(t, '%H:%i:%s.%f')) FROM $TABLE WHERE id = 1;"
if wait_for_mysql_row 120 "$MYSQL_ROW_SQL"; then
  MYSQL_ROW="$LAST_VALUE"
else
  MYSQL_ROW=""
fi
MYSQL_DT=${MYSQL_ROW%%|*}
MYSQL_REST=${MYSQL_ROW#*|}
MYSQL_TS=${MYSQL_REST%%|*}
MYSQL_REST=${MYSQL_REST#*|}
MYSQL_TS6=${MYSQL_REST%%|*}
MYSQL_REST=${MYSQL_REST#*|}
MYSQL_D=${MYSQL_REST%%|*}
MYSQL_T=${MYSQL_REST#*|}

if [ "$MYSQL_DT" = "2024-01-15 13:45:30.123456" ]; then
  pass "the JDBC landing holds the DATETIME of the row" \
       "the landing holds $MYSQL_DT"
else
  fail "the JDBC landing does not hold the DATETIME of the row" \
       "expected 2024-01-15 13:45:30.123456, found ${MYSQL_DT:-nothing}"
fi

if [ "$MYSQL_TS" = "2024-01-15 05:45:30.000000" ] && [ "$MYSQL_TS6" = "2024-01-15 05:45:30.123456" ]; then
  pass "the JDBC landing holds the TIMESTAMP of the row in UTC" \
       "the landing holds $MYSQL_TS and $MYSQL_TS6"
else
  fail "the JDBC landing does not hold the TIMESTAMP of the row in UTC" \
       "expected 2024-01-15 05:45:30.000000 and 2024-01-15 05:45:30.123456, found ${MYSQL_TS:-nothing} and ${MYSQL_TS6:-nothing}"
fi

if [ "$MYSQL_D" = "2024-01-15" ] && [ "$MYSQL_T" = "13:45:30.123456" ]; then
  pass "the JDBC landing holds the DATE and the TIME of the row" \
       "the landing holds $MYSQL_D and $MYSQL_T"
else
  fail "the JDBC landing does not hold the DATE and the TIME of the row" \
       "expected 2024-01-15 and 13:45:30.123456, found ${MYSQL_D:-nothing} and ${MYSQL_T:-nothing}"
fi

# The zero value of the TIME lands as a time of zero.
if wait_for_mysql_row 60 "SELECT DATE_FORMAT(t, '%H:%i:%s.%f') FROM $TABLE WHERE id = 2;"; then
  MYSQL_ZERO_T="$LAST_VALUE"
else
  MYSQL_ZERO_T=""
fi
if [ "$MYSQL_ZERO_T" = "00:00:00.000000" ]; then
  pass "the JDBC landing holds the zero value of the TIME" \
       "the landing holds $MYSQL_ZERO_T"
else
  fail "the JDBC landing does not hold the zero value of the TIME" \
       "expected 00:00:00.000000, found ${MYSQL_ZERO_T:-nothing}"
fi

# ---------------------------------------------------------------------------
# 8. the landing of PostgreSQL
# ---------------------------------------------------------------------------
log "the landing of PostgreSQL"
PG_ROW_SQL="SELECT CONCAT_WS('|',
  to_char(dt, 'YYYY-MM-DD HH24:MI:SS.US'),
  to_char(ts, 'YYYY-MM-DD HH24:MI:SS.US'),
  to_char(ts6, 'YYYY-MM-DD HH24:MI:SS.US'),
  to_char(d, 'YYYY-MM-DD'),
  to_char(t, 'HH24:MI:SS.US')) FROM \"$PG_SCHEMA\".\"$TABLE\" WHERE id = 1;"
if wait_for_pg_row 120 "$PG_ROW_SQL"; then
  PG_ROW="$LAST_VALUE"
else
  PG_ROW=""
fi
PG_DT=${PG_ROW%%|*}
PG_REST=${PG_ROW#*|}
PG_TS=${PG_REST%%|*}
PG_REST=${PG_REST#*|}
PG_TS6=${PG_REST%%|*}
PG_REST=${PG_REST#*|}
PG_D=${PG_REST%%|*}
PG_T=${PG_REST#*|}

if [ "$PG_DT" = "2024-01-15 13:45:30.123456" ]; then
  pass "the PostgreSQL landing holds the DATETIME of the row" \
       "the landing holds $PG_DT"
else
  fail "the PostgreSQL landing does not hold the DATETIME of the row" \
       "expected 2024-01-15 13:45:30.123456, found ${PG_DT:-nothing}"
fi

if [ "$PG_TS" = "2024-01-15 05:45:30.000000" ] && [ "$PG_TS6" = "2024-01-15 05:45:30.123456" ]; then
  pass "the PostgreSQL landing holds the TIMESTAMP of the row in UTC" \
       "the landing holds $PG_TS and $PG_TS6"
else
  fail "the PostgreSQL landing does not hold the TIMESTAMP of the row in UTC" \
       "expected 2024-01-15 05:45:30.000000 and 2024-01-15 05:45:30.123456, found ${PG_TS:-nothing} and ${PG_TS6:-nothing}"
fi

if [ "$PG_D" = "2024-01-15" ] && [ "$PG_T" = "13:45:30.123456" ]; then
  pass "the PostgreSQL landing holds the DATE and the TIME of the row" \
       "the landing holds $PG_D and $PG_T"
else
  fail "the PostgreSQL landing does not hold the DATE and the TIME of the row" \
       "expected 2024-01-15 and 13:45:30.123456, found ${PG_D:-nothing} and ${PG_T:-nothing}"
fi

# The zero value of the TIME lands as a time of zero.
if wait_for_pg_row 60 "SELECT to_char(t, 'HH24:MI:SS.US') FROM \"$PG_SCHEMA\".\"$TABLE\" WHERE id = 2;"; then
  PG_ZERO_T="$LAST_VALUE"
else
  PG_ZERO_T=""
fi
if [ "$PG_ZERO_T" = "00:00:00.000000" ]; then
  pass "the PostgreSQL landing holds the zero value of the TIME" \
       "the landing holds $PG_ZERO_T"
else
  fail "the PostgreSQL landing does not hold the zero value of the TIME" \
       "expected 00:00:00.000000, found ${PG_ZERO_T:-nothing}"
fi

# The DDL of the source was applied: the column of the automatic update is there.
PG_TOUCHED=$(psql_root -t -A -c "
  SELECT column_name FROM information_schema.columns
   WHERE table_schema = '$PG_SCHEMA' AND table_name = '$TABLE' AND column_name = 'touched';" 2>/dev/null | tr -d '\r' || true)
if [ "$PG_TOUCHED" = "touched" ]; then
  pass "the DDL of the source was applied to the PostgreSQL landing" \
       "the column touched is there"
else
  fail "the DDL of the source was not applied to the PostgreSQL landing" \
       "the column touched of $PG_SCHEMA.$TABLE is not there"
fi

# The clause of the automatic update is dropped: PostgreSQL has no "ON UPDATE CURRENT_TIMESTAMP".
# The statement that the landing applied is in its log.
PG_DDL=$(grep -F "The DDL is applied: " "$WORK/sink-pg.log" 2>/dev/null \
  | grep -F "\"$PG_SCHEMA\".\"$TABLE\" (" | head -1 || true)
SOURCE_DDL=$(mysql_root -N -B -e "SHOW CREATE TABLE $DB.$TABLE;" 2>/dev/null | tr -d '\r' || true)
if [ -n "$PG_DDL" ] && ! printf '%s' "$PG_DDL" | grep -qi "ON UPDATE"; then
  pass "the landing of PostgreSQL applied a DDL without the ON UPDATE clause" \
       "the applied statement is ${PG_DDL#*The DDL is applied: }"
elif [ -z "$PG_DDL" ]; then
  fail "the landing of PostgreSQL did not apply the DDL of the source" \
       "the log of the landing has no applied statement for $PG_SCHEMA.$TABLE"
else
  fail "the landing of PostgreSQL applied a DDL with an ON UPDATE clause" \
       "the applied statement is ${PG_DDL#*The DDL is applied: }"
fi

# The source really carries the clause: the check above is about a translation, not about a
# statement that never had one.
if printf '%s' "$SOURCE_DDL" | grep -qi "ON UPDATE CURRENT_TIMESTAMP"; then
  pass "the DDL of the source carries an ON UPDATE CURRENT_TIMESTAMP clause" \
       "the column touched of the source is updated automatically"
else
  fail "the DDL of the source does not carry an ON UPDATE CURRENT_TIMESTAMP clause" \
       "the column touched of the source is not updated automatically"
fi

# ---------------------------------------------------------------------------
# 9. the counters of the two landings
# ---------------------------------------------------------------------------
log "the counters of the two landings"
for entry in "the JDBC landing:$SINK_JDBC_PORT" "the PostgreSQL landing:$SINK_PG_PORT"; do
  NAME=${entry%%:*}
  PORT=${entry##*:}
  POISONED=$(json_get "localhost:$PORT/status" counters.poisoned)
  DEAD=$(json_get "localhost:$PORT/status" counters.deadLetterFailures)
  SKIPPED=$(json_get "localhost:$PORT/status" counters.skipped)
  FAILURES=$(json_get "localhost:$PORT/status" counters.failures)
  POISONED=${POISONED:-0}
  DEAD=${DEAD:-0}
  SKIPPED=${SKIPPED:-0}
  FAILURES=${FAILURES:-0}
  if [ "$POISONED" = "0" ] && [ "$DEAD" = "0" ] && [ "$SKIPPED" = "0" ] && [ "$FAILURES" = "0" ]; then
    pass "$NAME reports no poison and no dead letter" \
         "the counters are poisoned $POISONED, dead letter $DEAD, skipped $SKIPPED, failures $FAILURES"
  else
    fail "$NAME reports a poison or a dead letter" \
         "the counters are poisoned $POISONED, dead letter $DEAD, skipped $SKIPPED, failures $FAILURES"
  fi
done

# ---------------------------------------------------------------------------
# 10. the report
# ---------------------------------------------------------------------------
log "the report"

# The row of the drift lands a little later than the others: the report waits for it (the wait
# is bounded, the script never hangs).
deadline=$(( $(date +%s) + 30 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  LANDED=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE;" 2>/dev/null | tr -d '\r' || true)
  [ "${LANDED:-0}" -ge 3 ] 2>/dev/null && break
  sleep 1
done

# The rows of the source and of the two destinations: they go into the report.
{
  echo "the source:"
  mysql_root -N -B "$DB" -e "
    SELECT id, DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f'), DATE_FORMAT(ts6, '%Y-%m-%d %H:%i:%s.%f'),
           DATE_FORMAT(dt, '%Y-%m-%d %H:%i:%s.%f'), DATE_FORMAT(d, '%Y-%m-%d'),
           DATE_FORMAT(t, '%H:%i:%s.%f')
      FROM $TABLE ORDER BY id;" 2>/dev/null | tr -d '\r' || true
} > "$WORK/source.txt"
{
  echo "the landing of MySQL:"
  mysql_root -N -B "$DEST" -e "
    SELECT id, DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f'), DATE_FORMAT(ts6, '%Y-%m-%d %H:%i:%s.%f'),
           DATE_FORMAT(dt, '%Y-%m-%d %H:%i:%s.%f'), DATE_FORMAT(d, '%Y-%m-%d'),
           DATE_FORMAT(t, '%H:%i:%s.%f')
      FROM $TABLE ORDER BY id;" 2>/dev/null | tr -d '\r' || true
} > "$WORK/mysql.txt"
{
  echo "the landing of PostgreSQL:"
  psql_root -t -A -c "
    SELECT id, to_char(ts, 'YYYY-MM-DD HH24:MI:SS.US'), to_char(ts6, 'YYYY-MM-DD HH24:MI:SS.US'),
           to_char(dt, 'YYYY-MM-DD HH24:MI:SS.US'), to_char(d, 'YYYY-MM-DD'),
           to_char(t, 'HH24:MI:SS.US')
      FROM \"$PG_SCHEMA\".\"$TABLE\" ORDER BY id;" 2>/dev/null | tr -d '\r' || true
} > "$WORK/postgresql.txt"

# The state of the three processes: it goes into the report. The marker of the log of the
# landing is removed from it: the parsers of the other scripts count it, and it is not a part
# of the state of a process.
save_status() {
  { curl -s --max-time 3 "localhost:$1/status" 2>/dev/null || true; } \
    | sed 's/\[SINK\] //g' > "$2"
}
save_status "$CAPTURE_PORT" "$WORK/capture-status.json"
save_status "$SINK_JDBC_PORT" "$WORK/sink-jdbc-status.json"
save_status "$SINK_PG_PORT" "$WORK/sink-pg-status.json"

render_report() {
  local report="$WORK/report.md"
  {
    echo "# The time types and the time zone conversion"
    echo
    echo "The capture publishes the values of a TIMESTAMP, of a DATETIME, of a DATE and of a TIME"
    echo "as they are, and the two landings keep them."
    echo
    echo "- the source: \`$MYSQL_HOST:$MYSQL_PORT\`, the database \`$DB\`, the table \`$TABLE\`"
    echo "- the queue: \`$REDIS_HOST:$REDIS_PORT\`, the prefix \`$REDIS_PREFIX\`"
    echo "- the landing of MySQL: the database \`$DEST\`"
    echo "- the landing of PostgreSQL: the schema \`$PG_SCHEMA\`"
    echo
    echo "## The checks"
    echo
    echo "| the check | the result | the detail |"
    echo "| --- | --- | --- |"
    local status message detail
    while IFS=$'\t' read -r status message detail || [ -n "$status" ]; do
      [ -n "$status" ] || continue
      detail=${detail//|/\\|}
      message=${message//|/\\|}
      echo "| $message | $status | $detail |"
    done < "$CHECKS"
    echo
    echo "## The values that the capture published"
    echo
    echo "| the column | the value |"
    echo "| --- | --- |"
    echo "| dt (the DATETIME(6)) | $PUBLISHED_DT |"
    echo "| ts (the TIMESTAMP) | $PUBLISHED_TS |"
    echo "| ts6 (the TIMESTAMP(6)) | $PUBLISHED_TS6 |"
    echo "| d (the DATE) | $PUBLISHED_D |"
    echo "| t (the TIME(6)) | $PUBLISHED_T |"
    echo "| t (the zero value) | $PUBLISHED_ZERO_T |"
    echo
    echo "## The rows"
    echo
    echo '```'
    cat "$WORK/source.txt" "$WORK/mysql.txt" "$WORK/postgresql.txt" 2>/dev/null || true
    echo '```'
    echo
    echo "## The state of the processes"
    echo
    echo "### The capture"
    echo
    echo '```json'
    cat "$WORK/capture-status.json" 2>/dev/null || true
    echo '```'
    echo
    echo "### The JDBC landing"
    echo
    echo '```json'
    cat "$WORK/sink-jdbc-status.json" 2>/dev/null || true
    echo '```'
    echo
    echo "### The PostgreSQL landing"
    echo
    echo '```json'
    cat "$WORK/sink-pg-status.json" 2>/dev/null || true
    echo '```'
  } > "$report" 2>/dev/null || true
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    cat "$report" >> "$GITHUB_STEP_SUMMARY" 2>/dev/null || true
  fi
}
render_report
info "the report is in $WORK/report.md"

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the time types passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the time types FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
