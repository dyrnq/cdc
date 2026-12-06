#!/usr/bin/env bash
#
# The end-to-end verification of the filtering of the capture.
#
#   ./scripts/filter-e2e.sh
#
# The capture can be told which databases and which tables it has to publish:
#
#   --cdc.capture.mysql.include-databases=db1,db2
#   --cdc.capture.mysql.exclude-databases=db3
#   --cdc.capture.mysql.include-tables=db1.t1,db1.t2
#   --cdc.capture.mysql.exclude-tables=db1.t3
#
# The filters are read when the capture starts, so every phase of this script starts a capture of
# its own with the filters of the phase. A phase is isolated from the other ones by a prefix of
# the keys of the queue and by a database of the destination: the checks of a phase (the "nothing
# was published" ones) cannot be disturbed by the messages of another phase. The keys of the queue
# of a phase are dropped before the phase starts, so that the messages of a previous run are not
# taken for the messages of this one.
#
# What it verifies:
#   1. include-databases: the rows of the databases that are included are published, and the rows
#      of a database that is not included produce no message at all (the stream of the table does
#      not even exist);
#   2. include-tables: only the tables of the list are published, the form of a table is db.table;
#   3. exclude-databases: the rows of an excluded database are not published;
#   4. exclude-tables: the rows of an excluded table are not published;
#   5. the tables of one database that change in the same transaction are all published;
#   6. the DDL goes through the filters as well: a DDL of a database (CREATE DATABASE) is filtered
#      by the database only, a DDL of a table (CREATE TABLE, CREATE INDEX) is filtered by the
#      database and by the table, and the database of a statement that does not name one is the
#      database of the session;
#   7. the changes that are filtered do not block the position: the change that comes after them
#      is published all the same.
#
# The capture of a phase is stopped before the landing of the phase is started: the landing writes
# into a database of the same server, and a capture that would read that database would feed the
# landing with its own rows.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root) with the binary log on (the ROW format
# and the whole image of the row), a running Redis on 127.0.0.1:6379, the built capture and sink
# jars, the built cdc-mq-redis and cdc-sink-jdbc jars, the mysql client, curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-filter-e2e)
#   CAPTURE_PORT                   the port of the capture (default 8160)
#   SINK_PORT                      the port of the landing (default 8161)
#   WORK                           the directory of the run (default /tmp/cdc-filter-e2e)
#   READY_TIMEOUT                  how long a process may take to be ready (default 90)
#   CONNECT_TIMEOUT                how long the capture may take to be connected (default 60)
#   PUBLISH_TIMEOUT                how long a message may take to be published (default 60)
#   LAND_TIMEOUT                   how long a row may take to land (default 90)
#   PORT_TIMEOUT                   how long a port may be busy (default 60)
#   SETTLE                         the pause after the changes of a phase (default 2)
#   SERVER_ID                      the replica id of the capture (default 4460)
#   DB_MAIN, DB_SECOND, DB_THIRD   the databases of the source (default filterdemo, filtersecond,
#                                  filterthird)
#   DB_DDL                         the database of the DDL (default filterddl)
#   TABLE_ONE, TABLE_TWO           the tables of every database of the source (default t_one, t_two)
#   DEST_PREFIX                    the prefix of the databases of the destination (default filterdest)
#   URL_DB                         the database of the URL of the landing (default filterdest)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
# The implementation of the message queue and the landing are add-on jars: they are dropped into
# the lib/ directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-filter-e2e}
# The add-on jars: one directory per process, so that the classpath of a process holds one
# implementation only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_SINK="$WORK/lib-sink"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-filter-e2e}

CAPTURE_PORT=${CAPTURE_PORT:-8160}
SINK_PORT=${SINK_PORT:-8161}
# The replica id of the capture: it has to differ from the one of the source.
SERVER_ID=${SERVER_ID:-4460}

# The databases of the source and the tables of every one of them.
DB_MAIN=${DB_MAIN:-filterdemo}
DB_SECOND=${DB_SECOND:-filtersecond}
DB_THIRD=${DB_THIRD:-filterthird}
DB_DDL=${DB_DDL:-filterddl}
TABLE_ONE=${TABLE_ONE:-t_one}
TABLE_TWO=${TABLE_TWO:-t_two}
# The databases of the destination: one per phase, so that the phases cannot disturb each other.
DEST_PREFIX=${DEST_PREFIX:-filterdest}
# The database of the JDBC URL: the landing connects to it, its tables go into the schema of the
# option (a database of MySQL), which the landing creates when it is not there yet.
URL_DB=${URL_DB:-filterdest}

READY_TIMEOUT=${READY_TIMEOUT:-90}
CONNECT_TIMEOUT=${CONNECT_TIMEOUT:-60}
PUBLISH_TIMEOUT=${PUBLISH_TIMEOUT:-60}
LAND_TIMEOUT=${LAND_TIMEOUT:-90}
# How long a port may be busy (another process is listening on it) before the run gives up.
PORT_TIMEOUT=${PORT_TIMEOUT:-60}
# The time the capture is given to publish what it must not publish: the changes that are filtered
# come before the changes that are published, so the capture has read them when the published ones
# arrive. The pause is the margin.
SETTLE=${SETTLE:-2}

FAILED=0
CHECKS=()
PROCESSES=()
DESTINATIONS=()
PIDS=()
CAPTURE_PID=""
SINK_PID=""

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() {
  printf '\033[1;32m  PASS\033[0m %s\n' "$1"
  [ -n "${2:-}" ] && printf '         %s\n' "$2"
  CHECKS+=("PASS|$1")
  return 0
}
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  [ -n "${2:-}" ] && printf '         %s\n' "$2"
  CHECKS+=("FAIL|$1")
  FAILED=1
  return 0
}

# The state of a process in the report: record_process <phase> <process> <state> <detail>
record_process() {
  PROCESSES+=("$1|$2|$3|$4")
}

cleanup() {
  set +e
  if [ "${#PIDS[@]}" -gt 0 ]; then
    for pid in "${PIDS[@]}"; do
      [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
    done
  fi
  # The objects of the run are dropped: the databases of the source and the ones of the
  # destination.
  mysql_root -e "
    DROP DATABASE IF EXISTS $DB_MAIN;
    DROP DATABASE IF EXISTS $DB_SECOND;
    DROP DATABASE IF EXISTS $DB_THIRD;
    DROP DATABASE IF EXISTS $DB_DDL;
    DROP DATABASE IF EXISTS $URL_DB;
    DROP DATABASE IF EXISTS ${DEST_PREFIX}1;
    DROP DATABASE IF EXISTS ${DEST_PREFIX}2;
    DROP DATABASE IF EXISTS ${DEST_PREFIX}3;
    DROP DATABASE IF EXISTS ${DEST_PREFIX}4;
    DROP DATABASE IF EXISTS ${DEST_PREFIX}5;" >/dev/null 2>&1
  # The keys of the queue of the phases are dropped as well.
  for phase in 1 2 3 4 5 6 7 8 9; do
    drop_queue "$(phase_prefix "$phase")"
  done
  return 0
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# the clients
# ---------------------------------------------------------------------------

# The client of MySQL: the password is in the environment, so that the client does not warn about
# it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, an empty string when the endpoint does not answer).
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

# ---------------------------------------------------------------------------
# the queue
# ---------------------------------------------------------------------------

# The prefix of the keys of a phase: phase_prefix <phase>
phase_prefix() {
  printf '%s-p%s' "$REDIS_PREFIX" "$1"
}

# The database of the destination of a phase: phase_dest <phase>
phase_dest() {
  printf '%s%s' "$DEST_PREFIX" "$1"
}

# The number of the entries of a stream of the queue: stream_len <prefix> <topic>
stream_len() {
  local n
  n=$(python3 "$REDIS_SCRIPT" xlen --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$1$2" 2>/dev/null | tr -d '\r') || n=0
  case "$n" in
    '' | *[!0-9]*) n=0 ;;
  esac
  printf '%s' "$n"
}

# The DDL statements of the entries of a stream of the queue: stream_ddls <prefix> <topic>
stream_ddls() {
  python3 "$REDIS_SCRIPT" stream --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$1$2" --field cdc.ddl 2>/dev/null || true
}

# Waits until a stream of the queue holds an entry: wait_for_stream <prefix> <topic> <timeout>
wait_for_stream() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(stream_len "$1" "$2")" -gt 0 ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The keys of the queue of a phase are dropped: the checks of a phase have to be conclusive, the
# messages of a previous run must not be taken for the messages of this one.
# drop_queue <the prefix of the keys>
drop_queue() {
  python3 - "$REDIS_SCRIPT" "$REDIS_HOST" "$REDIS_PORT" "$1" <<'PY' 2>/dev/null || true
import importlib.machinery
import importlib.util
import sys

loader = importlib.machinery.SourceFileLoader("redis_stream", sys.argv[1])
spec = importlib.util.spec_from_loader("redis_stream", loader)
module = importlib.util.module_from_spec(spec)
loader.exec_module(module)
connection = module.Connection(sys.argv[2], int(sys.argv[3]), "", "", 0, 5.0)
keys = connection.command("KEYS", sys.argv[4] + "*") or []
if keys:
    connection.command("DEL", *keys)
PY
}

# ---------------------------------------------------------------------------
# the processes
# ---------------------------------------------------------------------------

# Waits until the answer of an endpoint of a process is 200: wait_for_ready <port> <timeout>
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

# Waits until the capture is connected to the source: wait_for_connected <port> <timeout>
wait_for_connected() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(json_get "localhost:$1/status" connected)" = "True" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Whether the port can be bound: a port is busy when another process listens on it (a socket that
# is in TIME_WAIT does not keep it busy).
port_free() {
  python3 - "$1" <<'PY' 2>/dev/null
import socket
import sys

sock = socket.socket()
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
    sock.bind(("0.0.0.0", int(sys.argv[1])))
except OSError:
    sys.exit(1)
finally:
    sock.close()
PY
}

# Waits until the port can be bound: wait_port_free <port> <timeout>
wait_port_free() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if port_free "$1"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Starts the capture of a phase: start_capture <phase> <the databases to include> [the other
# options of the filters]
# The databases to include are always given: the configuration of the capture holds a default for
# them, and a phase that does not name them has to capture all of them.
start_capture() {
  local phase="$1" include_databases="$2"
  shift 2
  if ! wait_port_free "$CAPTURE_PORT" "$PORT_TIMEOUT"; then
    echo "the port $CAPTURE_PORT is busy, another process is listening on it" >&2
    exit 1
  fi
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
    --server.port="$CAPTURE_PORT" \
    --cdc.capture.mysql.host="$MYSQL_HOST" \
    --cdc.capture.mysql.port="$MYSQL_PORT" \
    --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
    --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
    --cdc.capture.mysql.server-id="$SERVER_ID" \
    --cdc.capture.mq.type=redis \
    --cdc.capture.mq.options.host="$REDIS_HOST" \
    --cdc.capture.mq.options.port="$REDIS_PORT" \
    --cdc.capture.mq.options.key-prefix="$(phase_prefix "$phase")" \
    --cdc.capture.offset-options.path="$WORK/offset-p$phase.json" \
    "--cdc.capture.mysql.include-databases=$(filter_value "$include_databases")" \
    "$@" \
    > "$WORK/capture-p$phase.log" 2>&1 &
  CAPTURE_PID=$!
  PIDS+=("$CAPTURE_PID")
}

# Stops the capture of a phase.
stop_capture() {
  if [ -n "$CAPTURE_PID" ]; then
    kill "$CAPTURE_PID" 2>/dev/null || true
    wait "$CAPTURE_PID" 2>/dev/null || true
    CAPTURE_PID=""
  fi
  wait_port_free "$CAPTURE_PORT" 30 || true
}

# Starts the landing of a phase: start_sink <phase> <the database of the destination>
start_sink() {
  local phase="$1" dest="$2"
  if ! wait_port_free "$SINK_PORT" "$PORT_TIMEOUT"; then
    echo "the port $SINK_PORT is busy, another process is listening on it" >&2
    exit 1
  fi
  CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_SINK" "$SINK_LAUNCHER" \
    --server.port="$SINK_PORT" \
    --cdc.sink.mq.type=redis \
    --cdc.sink.mq.options.host="$REDIS_HOST" \
    --cdc.sink.mq.options.port="$REDIS_PORT" \
    --cdc.sink.mq.options.key-prefix="$(phase_prefix "$phase")" \
    --cdc.sink.mq.group-id="$(phase_prefix "$phase")" \
    --cdc.sink.mq.topic-pattern="^flink\\..*" \
    --cdc.sink.sink.type=jdbc \
    "--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$URL_DB?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8" \
    --cdc.sink.sink.options.username="$MYSQL_ROOT_USER" \
    --cdc.sink.sink.options.password="$MYSQL_ROOT_PASSWORD" \
    --cdc.sink.sink.options.schema="$dest" \
    --cdc.sink.sink.dead-letter-dir="$WORK/dead-letter" \
    > "$WORK/sink-p$phase.log" 2>&1 &
  SINK_PID=$!
  PIDS+=("$SINK_PID")
}

# Stops the landing of a phase.
stop_sink() {
  if [ -n "$SINK_PID" ]; then
    kill "$SINK_PID" 2>/dev/null || true
    wait "$SINK_PID" 2>/dev/null || true
    SINK_PID=""
  fi
  wait_port_free "$SINK_PORT" 30 || true
}

# ---------------------------------------------------------------------------
# the checks
# ---------------------------------------------------------------------------

# The topic of a table: topic <db> <table>
topic() {
  printf 'flink.%s.%s' "$1" "$2"
}

# The value of the option of a filter of the capture: the filters are lists, and a value is read
# as a list only when it holds a comma: a value that names a table (db.table) and that holds no
# comma is therefore given a trailing comma (the empty element it creates is dropped).
filter_value() {
  if [ -z "$1" ]; then
    printf ''
  else
    case "$1" in
      *,*) printf '%s' "$1" ;;
      *) printf '%s,' "$1" ;;
    esac
  fi
}

# Checks that the queue holds the messages of a stream: check_published <phase> <topic> <text>
check_published() {
  local phase="$1" name="$2" text="$3"
  local n
  n=$(stream_len "$(phase_prefix "$phase")" "$name")
  if [ "$n" -gt 0 ]; then
    pass "$text" "the stream $name holds $n entries"
  else
    fail "$text" "the stream $name is empty"
  fi
}

# Checks that the queue holds no message of a stream: check_not_published <phase> <topic> <text>
check_not_published() {
  local phase="$1" name="$2" text="$3"
  local n
  n=$(stream_len "$(phase_prefix "$phase")" "$name")
  if [ "$n" -eq 0 ]; then
    pass "$text" "the stream $name does not exist"
  else
    fail "$text" "the stream $name holds $n entries"
  fi
}

# Checks that the DDL of a stream carries a statement: check_ddl <phase> <topic> <pattern> <text>
check_ddl() {
  local phase="$1" name="$2" pattern="$3" text="$4"
  local ddls
  ddls=$(stream_ddls "$(phase_prefix "$phase")" "$name")
  if printf '%s\n' "$ddls" | grep -qi -- "$pattern"; then
    pass "$text" "the stream $name carries the DDL"
  else
    fail "$text" "the stream $name carries no DDL that matches $pattern"
  fi
}

# Checks that the DDL of a stream carries no statement: check_no_ddl <phase> <topic> <pattern> <text>
check_no_ddl() {
  local phase="$1" name="$2" pattern="$3" text="$4"
  local ddls
  ddls=$(stream_ddls "$(phase_prefix "$phase")" "$name")
  if printf '%s\n' "$ddls" | grep -qi -- "$pattern"; then
    fail "$text" "the stream $name carries a DDL that matches $pattern"
  else
    pass "$text" "the stream $name carries no DDL that matches $pattern"
  fi
}

# The number of the rows of a table of a destination that carry an id:
# landed_rows <database> <table> <id>
landed_rows() {
  local n
  n=$(mysql_root -N -B "$1" -e "SELECT COUNT(*) FROM $2 WHERE id = $3;" 2>/dev/null | tr -d '\r') || n=0
  case "$n" in
    '' | *[!0-9]*) n=0 ;;
  esac
  printf '%s' "$n"
}

# Checks that a row of the destination is there: check_landed <database> <table> <id> <text>
check_landed() {
  local db="$1" table="$2" id="$3" text="$4"
  local n
  n=$(landed_rows "$db" "$table" "$id")
  if [ "$n" = "1" ]; then
    pass "$text" "the row $id is in $db.$table"
  else
    fail "$text" "the row $id is not in $db.$table"
  fi
}

# Checks that a row of the destination is not there: check_not_landed <database> <table> <id> <text>
check_not_landed() {
  local db="$1" table="$2" id="$3" text="$4"
  local n
  n=$(landed_rows "$db" "$table" "$id")
  if [ "$n" = "0" ]; then
    pass "$text" "the row $id is not in $db.$table"
  else
    fail "$text" "the row $id is in $db.$table"
  fi
}

# Writes the changes of a phase: write_changes <phase> <the sql>
write_changes() {
  local phase="$1" sql="$2"
  if ! mysql_root -e "$sql" > "$WORK/write-p$phase.log" 2>&1; then
    fail "the changes of the phase $phase could not be written" \
         "$(tail -3 "$WORK/write-p$phase.log" 2>/dev/null | tr '\n' ' ')"
    return 0
  fi
  return 0
}

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_SINK"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR" "$JDBC_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
# The implementation of the message queue and the landing are add-on jars: they go into the lib/
# directory of every process.
cp "$MQ_JAR" "$LIB_CAPTURE/"
cp "$MQ_JAR" "$LIB_SINK/"
cp "$JDBC_JAR" "$LIB_SINK/"
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source
# ---------------------------------------------------------------------------
log "the source"
# The source has to send the whole row: a row that is not whole cannot be landed.
ROW_IMAGE=$(mysql_root -N -B -e "SELECT @@binlog_row_image;" 2>/dev/null | tr -d '\r')
FORMAT=$(mysql_root -N -B -e "SELECT @@binlog_format;" 2>/dev/null | tr -d '\r')
if [ "$ROW_IMAGE" != "FULL" ] || [ "$FORMAT" != "ROW" ]; then
  echo "the source does not send the whole row (binlog_row_image=$ROW_IMAGE, binlog_format=$FORMAT)" >&2
  exit 1
fi
info "the source is a MySQL $(mysql_root -N -B -e 'SELECT VERSION();' 2>/dev/null | tr -d '\r')"

mysql_root -e "
  DROP DATABASE IF EXISTS $DB_MAIN;
  DROP DATABASE IF EXISTS $DB_SECOND;
  DROP DATABASE IF EXISTS $DB_THIRD;
  DROP DATABASE IF EXISTS $DB_DDL;
  DROP DATABASE IF EXISTS $URL_DB;
  DROP DATABASE IF EXISTS ${DEST_PREFIX}1;
  DROP DATABASE IF EXISTS ${DEST_PREFIX}2;
  DROP DATABASE IF EXISTS ${DEST_PREFIX}3;
  DROP DATABASE IF EXISTS ${DEST_PREFIX}4;
  DROP DATABASE IF EXISTS ${DEST_PREFIX}5;
  CREATE DATABASE $DB_MAIN;
  CREATE DATABASE $DB_SECOND;
  CREATE DATABASE $DB_THIRD;
  CREATE DATABASE $URL_DB;
  CREATE TABLE $DB_MAIN.$TABLE_ONE (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;
  CREATE TABLE $DB_MAIN.$TABLE_TWO (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;
  CREATE TABLE $DB_SECOND.$TABLE_ONE (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;
  CREATE TABLE $DB_SECOND.$TABLE_TWO (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;
  CREATE TABLE $DB_THIRD.$TABLE_ONE (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;
  CREATE TABLE $DB_THIRD.$TABLE_TWO (id INT NOT NULL PRIMARY KEY, v VARCHAR(32) NULL) ENGINE=InnoDB;"
info "the databases $DB_MAIN, $DB_SECOND and $DB_THIRD hold the tables $TABLE_ONE and $TABLE_TWO"

# ---------------------------------------------------------------------------
# 2. the phase 1: include-databases
# ---------------------------------------------------------------------------
log "the phase 1: include-databases=$DB_MAIN"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 1)"
start_capture 1 "$DB_MAIN"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 1 is ready and connected"
else
  fail "the capture of the phase 1 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p1.log"
  tail -20 "$WORK/capture-p1.log" >&2 || true
  exit 1
fi

# The change that is not published comes first: the change that comes after it has to be published
# all the same (the position is not blocked by what is filtered).
write_changes 1 "INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (101, 'excluded');"
write_changes 1 "
  INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (102, 'one');
  INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (103, 'two');"

if wait_for_stream "$(phase_prefix 1)" "$(topic "$DB_MAIN" "$TABLE_ONE")" "$PUBLISH_TIMEOUT" \
   && wait_for_stream "$(phase_prefix 1)" "$(topic "$DB_MAIN" "$TABLE_TWO")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the rows of the database that is included"
else
  fail "the capture does not publish the rows of the database that is included" \
       "the streams of the tables of $DB_MAIN are empty"
fi
sleep "$SETTLE"

check_published 1 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "include-databases: the rows of $DB_MAIN.$TABLE_ONE are published"
check_published 1 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "include-databases: the rows of $DB_MAIN.$TABLE_TWO are published"
check_not_published 1 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "include-databases: the rows of $DB_SECOND.$TABLE_ONE produce no message at all"
check_published 1 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "include-databases: the excluded change does not block the position"

record_process 1 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

log "the landing of the phase 1"
start_sink 1 "$(phase_dest 1)"
if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the landing of the phase 1 is ready"
else
  fail "the landing of the phase 1 is not ready" "the log of the landing is in $WORK/sink-p1.log"
  tail -20 "$WORK/sink-p1.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if [ "$(landed_rows "$(phase_dest 1)" "$TABLE_ONE" 102)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 1)" "$TABLE_TWO" 103)" = "1" ]; then
    break
  fi
  sleep 1
done

check_landed "$(phase_dest 1)" "$TABLE_ONE" 102 \
  "include-databases: the row of $DB_MAIN.$TABLE_ONE lands in the destination"
check_landed "$(phase_dest 1)" "$TABLE_TWO" 103 \
  "include-databases: the row of $DB_MAIN.$TABLE_TWO lands in the destination"
check_not_landed "$(phase_dest 1)" "$TABLE_ONE" 101 \
  "include-databases: the row of $DB_SECOND.$TABLE_ONE does not land in the destination"

record_process 1 landing "$(json_get "localhost:$SINK_PORT/status" counters.handled)" handled
stop_sink

# ---------------------------------------------------------------------------
# 3. the phase 2: include-tables
# ---------------------------------------------------------------------------
log "the phase 2: include-tables=$DB_MAIN.$TABLE_ONE"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 2)"
start_capture 2 "" "--cdc.capture.mysql.include-tables=$(filter_value "$DB_MAIN.$TABLE_ONE")"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 2 is ready and connected"
else
  fail "the capture of the phase 2 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p2.log"
  tail -20 "$WORK/capture-p2.log" >&2 || true
  exit 1
fi

# The changes that are not published come first, the rows and the DDL of the table that is included
# come after them.
write_changes 2 "
  INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (201, 'excluded');
  INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (202, 'excluded');"
write_changes 2 "USE $DB_MAIN; CREATE TABLE t_three (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;"
write_changes 2 "USE $DB_MAIN; CREATE INDEX idx_p2 ON $TABLE_TWO (id);"
write_changes 2 "USE $DB_MAIN; CREATE INDEX idx_p2b ON $TABLE_ONE (id);"
write_changes 2 "INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (203, 'one');"

if wait_for_stream "$(phase_prefix 2)" "$(topic "$DB_MAIN" "$TABLE_ONE")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the rows of the table that is included"
else
  fail "the capture does not publish the rows of the table that is included" \
       "the stream of $DB_MAIN.$TABLE_ONE is empty"
fi
sleep "$SETTLE"

check_published 2 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "include-tables: the rows of $DB_MAIN.$TABLE_ONE are published"
check_ddl 2 "$(topic "$DB_MAIN" "$TABLE_ONE")" "create index idx_p2b" \
  "include-tables: the DDL of the table that is included is published"
check_not_published 2 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "include-tables: the rows of $DB_MAIN.$TABLE_TWO produce no message at all"
check_no_ddl 2 "$(topic "$DB_MAIN" "$TABLE_TWO")" "create index idx_p2" \
  "include-tables: the DDL of the table that is not included is not published"
check_not_published 2 "$(topic "$DB_MAIN" "t_three")" \
  "include-tables: the DDL of a table that is not in the list is not published"
check_not_published 2 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "include-tables: the rows of a table of another database produce no message at all"
check_published 2 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "include-tables: the excluded changes do not block the position"

record_process 2 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

log "the landing of the phase 2"
start_sink 2 "$(phase_dest 2)"
if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the landing of the phase 2 is ready"
else
  fail "the landing of the phase 2 is not ready" "the log of the landing is in $WORK/sink-p2.log"
  tail -20 "$WORK/sink-p2.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if [ "$(landed_rows "$(phase_dest 2)" "$TABLE_ONE" 203)" = "1" ]; then
    break
  fi
  sleep 1
done

check_landed "$(phase_dest 2)" "$TABLE_ONE" 203 \
  "include-tables: the row of $DB_MAIN.$TABLE_ONE lands in the destination"
check_not_landed "$(phase_dest 2)" "$TABLE_ONE" 202 \
  "include-tables: the row of $DB_SECOND.$TABLE_ONE does not land in the destination"
check_not_landed "$(phase_dest 2)" "$TABLE_TWO" 201 \
  "include-tables: the row of $DB_MAIN.$TABLE_TWO does not land in the destination"

record_process 2 landing "$(json_get "localhost:$SINK_PORT/status" counters.handled)" handled
stop_sink

# ---------------------------------------------------------------------------
# 4. the phase 3: exclude-databases
# ---------------------------------------------------------------------------
log "the phase 3: exclude-databases=$DB_SECOND"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 3)"
start_capture 3 "" "--cdc.capture.mysql.exclude-databases=$(filter_value "$DB_SECOND")"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 3 is ready and connected"
else
  fail "the capture of the phase 3 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p3.log"
  tail -20 "$WORK/capture-p3.log" >&2 || true
  exit 1
fi

write_changes 3 "INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (301, 'excluded');"
write_changes 3 "
  INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (302, 'one');
  INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (303, 'two');
  INSERT INTO $DB_THIRD.$TABLE_ONE(id, v) VALUES (304, 'three');
  INSERT INTO $DB_THIRD.$TABLE_TWO(id, v) VALUES (305, 'four');"

if wait_for_stream "$(phase_prefix 3)" "$(topic "$DB_THIRD" "$TABLE_ONE")" "$PUBLISH_TIMEOUT" \
   && wait_for_stream "$(phase_prefix 3)" "$(topic "$DB_THIRD" "$TABLE_TWO")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the rows of the databases that are not excluded"
else
  fail "the capture does not publish the rows of the databases that are not excluded" \
       "the streams of the tables of $DB_THIRD are empty"
fi
sleep "$SETTLE"

check_published 3 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "exclude-databases: the rows of $DB_MAIN.$TABLE_ONE are published"
check_published 3 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "exclude-databases: the rows of $DB_MAIN.$TABLE_TWO are published"
check_published 3 "$(topic "$DB_THIRD" "$TABLE_ONE")" \
  "exclude-databases: the rows of $DB_THIRD.$TABLE_ONE are published"
check_published 3 "$(topic "$DB_THIRD" "$TABLE_TWO")" \
  "exclude-databases: the rows of $DB_THIRD.$TABLE_TWO are published"
check_not_published 3 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "exclude-databases: the rows of $DB_SECOND.$TABLE_ONE produce no message at all"
check_published 3 "$(topic "$DB_THIRD" "$TABLE_ONE")" \
  "exclude-databases: the excluded change does not block the position"

record_process 3 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

log "the landing of the phase 3"
start_sink 3 "$(phase_dest 3)"
if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the landing of the phase 3 is ready"
else
  fail "the landing of the phase 3 is not ready" "the log of the landing is in $WORK/sink-p3.log"
  tail -20 "$WORK/sink-p3.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if [ "$(landed_rows "$(phase_dest 3)" "$TABLE_ONE" 302)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 3)" "$TABLE_ONE" 304)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 3)" "$TABLE_TWO" 303)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 3)" "$TABLE_TWO" 305)" = "1" ]; then
    break
  fi
  sleep 1
done

check_landed "$(phase_dest 3)" "$TABLE_ONE" 302 \
  "exclude-databases: the row of $DB_MAIN.$TABLE_ONE lands in the destination"
check_landed "$(phase_dest 3)" "$TABLE_ONE" 304 \
  "exclude-databases: the row of $DB_THIRD.$TABLE_ONE lands in the destination"
check_landed "$(phase_dest 3)" "$TABLE_TWO" 303 \
  "exclude-databases: the row of $DB_MAIN.$TABLE_TWO lands in the destination"
check_landed "$(phase_dest 3)" "$TABLE_TWO" 305 \
  "exclude-databases: the row of $DB_THIRD.$TABLE_TWO lands in the destination"
check_not_landed "$(phase_dest 3)" "$TABLE_ONE" 301 \
  "exclude-databases: the row of $DB_SECOND.$TABLE_ONE does not land in the destination"

record_process 3 landing "$(json_get "localhost:$SINK_PORT/status" counters.handled)" handled
stop_sink

# ---------------------------------------------------------------------------
# 5. the phase 4: exclude-tables
# ---------------------------------------------------------------------------
log "the phase 4: exclude-tables=$DB_MAIN.$TABLE_TWO"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 4)"
start_capture 4 "" "--cdc.capture.mysql.exclude-tables=$(filter_value "$DB_MAIN.$TABLE_TWO")"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 4 is ready and connected"
else
  fail "the capture of the phase 4 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p4.log"
  tail -20 "$WORK/capture-p4.log" >&2 || true
  exit 1
fi

write_changes 4 "INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (401, 'excluded');"
write_changes 4 "
  INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (402, 'one');
  INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (403, 'two');"

if wait_for_stream "$(phase_prefix 4)" "$(topic "$DB_SECOND" "$TABLE_ONE")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the rows of the tables that are not excluded"
else
  fail "the capture does not publish the rows of the tables that are not excluded" \
       "the stream of $DB_SECOND.$TABLE_ONE is empty"
fi
sleep "$SETTLE"

check_published 4 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "exclude-tables: the rows of $DB_MAIN.$TABLE_ONE are published"
check_published 4 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "exclude-tables: the rows of $DB_SECOND.$TABLE_ONE are published"
check_not_published 4 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "exclude-tables: the rows of $DB_MAIN.$TABLE_TWO produce no message at all"
check_published 4 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "exclude-tables: the excluded change does not block the position"

record_process 4 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

log "the landing of the phase 4"
start_sink 4 "$(phase_dest 4)"
if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the landing of the phase 4 is ready"
else
  fail "the landing of the phase 4 is not ready" "the log of the landing is in $WORK/sink-p4.log"
  tail -20 "$WORK/sink-p4.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if [ "$(landed_rows "$(phase_dest 4)" "$TABLE_ONE" 402)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 4)" "$TABLE_ONE" 403)" = "1" ]; then
    break
  fi
  sleep 1
done

check_landed "$(phase_dest 4)" "$TABLE_ONE" 402 \
  "exclude-tables: the row of $DB_MAIN.$TABLE_ONE lands in the destination"
check_landed "$(phase_dest 4)" "$TABLE_ONE" 403 \
  "exclude-tables: the row of $DB_SECOND.$TABLE_ONE lands in the destination"
check_not_landed "$(phase_dest 4)" "$TABLE_TWO" 401 \
  "exclude-tables: the row of $DB_MAIN.$TABLE_TWO does not land in the destination"

record_process 4 landing "$(json_get "localhost:$SINK_PORT/status" counters.handled)" handled
stop_sink

# ---------------------------------------------------------------------------
# 6. the phase 5: the tables of one database that change in parallel
# ---------------------------------------------------------------------------
log "the phase 5: the changes of the tables of one database in the same transaction"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 5)"
start_capture 5 "$DB_MAIN"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 5 is ready and connected"
else
  fail "the capture of the phase 5 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p5.log"
  tail -20 "$WORK/capture-p5.log" >&2 || true
  exit 1
fi

write_changes 5 "INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (501, 'excluded');"
write_changes 5 "
  START TRANSACTION;
  INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (502, 'one');
  INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (503, 'two');
  COMMIT;"

if wait_for_stream "$(phase_prefix 5)" "$(topic "$DB_MAIN" "$TABLE_ONE")" "$PUBLISH_TIMEOUT" \
   && wait_for_stream "$(phase_prefix 5)" "$(topic "$DB_MAIN" "$TABLE_TWO")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the changes of the two tables of the transaction"
else
  fail "the capture does not publish the changes of the two tables of the transaction" \
       "the streams of the tables of $DB_MAIN are empty"
fi
sleep "$SETTLE"

check_published 5 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the changes in parallel: the rows of $DB_MAIN.$TABLE_ONE are published"
check_published 5 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "the changes in parallel: the rows of $DB_MAIN.$TABLE_TWO are published"
check_not_published 5 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "the changes in parallel: the rows of an excluded table produce no message at all"
check_published 5 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the changes in parallel: the excluded change does not block the position"

record_process 5 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

log "the landing of the phase 5"
start_sink 5 "$(phase_dest 5)"
if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the landing of the phase 5 is ready"
else
  fail "the landing of the phase 5 is not ready" "the log of the landing is in $WORK/sink-p5.log"
  tail -20 "$WORK/sink-p5.log" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if [ "$(landed_rows "$(phase_dest 5)" "$TABLE_ONE" 502)" = "1" ] \
     && [ "$(landed_rows "$(phase_dest 5)" "$TABLE_TWO" 503)" = "1" ]; then
    break
  fi
  sleep 1
done

check_landed "$(phase_dest 5)" "$TABLE_ONE" 502 \
  "the changes in parallel: the row of $DB_MAIN.$TABLE_ONE lands in the destination"
check_landed "$(phase_dest 5)" "$TABLE_TWO" 503 \
  "the changes in parallel: the row of $DB_MAIN.$TABLE_TWO lands in the destination"
check_not_landed "$(phase_dest 5)" "$TABLE_ONE" 501 \
  "the changes in parallel: the row of an excluded table does not land in the destination"

record_process 5 landing "$(json_get "localhost:$SINK_PORT/status" counters.handled)" handled
stop_sink

# ---------------------------------------------------------------------------
# 7. the phase 6: the DDL of the database that is included
# ---------------------------------------------------------------------------
log "the phase 6: the DDL, with include-databases=$DB_MAIN"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 6)"
start_capture 6 "$DB_MAIN"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 6 is ready and connected"
else
  fail "the capture of the phase 6 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p6.log"
  tail -20 "$WORK/capture-p6.log" >&2 || true
  exit 1
fi

# The DDL of a database that is not included comes first, then the DDL of the database that is
# included and the DDL of the tables, and the row of the end is the proof that the capture read
# everything that came before.
write_changes 6 "CREATE DATABASE $DB_DDL;"
write_changes 6 "DROP TABLE IF EXISTS $DB_MAIN.t_three;"
write_changes 6 "USE $DB_MAIN; CREATE TABLE t_three (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;"
write_changes 6 "USE $DB_MAIN; CREATE INDEX idx_p6 ON $TABLE_ONE (id);"
write_changes 6 "INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (601, 'sentinel');"

if wait_for_stream "$(phase_prefix 6)" "$(topic "$DB_MAIN" "$TABLE_ONE")" "$PUBLISH_TIMEOUT" \
   && wait_for_stream "$(phase_prefix 6)" "$(topic "$DB_MAIN" "t_three")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the DDL of the database that is included"
else
  fail "the capture does not publish the DDL of the database that is included" \
       "the streams of the DDL are empty"
fi
sleep "$SETTLE"

check_ddl 6 "$(topic "$DB_MAIN" "t_three")" "create table t_three" \
  "the DDL: the CREATE TABLE of a table of the included database is published"
check_ddl 6 "$(topic "$DB_MAIN" "$TABLE_ONE")" "create index idx_p6" \
  "the DDL: the CREATE INDEX of a table of the included database is published"
check_not_published 6 "$(topic "$DB_DDL" "ddl")" \
  "the DDL: the CREATE DATABASE of a database that is not included is not published"
check_published 6 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the DDL: the DDL that is not published does not block the position"

record_process 6 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

# ---------------------------------------------------------------------------
# 8. the phase 7: the DDL of a database that is included as well
# ---------------------------------------------------------------------------
log "the phase 7: the DDL, with include-databases=$DB_MAIN,$DB_DDL"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 7)"
start_capture 7 "$DB_MAIN,$DB_DDL"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 7 is ready and connected"
else
  fail "the capture of the phase 7 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p7.log"
  tail -20 "$WORK/capture-p7.log" >&2 || true
  exit 1
fi

# The database was created in the phase 6: it is dropped and created again, so that the DDL of its
# creation is written after the capture of this phase started.
write_changes 7 "
  DROP DATABASE $DB_DDL;
  CREATE DATABASE $DB_DDL;"
write_changes 7 "INSERT INTO $DB_MAIN.$TABLE_ONE(id, v) VALUES (701, 'sentinel');"

if wait_for_stream "$(phase_prefix 7)" "$(topic "$DB_DDL" "ddl")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the DDL of the database that is included"
else
  fail "the capture does not publish the DDL of the database that is included" \
       "the stream $(topic "$DB_DDL" "ddl") is empty"
fi
sleep "$SETTLE"

check_ddl 7 "$(topic "$DB_DDL" "ddl")" "create database $DB_DDL" \
  "the DDL: the CREATE DATABASE of a database that is included is published"
check_published 7 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the DDL: the change that comes after the DDL is published"

record_process 7 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

# ---------------------------------------------------------------------------
# 9. the phase 8: the DDL of a database that is not included
# ---------------------------------------------------------------------------
log "the phase 8: the DDL, with include-databases=$DB_SECOND"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 8)"
start_capture 8 "$DB_SECOND"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 8 is ready and connected"
else
  fail "the capture of the phase 8 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p8.log"
  tail -20 "$WORK/capture-p8.log" >&2 || true
  exit 1
fi

# The DDL is written in a session whose database is the one that is not included: the database of
# the statement is the one of the session.
write_changes 8 "USE $DB_MAIN; CREATE TABLE t_four (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;"
write_changes 8 "USE $DB_MAIN; CREATE INDEX idx_p8 ON $TABLE_ONE (id);"
write_changes 8 "INSERT INTO $DB_SECOND.$TABLE_ONE(id, v) VALUES (801, 'sentinel');"

if wait_for_stream "$(phase_prefix 8)" "$(topic "$DB_SECOND" "$TABLE_ONE")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the rows of the database that is included"
else
  fail "the capture does not publish the rows of the database that is included" \
       "the stream of $DB_SECOND.$TABLE_ONE is empty"
fi
sleep "$SETTLE"

check_not_published 8 "$(topic "$DB_MAIN" "t_four")" \
  "the DDL: the CREATE TABLE of a database that is not included is not published"
check_not_published 8 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the DDL: the CREATE INDEX of a database that is not included is not published"
check_published 8 "$(topic "$DB_SECOND" "$TABLE_ONE")" \
  "the DDL: the DDL that is not published does not block the position"

record_process 8 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

# ---------------------------------------------------------------------------
# 10. the phase 9: the DDL of a table that is not included
# ---------------------------------------------------------------------------
log "the phase 9: the DDL, with include-tables=$DB_MAIN.$TABLE_TWO"
# The queue of the phase is empty: the messages of a previous run must not be
# taken for the messages of this one.
drop_queue "$(phase_prefix 9)"
start_capture 9 "" "--cdc.capture.mysql.include-tables=$(filter_value "$DB_MAIN.$TABLE_TWO")"
if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT" && wait_for_connected "$CAPTURE_PORT" "$CONNECT_TIMEOUT"; then
  pass "the capture of the phase 9 is ready and connected"
else
  fail "the capture of the phase 9 is not ready and connected" \
       "the log of the capture is in $WORK/capture-p9.log"
  tail -20 "$WORK/capture-p9.log" >&2 || true
  exit 1
fi

write_changes 9 "USE $DB_MAIN; CREATE INDEX idx_p9 ON $TABLE_ONE (id);"
write_changes 9 "USE $DB_MAIN; CREATE INDEX idx_p9b ON $TABLE_TWO (id);"
write_changes 9 "USE $DB_MAIN; CREATE TABLE t_five (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;"
write_changes 9 "INSERT INTO $DB_MAIN.$TABLE_TWO(id, v) VALUES (901, 'sentinel');"

if wait_for_stream "$(phase_prefix 9)" "$(topic "$DB_MAIN" "$TABLE_TWO")" "$PUBLISH_TIMEOUT"; then
  pass "the capture publishes the changes of the table that is included"
else
  fail "the capture does not publish the changes of the table that is included" \
       "the stream of $DB_MAIN.$TABLE_TWO is empty"
fi
sleep "$SETTLE"

check_not_published 9 "$(topic "$DB_MAIN" "$TABLE_ONE")" \
  "the DDL: the CREATE INDEX of a table that is not in the list is not published"
check_ddl 9 "$(topic "$DB_MAIN" "$TABLE_TWO")" "create index idx_p9b" \
  "the DDL: the CREATE INDEX of a table that is in the list is published"
check_not_published 9 "$(topic "$DB_MAIN" "t_five")" \
  "the DDL: the CREATE TABLE of a table that is not in the list is not published"
check_published 9 "$(topic "$DB_MAIN" "$TABLE_TWO")" \
  "the DDL: the DDL that is not published does not block the position"

record_process 9 capture connected "$(json_get "localhost:$CAPTURE_PORT/status" published)" published
stop_capture

# ---------------------------------------------------------------------------
# 11. the tables of the destinations
# ---------------------------------------------------------------------------
log "the tables of the destinations"
for phase in 1 2 3 4 5; do
  dest=$(phase_dest "$phase")
  tables=$(mysql_root -N -B -e \
    "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '$dest' ORDER BY TABLE_NAME;" \
    2>/dev/null | tr -d '\r' || true)
  if [ -z "$tables" ]; then
    DESTINATIONS+=("$phase|$dest|-|0")
    continue
  fi
  while IFS= read -r table; do
    [ -n "$table" ] || continue
    count=$(mysql_root -N -B "$dest" -e "SELECT COUNT(*) FROM $table;" 2>/dev/null | tr -d '\r' || echo 0)
    DESTINATIONS+=("$phase|$dest|$table|${count:-0}")
  done <<< "$tables"
done
for line in "${DESTINATIONS[@]:-}"; do
  info "$line"
done

# ---------------------------------------------------------------------------
# 12. the report
# ---------------------------------------------------------------------------
{
  echo "### The end-to-end verification of the filtering of the capture"
  echo
  echo "The capture is started once per phase with the filters of the phase, the rows of the"
  echo "source are written and the queue is checked: the tables that are filtered produce no"
  echo "message at all, and the DDL goes through the filters as well."
  echo
  echo "| the check | the verdict |"
  echo "| --- | --- |"
  for check in ${CHECKS[@]:+"${CHECKS[@]}"}; do
    verdict="${check%%|*}"
    text="${check#*|}"
    # the pipe of the text would break the table of the report
    text="${text//|/\\|}"
    case "$verdict" in
      PASS) echo "| $text | ok |" ;;
      *) echo "| $text | **failed** |" ;;
    esac
  done
  echo
  echo "#### The state of the processes"
  echo
  echo "| the phase | the process | the state | the messages |"
  echo "| --- | --- | --- | --- |"
  for line in ${PROCESSES[@]:+"${PROCESSES[@]}"}; do
    phase="${line%%|*}"
    rest="${line#*|}"
    process="${rest%%|*}"
    rest="${rest#*|}"
    state="${rest%%|*}"
    count="${rest##*|}"
    echo "| $phase | $process | $state | $count |"
  done
  echo
  echo "#### The tables of the destinations"
  echo
  echo "| the phase | the database | the table | the rows |"
  echo "| --- | --- | --- | --- |"
  for line in ${DESTINATIONS[@]:+"${DESTINATIONS[@]}"}; do
    phase="${line%%|*}"
    rest="${line#*|}"
    dest="${rest%%|*}"
    rest="${rest#*|}"
    table="${rest%%|*}"
    count="${rest##*|}"
    echo "| $phase | $dest | $table | $count |"
  done
} > "$WORK/report.md"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  cat "$WORK/report.md" >> "$GITHUB_STEP_SUMMARY"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the filtering passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the filtering FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
