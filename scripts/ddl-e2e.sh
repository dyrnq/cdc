#!/usr/bin/env bash
#
# The end-to-end verification of the semantics of the DDL.
#
#   ./scripts/ddl-e2e.sh
#
# What it verifies:
#   1. the values of an ENUM and of a SET that hold a control character are published and landed
#      with their bytes: the candidate values are read from the metadata of the source, and the
#      escapes of MySQL (\n, \r, \0, \\) have to be decoded the way MySQL writes them;
#   2. a DDL that names no table (CREATE USER, CREATE VIEW, CREATE TRIGGER, CREATE FUNCTION,
#      CREATE PROCEDURE, CREATE EVENT) is not published: it does not change the structure of a
#      table, and the destination must never execute it;
#   3. a DDL that names no table is not applied by the sink either, even when an older capture
#      publishes it;
#   4. a RENAME TABLE that names several tables renames all of them in the destination: every name
#      of the statement is rewritten with the mapping of the destination, and the rows of the
#      renamed tables land in the new tables;
#   5. the schema of a table that takes the name of another one is read again: the schema cache
#      of every table of a rename is invalidated, the old names and the new ones;
#   6. the schema of two tables that are asked at the same time is never mixed: the connection of
#      the metadata is used by one thread at a time.
#
# The script needs the schemas of the tables to be read at the same time by many threads: the
# requests are fired at the same instant by a helper (scripts/schema-stress.py), and the cache of
# the schemas is emptied before every round.
#
# The candidate values of an ENUM and of a SET are read from the COLUMN_TYPE of the metadata of the
# source, where MySQL writes the control characters of a candidate as the escapes of a string
# literal. The escapes were read as a backslash and the character that follows it, so a candidate
# that held a newline became "line1nline2" instead of "line1<LF>line2": the value that was
# published and the value that was landed were not the value of the source, and nothing said so.
#
# A DDL that names no table was published as a DDL of the database, and the sink applied it to the
# destination as it was: a CREATE USER of the source created a user of the destination. Such a
# statement is not published any more, and the sink does not apply it either (the capture and the
# sink can be of different versions).
#
# A RENAME TABLE may name several tables at a time (RENAME TABLE a TO b, c TO d). Only the first
# one was read: the schema cache of the other tables was not invalidated, so the rows of a renamed
# table were decoded against the columns of another table, and the sink rewrote the first name of
# the statement only, so the destination renamed a table that was not there.
#
# The schema of a table is read with a connection that the binlog thread and the threads of the
# management endpoints share. A connection that is used by two threads at the same time mixes the
# two statements up, so the answer of the endpoint could hold the columns of another table.
#
# The source does not send the names of the columns of the rows: the capture compares the schema
# it reads with the columns of the binlog, and the names of the columns of the binlog would tell
# it that the schema it holds is not the one of the table. The schema cache of a name that a
# rename gave to another table has to be invalidated by the capture itself, otherwise the rows of
# the new table are decoded against the columns of the old one.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379,
# the built capture, sink, cdc-sink-jdbc and cdc-mq-redis jars, the mysql client, curl and
# python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source and the destination (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-ddl-e2e)
#   CAPTURE_PORT                   the port of the capture (default 8145)
#   SINK_PORT                      the port of the sink (default 8146)
#   DB                             the database of the source (default ddl)
#   DEST                           the database of the destination (default ddl_dest)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
# The implementation of the message queue is an add-on: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-ddl-e2e}
# The add-on jars: one directory per application, so that the classpath of the sink holds the
# landing and the implementation of the queue.
LIB_CAPTURE="$WORK/lib-capture"
LIB_SINK="$WORK/lib-sink"
# The dead letter of the sink: the changes that cannot be landed are written there
DEAD_LETTER="$WORK/dead-letter"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-ddl-e2e}

CAPTURE_PORT=${CAPTURE_PORT:-8145}
SINK_PORT=${SINK_PORT:-8146}

# The database of the source and the one of the destination
DB=${DB:-ddl}
DEST=${DEST:-ddl_dest}

# The prefix of the names of the tables of the destination: the destination has its own names for
# the tables of the source, so a rename has to rewrite every name it holds, the old ones and the
# new ones.
TPREFIX=${TPREFIX:-pre_}

# The group of the sink of the test
GROUP=${GROUP:-cdc-ddl-e2e}

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() {
  printf '\033[1;32m  PASS\033[0m %s\n' "$1"
  if [ -n "${2:-}" ]; then
    printf '         %s\n' "$2"
  fi
}
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  if [ -n "${2:-}" ]; then
    printf '         %s\n' "$2"
  fi
  FAILED=1
}

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  # the users of the test are dropped: they are global objects, and the test does not leave
  # anything behind
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    -e "DROP USER IF EXISTS 'u_ddl_manual'@'%'; DROP USER IF EXISTS 'u_ddl_src'@'%';" >/dev/null 2>&1 || true
  # the metadata of the rows is turned on again: the other tests need it
  set_row_metadata FULL
}
trap cleanup EXIT

# The metadata of the rows of the source: set_row_metadata <FULL|MINIMAL>
#
# The result is the exit code of the function: 0 when the source sends the metadata, 1 when the
# server knows the variable but did not accept the setting. A server that does not know the
# variable (a MySQL before 8.0) sends no metadata anyway.
set_row_metadata() {
  mysql_root -e "SET GLOBAL binlog_row_metadata='$1';" 2>/dev/null && return 0
  mysql_root -N -B -e "SHOW VARIABLES LIKE 'binlog_row_metadata';" 2>/dev/null | grep -q . && return 1
  return 0
}

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The first line of a query: mysql_value <query>
#
# The result is empty when the query fails (the table of the destination does not exist yet, for
# instance): the check that uses it reports the failure, and the run goes on.
mysql_value() {
  mysql_root -N -B -e "$1" 2>/dev/null | head -1 || true
}

# The lines of a query, joined with a comma: mysql_values <query>
mysql_values() {
  mysql_root -N -B -e "$1" 2>/dev/null | paste -sd, - || true
}

# The key of the stream of a table (the topic of the DDL of the database is "ddl").
stream_key() {
  printf '%sflink.%s.%s' "$REDIS_PREFIX" "$DB" "$1"
}

# The number of the entries of the stream of a table.
stream_len() {
  local len
  len=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" xlen 2>/dev/null | head -1 || true)
  printf '%s' "${len:-0}"
}

# Waits until the stream of a table holds at least the expected number of the entries:
# wait_for_len <table> <expected> <timeout>
wait_for_len() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(stream_len "$1")" -ge "$2" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The body of every entry of the stream of a table.
stream_bodies() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" stream 2>/dev/null || true
}

# The names of the columns of the last row that the queue holds for a table, in alphabetical
# order: last_row_columns <table>
#
# The names are what the capture decoded: a row that was decoded against the schema of another
# table holds the columns of that other table.
last_row_columns() {
  stream_bodies "$1" | tail -1 | python3 -c '
import json, sys
raw = sys.stdin.read().strip()
if not raw:
    print("")
    sys.exit(0)
try:
    body = json.loads(raw)
except Exception:
    print("")
    sys.exit(0)
row = body.get("row", {}) or {}
print(",".join(sorted(row.keys())))
' 2>/dev/null || true
}

# Writes a message into the stream of a table: publish <table> <body> [name=value ...]
#
# The message is the one of the protocol of the capture: the body carries the change, the
# headers carry the table, the operation and the schema of the source.
publish() {
  local table="$1" body="$2"
  shift 2
  local args=(xadd --host "$REDIS_HOST" --port "$REDIS_PORT" --key "$(stream_key "$table")"
              --body "$body")
  local header
  for header in "$@"; do
    args+=(--header "$header")
  done
  python3 "$REDIS_SCRIPT" "${args[@]}" 2>/dev/null >/dev/null || true
}

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, e.g. counters.handled; an empty string when the endpoint is unreachable).
json_get() {
  { curl -s --max-time 5 "$1" 2>/dev/null || true; } | python3 -c '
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

# The number of the messages that the sink handled: handled_count
handled_count() {
  local count
  count=$(json_get "localhost:$SINK_PORT/status" counters.handled)
  [ -n "$count" ] || count=0
  echo "$count"
}

# The number of the changes that the sink could not land and wrote to the dead letter:
# skipped_count
skipped_count() {
  local count
  count=$(json_get "localhost:$SINK_PORT/status" counters.skipped)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Waits until a query of the destination answers the expected value:
# wait_for_dest <query> <expected> <timeout>
wait_for_dest() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(mysql_value "$1")" = "$2" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until the endpoint of a process answers 200 on /ready: wait_for_ready <port> <timeout>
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
mkdir -p "$LIB_CAPTURE" "$LIB_SINK" "$DEAD_LETTER"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$JDBC_JAR" "$MQ_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source and the destination
# ---------------------------------------------------------------------------
log "the source and the destination"
# The source has to send the whole row (the columns that did not change are not in the image of a
# row otherwise), and it must not send the names of its columns: the capture compares the schema
# it reads with the columns of the binlog, and the names would tell it that the schema it holds
# is not the one of the table.
enable_row_image || true
set_row_metadata MINIMAL || true
mysql_root -e "DROP DATABASE IF EXISTS $DB; CREATE DATABASE $DB;
                DROP DATABASE IF EXISTS $DEST; CREATE DATABASE $DEST;"
# The tables of the source. The heredoc is quoted, so the escapes of MySQL reach the server as
# they are written here.
mysql_root "$DB" <<'SQL'
-- The candidate values of the ENUM and of the SET hold the escapes of MySQL: a newline, a
-- carriage return, a NUL and a backslash.
CREATE TABLE t_enum (
  id INT NOT NULL PRIMARY KEY,
  e  ENUM('line1\nline2', 'carriage\rreturn', 'nul\0byte', 'back\\slash') NOT NULL,
  s  SET('set1\nset2', 'set3\0set4') NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The three tables of the rename: they have the same shape and different names of columns, so a
-- row that is decoded against the schema of another table is visible. The name of a table is
-- given to another one by the renames, so the schema cache of a name has to be invalidated.
CREATE TABLE t_rename_a (
  id     INT NOT NULL PRIMARY KEY,
  a_col VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_rename_b (
  id     INT NOT NULL PRIMARY KEY,
  b_col VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_rename_c (
  id     INT NOT NULL PRIMARY KEY,
  c_col VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The table of the rename that finds the table of its new name in the destination already: the
-- rows of the new name travel on the topic of the new name, so the sink may read them before it
-- reads the rename.
CREATE TABLE t_rename_race (
  id     INT NOT NULL PRIMARY KEY,
  r_col VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The tables of the schema that is asked at the same time: their columns are different, so an
-- answer that holds the columns of the other table is visible.
CREATE TABLE t_schema_a (
  id     INT NOT NULL PRIMARY KEY,
  a_one VARCHAR(16) NOT NULL,
  a_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_schema_b (
  id     INT NOT NULL PRIMARY KEY,
  b_one VARCHAR(16) NOT NULL,
  b_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_schema_c (
  id     INT NOT NULL PRIMARY KEY,
  c_one VARCHAR(16) NOT NULL,
  c_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_schema_d (
  id     INT NOT NULL PRIMARY KEY,
  d_one VARCHAR(16) NOT NULL,
  d_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_schema_e (
  id     INT NOT NULL PRIMARY KEY,
  e_one VARCHAR(16) NOT NULL,
  e_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE t_schema_f (
  id     INT NOT NULL PRIMARY KEY,
  f_one VARCHAR(16) NOT NULL,
  f_two VARCHAR(16) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
info "the tables of the source are ready"

# The keys of the previous run are removed: the length of the streams is checked.
for table in t_enum t_rename_a t_rename_b t_rename_c t_rename_d t_rename_e t_rename_x t_rename_y \
             t_rename_race t_rename_race_v2 t_schema_a t_schema_b ddl; do
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$table")" del >/dev/null 2>&1 || true
done

# ---------------------------------------------------------------------------
# 2. the capture and the sink
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$CAPTURE_PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
  --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.capture.mysql.server-id=4473 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
CAPTURE_PID=$!
PIDS+=("$CAPTURE_PID")
disown "$CAPTURE_PID" 2>/dev/null || true

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

log "the sink (sink=jdbc, apply-ddl=true)"
cp "$MQ_JAR" "$JDBC_JAR" "$LIB_SINK/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_SINK" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="$GROUP" \
  --cdc.sink.mq.topic-pattern='^flink\..*' \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.sink.type=jdbc \
  "--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST" \
  "--cdc.sink.sink.options.username=$MYSQL_ROOT_USER" \
  "--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD" \
  "--cdc.sink.sink.options.schema=$DEST" \
  "--cdc.sink.sink.options.table-prefix=$TPREFIX" \
  "--cdc.sink.sink.options.apply-ddl=true" \
  --cdc.sink.sink.options.ddl-policy=skip \
  --cdc.sink.dead-letter-dir="$DEAD_LETTER" \
  --cdc.sink.landing-policy=skip \
  --cdc.sink.instance-id=cdc-ddl-e2e \
  > "$WORK/sink.log" 2>&1 &
SINK_PID=$!
PIDS+=("$SINK_PID")
disown "$SINK_PID" 2>/dev/null || true

if wait_for_ready "$SINK_PORT" 90; then
  pass "the sink is ready"
else
  fail "the sink is not ready" "the log of the sink is in $WORK/sink.log"
  tail -20 "$WORK/sink.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. the ENUM and the SET that hold a control character
# ---------------------------------------------------------------------------
log "the ENUM and the SET that hold a control character"
# The rows are written with the escapes of MySQL, so that the source holds the real bytes.
mysql_root "$DB" <<'SQL'
INSERT INTO t_enum(id, e, s) VALUES
  (1, 'line1\nline2', 'set1\nset2'),
  (2, 'carriage\rreturn', 'set3\0set4'),
  (3, 'back\\slash', 'set1\nset2'),
  (4, 'nul\0byte', 'set1\nset2');
SQL

if wait_for_len t_enum 4 60; then
  pass "the capture published the four rows of the table" \
       "the stream holds $(stream_len t_enum) entries"
else
  fail "the capture did not publish the four rows of the table" \
       "the stream holds $(stream_len t_enum) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# The values that the source holds, in hexadecimal: the bytes of the values are what the test is
# about, and the hexadecimal form does not depend on the locale of the machine.
EXPECTED_SOURCE=$(mysql_values "SELECT CONCAT(id, ':', HEX(e), ':', HEX(s)) FROM $DB.t_enum ORDER BY id;")
info "the source holds: $EXPECTED_SOURCE"

# The values that the queue holds: the body of the message is the JSON of the change, and the
# value of the column is a string of the JSON.
MQ_VALUES=$(stream_bodies t_enum | python3 -c '
import json, sys
rows = []
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        body = json.loads(line)
    except Exception:
        continue
    row = body.get("row", {})
    if "id" not in row:
        continue
    rows.append("%s:%s:%s" % (row.get("id"), row.get("e", "").encode("utf-8").hex().upper(),
                              row.get("s", "").encode("utf-8").hex().upper()))
print(",".join(rows))
' 2>/dev/null || true)
if [ -n "$MQ_VALUES" ] && [ "$MQ_VALUES" = "$EXPECTED_SOURCE" ]; then
  pass "the queue holds the values of the source with their bytes" \
       "$MQ_VALUES"
else
  fail "the queue does not hold the values of the source with their bytes" \
       "the queue holds $MQ_VALUES, the source holds $EXPECTED_SOURCE"
fi

if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_enum;" 4 60; then
  # The values are read once the rows are there: the table of the destination is created by the
  # sink, so it does not exist before the rows are landed.
  DEST_VALUES=$(mysql_values "SELECT CONCAT(id, ':', HEX(e), ':', HEX(s)) FROM $DEST.${TPREFIX}t_enum ORDER BY id;")
  if [ "$DEST_VALUES" = "$EXPECTED_SOURCE" ]; then
    pass "the destination holds the values of the source with their bytes" \
         "$DEST_VALUES"
  else
    fail "the destination does not hold the values of the source with their bytes" \
         "the destination holds $DEST_VALUES, the source holds $EXPECTED_SOURCE"
  fi
else
  DEST_VALUES=$(mysql_values "SELECT CONCAT(id, ':', HEX(e), ':', HEX(s)) FROM $DEST.${TPREFIX}t_enum ORDER BY id;")
  fail "the destination does not hold the values of the source with their bytes" \
       "the destination holds $DEST_VALUES, the source holds $EXPECTED_SOURCE"
fi

# ---------------------------------------------------------------------------
# 4. the DDL that names no table
# ---------------------------------------------------------------------------
log "the DDL that names no table"
# The statements change something that is not a table: a user, a view, a trigger, a function, a
# procedure, an event. They do not change the structure of a table, so they are not published.
mysql_root "$DB" <<'SQL'
CREATE VIEW v_ddl AS SELECT 1 AS one;
CREATE TRIGGER trg_ddl BEFORE INSERT ON t_enum FOR EACH ROW SET @ddl_marker = 1;
CREATE FUNCTION fn_ddl() RETURNS INT DETERMINISTIC RETURN 1;
CREATE PROCEDURE pr_ddl() SELECT 1;
CREATE EVENT ev_ddl ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 HOUR DO SELECT 1;
SQL
# The user is a global object: it is created outside of the database of the source.
mysql_root -e "DROP USER IF EXISTS 'u_ddl_src'@'%'; CREATE USER 'u_ddl_src'@'%' IDENTIFIED BY 'secret';"
info "the statements are executed"

# The queue holds no DDL of the database: the statements were not published.
sleep 5
DDL_ENTRIES=$(stream_len ddl)
if [ "$DDL_ENTRIES" = "0" ]; then
  pass "the queue holds no DDL of the database" \
       "the statements that name no table are not published"
else
  fail "the queue holds a DDL of the database" \
       "the stream of the DDL of the database holds $DDL_ENTRIES entries"
fi

# The destination holds none of the objects of the source.
OBJECTS=$(mysql_value "
  SELECT (SELECT COUNT(*) FROM information_schema.views WHERE table_schema = '$DEST')
       + (SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema = '$DEST')
       + (SELECT COUNT(*) FROM information_schema.routines WHERE routine_schema = '$DEST')
       + (SELECT COUNT(*) FROM information_schema.events WHERE event_schema = '$DEST');")
if [ "${OBJECTS:-1}" = "0" ]; then
  pass "the destination holds no view, no trigger, no routine and no event" \
       "the sink did not execute the statements that name no table"
else
  fail "the destination holds an object of the source" \
       "the destination holds $OBJECTS objects"
fi

# ---------------------------------------------------------------------------
# 5. the DDL that names no table, published by an older capture
# ---------------------------------------------------------------------------
log "the DDL that names no table, published by an older capture"
# The capture and the sink can be of different versions: an older capture publishes the statements
# that name no table, and the sink must not execute them either.
#
# The sink subscribes to the topics that the capture publishes, so the topic of the DDL of the
# database has to exist: a DDL of the database is published to it.
mysql_root -e "ALTER DATABASE $DB CHARACTER SET utf8mb4;"
BEFORE=$(handled_count)
DEADLINE=$(( $(date +%s) + 60 ))
AFTER=$BEFORE
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  AFTER=$(handled_count)
  if [ "$AFTER" -gt "$BEFORE" ]; then
    break
  fi
  sleep 1
done
if [ "$AFTER" -gt "$BEFORE" ]; then
  pass "the sink read the DDL of the database" \
       "the sink handled $BEFORE messages before and $AFTER after"
else
  fail "the sink did not read the DDL of the database" \
       "the sink handled $BEFORE messages before and $AFTER after"
fi

# The message of a statement that names no table, the way an older capture publishes it.
BEFORE=$AFTER
publish ddl '{"op":4,"row":{}}' \
  "cdc.db=$DB" "cdc.table=" "cdc.op=4" "cdc.ddl=CREATE USER 'u_ddl_manual'@'%' IDENTIFIED BY 'secret'"
# The sink reads the message: the number of the messages it handled moves.
DEADLINE=$(( $(date +%s) + 60 ))
AFTER=$BEFORE
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  AFTER=$(handled_count)
  if [ "$AFTER" -gt "$BEFORE" ]; then
    break
  fi
  sleep 1
done
if [ "$AFTER" -gt "$BEFORE" ]; then
  pass "the sink read the message of the DDL that names no table" \
       "the sink handled $BEFORE messages before and $AFTER after"
else
  fail "the sink did not read the message of the DDL that names no table" \
       "the sink handled $BEFORE messages before and $AFTER after"
fi

# The sink does not execute it: a CREATE USER of the source must not create a user of the
# destination.
sleep 3
USERS=$(mysql_value "SELECT COUNT(*) FROM mysql.user WHERE user = 'u_ddl_manual';")
if [ "${USERS:-1}" = "0" ]; then
  pass "the sink did not execute the DDL that names no table" \
       "the user of the message was not created"
else
  fail "the sink executed the DDL that names no table" \
       "the user of the message was created in the destination"
fi

# ---------------------------------------------------------------------------
# 6. the rename of several tables
# ---------------------------------------------------------------------------
log "the rename of several tables"
# The rows of the three tables land first: the destination holds the three tables when the
# rename is applied to it.
mysql_root "$DB" <<'SQL'
INSERT INTO t_rename_a(id, a_col) VALUES (1, 'the a of the first');
INSERT INTO t_rename_b(id, b_col) VALUES (1, 'the b of the first');
INSERT INTO t_rename_c(id, c_col) VALUES (1, 'the c of the first');
SQL
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a;" 1 60 \
   && wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_b;" 1 60 \
   && wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_c;" 1 60; then
  pass "the three tables of the rename are in the destination"
else
  fail "the three tables of the rename are not in the destination" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a;"), $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_b;") and $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_c;") rows"
  exit 1
fi

# The rename names two tables at a time: only the first name of the statement was rewritten
# before, so the destination renamed a table that was not there.
mysql_root "$DB" -e "RENAME TABLE t_rename_c TO t_rename_d, t_rename_a TO t_rename_e;"
info "the statement of the rename is executed"

# The rows of the renamed tables travel with the tables: the destination renamed the tables of
# the source, and it holds their rows.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_d WHERE c_col = 'the c of the first';" 1 60 \
   && wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_e WHERE a_col = 'the a of the first';" 1 60; then
  pass "the rows of the renamed tables travel with the tables" \
       "the destination holds the rows of t_rename_d and of t_rename_e"
else
  fail "the rows of the renamed tables do not travel with the tables" \
       "the destination holds $(mysql_value "SELECT GROUP_CONCAT(table_name) FROM information_schema.tables WHERE table_schema = '$DEST';") tables"
fi

# The old names of the tables are gone in the destination.
OLD_TABLES=$(mysql_value "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '$DEST' AND table_name IN ('${TPREFIX}t_rename_a','${TPREFIX}t_rename_c');")
if [ "${OLD_TABLES:-1}" = "0" ]; then
  pass "the old names of the tables are gone in the destination"
else
  fail "the old names of the tables are still in the destination" \
       "the destination holds $OLD_TABLES tables with the old names"
fi

# ---------------------------------------------------------------------------
# 7. the name of a table that is given to another one
# ---------------------------------------------------------------------------
log "the name of a table that is given to another one"
# The name t_rename_a is given to the table t_rename_b. The schema cache of a name may hold the
# schema of the table that had that name before: the rows of the new table would then be decoded
# against the columns of the old one, and the values would be silently misaligned. The cache of
# every table of a rename is invalidated, the old names and the new ones.
mysql_root "$DB" -e "RENAME TABLE t_rename_b TO t_rename_a;"
info "the statement of the rename is executed"

# The row of the table that took the name travelled with the table: the destination renamed
# pre_t_rename_b into pre_t_rename_a.
#
# The wait is before the row of the new name is written: the DDL of the rename is published on the
# topic of the old name and the rows of the new name on the topic of the new name, so the sink
# reads the two streams in any order. A row that is landed before the rename is applied creates the
# table of the destination, and the rename of that table fails afterwards.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a WHERE id = 1 AND b_col = 'the b of the first';" 1 60; then
  pass "the row of the renamed table travels with the table" \
       "the destination holds the row of the table that took the name"
else
  fail "the row of the renamed table does not travel with the table" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a WHERE id = 1 AND b_col = 'the b of the first';") such rows"
fi

# The row that is written into the new t_rename_a is decoded against the schema of t_rename_b:
# the columns of the row are the ones of the table that took the name.
mysql_root "$DB" -e "INSERT INTO t_rename_a(id, b_col) VALUES (2, 'the b of the second');"
if wait_for_len t_rename_a 2 60; then
  COLUMNS=$(last_row_columns t_rename_a)
  case ",$COLUMNS," in
    *,b_col,*) HAS_B=1 ;;
    *) HAS_B=0 ;;
  esac
  case ",$COLUMNS," in
    *,a_col,*) HAS_A=1 ;;
    *) HAS_A=0 ;;
  esac
  if [ "$HAS_B" = "1" ] && [ "$HAS_A" = "0" ]; then
    pass "the row of the table that took the name holds its own columns" \
         "the last row of the queue holds the columns $COLUMNS"
  else
    fail "the row of the table that took the name holds the columns of the other table" \
         "the last row of the queue holds the columns ${COLUMNS:-none}"
  fi
else
  fail "the row of the table that took the name was not published" \
       "the stream holds $(stream_len t_rename_a) entries"
fi

# The row lands in the destination with its own column: the table of the destination was renamed
# too, and the row is written into the column of the table it comes from.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a WHERE id = 2 AND b_col = 'the b of the second';" 1 60; then
  pass "the row of the table that took the name lands in its own column" \
       "the value of the column of the destination is the value of the source"
else
  fail "the row of the table that took the name does not land in its own column" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_a WHERE id = 2 AND b_col = 'the b of the second';") such rows"
fi

# ---------------------------------------------------------------------------
# 8. the rename whose new name is in the destination already
# ---------------------------------------------------------------------------
log "the rename whose new name is in the destination already"
# The rows of a table travel on the topic of its name, and the rename of a table is published on
# the topic of its OLD name: the sink reads the two topics in any order, so the table of the new
# name may be in the destination when the rename is read.
#
# The rename failed then: the table of the new name was there already (MySQL refuses the rename
# with "Table 'x' already exists"), and the failure was read as "the DDL was applied already", so
# the rename was not applied and the destination held two tables where the source holds one.
#
# The order is forced here: the row of the new name is published by hand, and the source is
# renamed only after the row is in the destination. The message is published in the stream of the
# old name (the stream the sink reads), but it carries the name of the new table, so the row lands
# in the table of the new name.
mysql_root "$DB" -e "INSERT INTO t_rename_race(id, r_col) VALUES (1, 'the row of the old name');"
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race;" 1 60; then
  pass "the row of the old name is in the destination"
else
  fail "the row of the old name is not in the destination" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race;") rows"
  exit 1
fi

# The schema of the table is the one the capture published: the row that is published by hand is
# decoded against it, and the table of the new name is created with the same primary key as the
# table of the old name.
SCHEMA_OF_TABLE=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --key "$(stream_key t_rename_race)" stream --field cdc.schema 2>/dev/null | tail -1)
publish t_rename_race '{"op":0,"row":{"id":2,"r_col":"the row of the new name","__cdc_f_ts":1700000000000}}' \
  "cdc.db=$DB" "cdc.table=t_rename_race_v2" "cdc.op=0" "cdc.ts=1700000000000" "cdc.schema=$SCHEMA_OF_TABLE"
info "the row of the new name is published"

if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race_v2;" 1 60; then
  pass "the row of the new name is in the destination before the rename" \
       "the destination holds the table of the new name"
else
  fail "the row of the new name is not in the destination" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race_v2;") rows"
  exit 1
fi

# The source is renamed now: the capture publishes the rename on the topic of the old name, and
# the table of the new name is in the destination already.
mysql_root "$DB" -e "RENAME TABLE t_rename_race TO t_rename_race_v2;"
info "the statement of the rename is executed"

# The tables of the destination are reconciled: the rows of the old table are copied into the table
# of the new name, and the table of the old name is dropped. The destination holds one table, like
# the source.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race_v2;" 2 60; then
  pass "the rows of the two names are in the table of the new name" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race_v2;") rows"
else
  fail "the rows of the two names are not in the table of the new name" \
       "the destination holds $(mysql_value "SELECT COUNT(*) FROM $DEST.${TPREFIX}t_rename_race_v2;") rows"
fi

OLD_TABLE=$(mysql_value "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '$DEST' AND table_name = '${TPREFIX}t_rename_race';")
if [ "${OLD_TABLE:-1}" = "0" ]; then
  pass "the table of the old name is gone in the destination"
else
  fail "the table of the old name is still in the destination" \
       "the destination holds the table of the old name and the table of the new one"
fi

# ---------------------------------------------------------------------------
# 9. the schema of two tables at the same time
# ---------------------------------------------------------------------------
log "the schema of two tables at the same time"
# The connection of the metadata is shared by the binlog thread and by the threads of the
# management endpoints. A connection that is used by two threads at the same time mixes the two
# statements up, so the answer of the endpoint can hold the columns of another table.
#
# The requests are fired at the same instant, and the cache of the schemas is emptied before
# every round: the schemas have to be read again, by the endpoint and by the binlog thread at the
# same time.
BROKEN=""
for round in 1 2 3 4 5 6; do
  # the binlog thread reads the schemas too: the rows of the tables below make it read them
  mysql_root "$DB" -e "INSERT INTO t_schema_a(id, a_one, a_two) VALUES ($round, 'a', 'a');
                      INSERT INTO t_schema_b(id, b_one, b_two) VALUES ($round, 'b', 'b');
                      INSERT INTO t_schema_c(id, c_one, c_two) VALUES ($round, 'c', 'c');" >/dev/null 2>&1 || true
  if ! OUT=$(python3 "$ROOT/scripts/schema-stress.py" "$CAPTURE_PORT" "$DB" \
             "t_schema_a:a_one,t_schema_b:b_one,t_schema_c:c_one,t_schema_d:d_one,t_schema_e:e_one,t_schema_f:f_one" \
             12 1 2>&1); then
    BROKEN="$BROKEN
$OUT"
  fi
done
if [ -z "$BROKEN" ]; then
  pass "the schema of the tables is never mixed" \
       "every answer holds the columns of the table it was asked for"
else
  fail "the schema of the tables is mixed" \
       "the answers that do not hold the columns of their table:$BROKEN"
fi

# ---------------------------------------------------------------------------
# 10. the summary
# ---------------------------------------------------------------------------
SKIPPED=$(skipped_count)
DEAD_FILES=$(find "$DEAD_LETTER" -type f -name '*.json' 2>/dev/null | wc -l || true)
if [ "$SKIPPED" = "0" ] && [ "$DEAD_FILES" = "0" ]; then
  pass "the destination refused no change"
else
  fail "the destination refused a change" \
       "the sink skipped $SKIPPED changes, the dead letter holds $DEAD_FILES files"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the semantics of the DDL passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the semantics of the DDL FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
