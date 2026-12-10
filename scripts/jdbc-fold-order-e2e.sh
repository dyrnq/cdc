#!/usr/bin/env bash
#
# The end-to-end verification of the fold key and of the order of the JDBC landing.
#
#   ./scripts/jdbc-fold-order-e2e.sh
#
# What it verifies:
#   1. two rows whose primary key holds the separator of the fold are both written: the key of
#      the fold tells them apart, so neither of them is lost;
#   2. the changes of a batch keep the order of the binlog: a change that refers to a row of
#      another table is written after the row it refers to, so the destination does not refuse it
#      with a foreign key that is broken.
#
# The landing folds the changes of one row of a batch: only the last one of them is written, the
# ones before it are overwritten by it anyway. The row was identified by the values of the
# conflict target, joined with a NUL and without any escape: the rows ("x\0y", "z") and ("x",
# "y\0z") gave the same key, so the second one overwrote the first one and it was lost without a
# trace.
#
# The landing used to group the records of a batch by the table of the destination before it
# wrote them, so the order of the binlog was lost as soon as a transaction touched several
# tables. A legal transaction (a delete of a child, an insert of a parent and an insert of a
# child that refers to it) was written as the insert of the child before the insert of the
# parent, and the destination refused it with a foreign key that was broken.
#
# The changes of a batch have to be in one batch for that to be visible: the queue keeps the
# order of the changes of a table, but a transaction that touches several tables is spread over
# several topics. The changes of the second phase are therefore written into the stream of the
# table directly, in the order of the binlog, the way the capture would have published them.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379,
# the built capture, sink, cdc-sink-jdbc and cdc-mq-redis jars, the mysql client, curl and
# python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source and the destination (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-jdbc-fold-e2e)
#   CAPTURE_PORT                   the port of the capture (default 8143)
#   SINK_PORT                      the port of the sink (default 8144)
#   DB                             the database of the source (default foldorder)
#   DEST                           the database of the destination (default foldorder_dest)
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

WORK=${WORK:-/tmp/cdc-jdbc-fold-e2e}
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
REDIS_PREFIX=${REDIS_PREFIX:-cdc-jdbc-fold-e2e}

CAPTURE_PORT=${CAPTURE_PORT:-8143}
SINK_PORT=${SINK_PORT:-8144}

# The database of the source and the one of the destination
DB=${DB:-foldorder}
DEST=${DEST:-foldorder_dest}

# The group of the sink of the test
GROUP=${GROUP:-cdc-jdbc-fold-e2e}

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
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The key of the stream of a table.
stream_key() {
  printf '%sflink.%s.%s' "$REDIS_PREFIX" "$DB" "$1"
}

# The number of the entries of the stream of a table.
stream_len() {
  local len
  len=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" xlen 2>/dev/null | head -1)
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

# Pauses the sink: it polls nothing any more, so the messages that are published while it is
# paused stay in the queue and it reads them all in one batch when it resumes.
#
# The sink lands what it has polled before it stops, so the wait for a counter that does not
# move any more tells that it is idle.
pause_sink() {
  curl -s -X POST --max-time 5 "localhost:$SINK_PORT/pause" >/dev/null 2>&1 || true
  local before after
  before=$(handled_count)
  sleep 1
  after=$(handled_count)
  while [ "$before" != "$after" ]; do
    before="$after"
    sleep 1
    after=$(handled_count)
  done
}

# Resumes the sink: it polls the queue again.
resume_sink() {
  curl -s -X POST --max-time 5 "localhost:$SINK_PORT/resume" >/dev/null 2>&1 || true
}

# Waits until a query of the destination answers the expected value:
# wait_for_dest <query> <expected> <timeout>
wait_for_dest() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(mysql_root -N -B -e "$1" 2>/dev/null | head -1)" = "$2" ]; then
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
# The source has to send the column names of the position in the binlog (the capture rebuilds the
# schema of a table from them when the source is ahead of it) and the whole row (the columns that
# did not change are not in the image of a row otherwise).
enable_row_metadata || true
enable_row_image || true
mysql_root <<SQL
DROP DATABASE IF EXISTS $DB;
CREATE DATABASE $DB;

-- the table of the fold: its primary key is made of two columns of text, and a value of a key
-- may hold any byte
CREATE TABLE $DB.t_fold (
  a VARCHAR(64) NOT NULL,
  b VARCHAR(64) NOT NULL,
  PRIMARY KEY(a, b)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- the parent and the child of the second phase: the child refers to the parent
CREATE TABLE $DB.t_parent (
  id INT NOT NULL PRIMARY KEY
) ENGINE=InnoDB;

CREATE TABLE $DB.t_child (
  id INT NOT NULL PRIMARY KEY,
  parent_id INT NULL,
  CONSTRAINT fk_fold_order_child_parent FOREIGN KEY (parent_id) REFERENCES $DB.t_parent(id)
) ENGINE=InnoDB;

DROP DATABASE IF EXISTS $DEST;
CREATE DATABASE $DEST;

-- the tables of the destination of the second phase are created here: the foreign key is the
-- one that refuses a change that is written before the row it refers to. The table of the fold
-- is not created: the sink builds it out of the schema of the source.
CREATE TABLE $DEST.t_parent (
  id INT NOT NULL PRIMARY KEY
) ENGINE=InnoDB;

CREATE TABLE $DEST.t_child (
  id INT NOT NULL PRIMARY KEY,
  parent_id INT NULL,
  CONSTRAINT fk_fold_order_child_parent FOREIGN KEY (parent_id) REFERENCES $DEST.t_parent(id)
) ENGINE=InnoDB;
SQL
info "the tables of the source and of the destination are ready"

# The keys of the previous run are removed: the length of the streams is checked.
for table in t_fold t_parent t_child; do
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
  --cdc.capture.mysql.server-id=4472 \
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

log "the sink (sink=jdbc)"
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
  --cdc.sink.dead-letter-dir="$DEAD_LETTER" \
  --cdc.sink.landing-policy=skip \
  --cdc.sink.instance-id=cdc-jdbc-fold-e2e \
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
# 3. the key of the fold
# ---------------------------------------------------------------------------
log "the key of the fold"
# The sink is paused: the two rows have to be in the same batch to be folded together.
pause_sink

# The two rows have the same key of the fold when the values of the conflict target are joined
# with a NUL without any escape: the first one is ("x\0y", "z") and the second one is ("x",
# "y\0z"), and both give "x\0y\0z". The second one overwrote the first one, and the first one was
# lost without a trace.
BEFORE=$(stream_len t_fold)
mysql_root "$DB" -e "
  INSERT INTO t_fold(a, b) VALUES
    (CONCAT('x', CHAR(0), 'y'), 'z'),
    ('x', CONCAT('y', CHAR(0), 'z'));"

if wait_for_len t_fold $(( BEFORE + 2 )) 60; then
  pass "the capture published the two rows of the table" \
       "the stream holds $(stream_len t_fold) entries"
else
  fail "the capture did not publish the two rows of the table" \
       "the stream holds $(stream_len t_fold) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

resume_sink

# The two rows are in the destination: the key of the fold tells them apart.
#
# The rows are compared by their bytes: the order of the rows is the one of the hexadecimal
# values, which does not depend on the locale of the machine.
EXPECTED="78/79007A,780079/7A"
FOLD_ROWS="SELECT CONCAT(HEX(a), '/', HEX(b)) FROM $DEST.t_fold ORDER BY HEX(a), HEX(b);"
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_fold;" 2 60; then
  ACTUAL=$(mysql_root -N -B -e "$FOLD_ROWS" | paste -sd, -)
  if [ "$ACTUAL" = "$EXPECTED" ]; then
    pass "the two rows whose key holds the separator are both in the destination" \
         "$ACTUAL"
  else
    fail "the two rows whose key holds the separator are not both in the destination" \
         "the destination holds $ACTUAL, it should hold $EXPECTED"
  fi
else
  ACTUAL=$(mysql_root -N -B -e "$FOLD_ROWS" | paste -sd, -)
  fail "the two rows whose key holds the separator are not both in the destination" \
       "the destination holds $ACTUAL, it should hold $EXPECTED"
fi

# ---------------------------------------------------------------------------
# 4. the order of the binlog
# ---------------------------------------------------------------------------
log "the order of the binlog"
# The rows of the fixture of the destination: the child refers to the parent. They are written
# one after the other, and the test waits for the parent to be in the destination before it
# writes the child: the child may only be written after the row it refers to.
mysql_root "$DB" -e "INSERT INTO t_parent(id) VALUES (1);"
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_parent WHERE id = 1;" 1 60; then
  info "the parent is in the destination"
else
  fail "the parent is not in the destination" \
       "the destination holds $(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.t_parent WHERE id = 1;") rows"
  exit 1
fi

mysql_root "$DB" -e "INSERT INTO t_child(id, parent_id) VALUES (1, 1);"
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 1;" 1 60; then
  info "the child is in the destination"
else
  fail "the child is not in the destination" \
       "the destination holds $(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 1;") rows"
  exit 1
fi

# The sink is paused: the three changes have to be in the same batch for the order of the binlog
# to be the order in which they are written.
pause_sink

# The schema of the two tables, the way the capture sends it in the cdc.schema header.
SCHEMA_PARENT='{"columns":[{"name":"id","type":"INT","nullable":false,"primaryKey":true}],"primaryKeys":["id"]}'
SCHEMA_CHILD='{"columns":[{"name":"id","type":"INT","nullable":false,"primaryKey":true},{"name":"parent_id","type":"INT","nullable":true}],"primaryKeys":["id"]}'
# The timestamp of the changes of the transaction.
TS=$(date +%s000)

# The three changes of the transaction of the source, in the order of the binlog:
#   1. the child that refers to the parent 1 is deleted;
#   2. the parent 2 is inserted;
#   3. the child that refers to the parent 2 is inserted.
#
# They are written into the stream of the child: the queue keeps the order of the changes that
# are in the same stream, and the sink writes them in the order it reads them.
BEFORE=$(stream_len t_child)
publish t_child '{"op":3,"row":{"id":1,"parent_id":1}}' \
  "cdc.db=$DB" "cdc.table=t_child" "cdc.op=3" "cdc.ts=$TS" "cdc.schema=$SCHEMA_CHILD"
publish t_child '{"op":0,"row":{"id":2}}' \
  "cdc.db=$DB" "cdc.table=t_parent" "cdc.op=0" "cdc.ts=$TS" "cdc.schema=$SCHEMA_PARENT"
publish t_child '{"op":0,"row":{"id":2,"parent_id":2}}' \
  "cdc.db=$DB" "cdc.table=t_child" "cdc.op=0" "cdc.ts=$TS" "cdc.schema=$SCHEMA_CHILD"

if wait_for_len t_child $(( BEFORE + 3 )) 60; then
  info "the three changes are in the stream of the child"
else
  fail "the three changes are not in the stream of the child" \
       "the stream holds $(stream_len t_child) entries"
  exit 1
fi

resume_sink

# The child that refers to the parent 2 is in the destination: the parent was written before it.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 2 AND parent_id = 2;" 1 60; then
  pass "the child that refers to the parent is in the destination" \
       "the order of the binlog is the order in which the changes are written"
else
  fail "the child that refers to the parent is not in the destination" \
       "the destination holds $(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 2 AND parent_id = 2;") rows: the changes were not written in the order of the binlog"
fi

# The parent is in the destination too.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_parent WHERE id = 2;" 1 60; then
  pass "the parent is in the destination"
else
  fail "the parent is not in the destination" \
       "the destination holds $(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.t_parent WHERE id = 2;") rows"
fi

# The child that was deleted is gone.
if wait_for_dest "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 1;" 0 60; then
  pass "the child that was deleted is gone"
else
  fail "the child that was deleted is still in the destination" \
       "the destination holds $(mysql_root -N -B -e "SELECT COUNT(*) FROM $DEST.t_child WHERE id = 1;") rows"
fi

# No change was refused: a change that the destination refuses goes to the dead letter.
SKIPPED=$(skipped_count)
DEAD_FILES=$(find "$DEAD_LETTER" -type f -name '*.json' 2>/dev/null | wc -l || true)
if [ "$SKIPPED" = "0" ] && [ "$DEAD_FILES" = "0" ]; then
  pass "the destination refused no change"
else
  fail "the destination refused a change" \
       "the sink skipped $SKIPPED changes, the dead letter holds $DEAD_FILES files: $(grep -c 'foreign key' "$WORK/sink.log" 2>/dev/null || true) foreign key errors in the log of the sink"
fi

# ---------------------------------------------------------------------------
# 5. the summary
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the fold key and of the order of the JDBC landing passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the fold key and of the order of the JDBC landing FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
