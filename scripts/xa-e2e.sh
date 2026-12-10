#!/usr/bin/env bash
#
# The end-to-end verification of the XA transactions and of the tagged GTIDs.
#
#   ./scripts/xa-e2e.sh
#
# What it verifies:
#   1. the rows of an XA transaction that is rolled back never reach the downstream;
#   2. the rows of an XA transaction are published when it is committed and not before: the
#      prepare of the transaction publishes nothing;
#   3. the rows of two XA transactions are not mixed: every one of them is published in a
#      batch of its own, in the order of the commits;
#   4. the GTID of a tagged transaction (SET GTID_NEXT='AUTOMATIC:tag', MySQL 8.4 and later) is
#      in the set of the executed ones, so that the capture does not receive the transaction
#      again after a crash.
#
# The script starts a MySQL of its own: the tagged GTID is a feature of MySQL 8.4 and later,
# and the XA transactions are read in the GTID mode (the mode is the one that tells whether a
# transaction is executed or not).
#
# The environment:
#   MYSQL_IMAGE             the image of the source (default mysql:9.7.4)
#   MYSQL_PORT              the port of the source (default 3321)
#   MYSQL_CONTAINER         the container of the source
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT  the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX            the prefix of the keys of the queue (default cdc-xa-e2e)
#   CAPTURE_PORT            the port of the capture (default 8140)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-xa-e2e}
# The add-on jars of the capture
LIB_CAPTURE="$WORK/lib-capture"

# The source: a MySQL of its own, because the tagged GTID needs the 8.4 and later.
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql:9.7.4}
MYSQL_CONTAINER=${MYSQL_CONTAINER:-cdc-xa-mysql}
MYSQL_PORT=${MYSQL_PORT:-3321}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
# The flags of the source: the binary log is on, in the row format, with the whole image of the
# row, and the GTID mode is on (a tagged transaction needs it).
MYSQL_FLAGS=(--server-id=1 --binlog-format=ROW --binlog-row-image=FULL --log-bin=binlog
  --gtid-mode=ON --enforce-gtid-consistency=ON)

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-xa-e2e}

CAPTURE_PORT=${CAPTURE_PORT:-8140}

# The database of the source and the table of the test
DB=${DB:-xademo}
TABLE=${TABLE:-t_xa}

# The tag of the tagged transaction of the test
TAG=${TAG:-mytag}

FAILED=0
PIDS=()
CAPTURE_PID=""

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; FAILED=1; }

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  [ -n "$CAPTURE_PID" ] && kill -9 "$CAPTURE_PID" 2>/dev/null || true
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The key of the stream of the table of the test.
stream_key() {
  printf '%sflink.%s.%s' "$REDIS_PREFIX" "$DB" "$TABLE"
}

# The identifiers of the rows of the messages of the stream, in the order of the stream.
stream_ids() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key)" --field body stream 2>/dev/null | python3 -c '
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        body = json.loads(line)
    except ValueError:
        continue
    row = body.get("row") or {}
    if "id" in row:
        print(row["id"])
'
}

# The GTIDs of the messages of the stream, in the order of the stream.
stream_gtids() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key)" --field cdc.gtid stream 2>/dev/null
}

# The number of the messages of the stream.
stream_count() {
  local count
  count=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key)" --field body stream 2>/dev/null | grep -c . || true)
  printf '%s' "${count:-0}"
}

# The position of a row in the stream: the number of the message that carries it.
row_position() {
  stream_ids | grep -n "^$1$" | head -1 | cut -d: -f1
}

# The GTID of the message that carries a row.
row_gtid() {
  local position
  position=$(row_position "$1")
  [ -n "$position" ] || return 0
  stream_gtids | sed -n "${position}p"
}

# Waits until the message of a row is in the stream: wait_for_row <id> <timeout>
wait_for_row() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if stream_ids | grep -qx "$1"; then
      return 0
    fi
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

# Starts the capture. The argument is the name of the log of the run.
start_capture() {
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
    --server.port="$CAPTURE_PORT" \
    --cdc.capture.mysql.host=127.0.0.1 \
    --cdc.capture.mysql.port="$MYSQL_PORT" \
    --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
    --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
    --cdc.capture.mysql.server-id=4451 \
    --cdc.capture.mysql.include-databases="$DB" \
    --cdc.capture.mysql.gtid-set="$GTID_SET" \
    --cdc.capture.mq.type=redis \
    --cdc.capture.mq.options.host="$REDIS_HOST" \
    --cdc.capture.mq.options.port="$REDIS_PORT" \
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
    --cdc.capture.offset-options.path="$WORK/offset.json" \
    > "$1" 2>&1 &
  CAPTURE_PID=$!
  PIDS+=("$CAPTURE_PID")
  # the job is disowned: the shell does not tell the death of the capture it killed at the end
  # of the run
  disown "$CAPTURE_PID" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE"
for jar in "$CAPTURE_JAR" "$MQ_JAR"; do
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

# The table of the test
mysql_root -e "
  CREATE DATABASE $DB;
  CREATE TABLE $DB.$TABLE (
    id BIGINT NOT NULL PRIMARY KEY,
    note VARCHAR(64) NULL
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE is ready"

# The set of the transactions that the server has executed: the capture starts after them, in
# the GTID mode.
GTID_SET=$(mysql_root -N -B -e "SELECT @@global.gtid_executed;" | tr -d '\r')
info "the source has executed $GTID_SET"

# ---------------------------------------------------------------------------
# 2. the capture
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
start_capture "$WORK/capture.log"
if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. the XA transaction that is rolled back
# ---------------------------------------------------------------------------
log "the XA transaction that is rolled back"
mysql_root "$DB" -e "
  XA START 'xa1';
  INSERT INTO $TABLE(id, note) VALUES (101, 'rolled back');
  XA END 'xa1';
  XA PREPARE 'xa1';
  XA ROLLBACK 'xa1';"
# The barrier: a plain transaction that the capture reads after the rollback. When it is in the
# stream, the capture has read the rollback.
mysql_root "$DB" -e "INSERT INTO $TABLE(id, note) VALUES (201, 'barrier');"

if wait_for_row 201 60; then
  pass "the capture published the transaction that follows the rollback"
else
  fail "the capture did not publish the transaction that follows the rollback" \
       "the stream of the table is empty"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

if stream_ids | grep -qx 101; then
  fail "the rows of the rolled back XA transaction reached the downstream" \
       "the stream holds the row 101"
else
  pass "the rows of the rolled back XA transaction did not reach the downstream"
fi

# ---------------------------------------------------------------------------
# 4. the XA transaction that is committed
# ---------------------------------------------------------------------------
log "the XA transaction that is committed"
mysql_root "$DB" -e "
  XA START 'xa2';
  INSERT INTO $TABLE(id, note) VALUES (102, 'committed');
  XA END 'xa2';
  XA PREPARE 'xa2';"
# The barrier again: when it is in the stream, the capture has read the prepare.
mysql_root "$DB" -e "INSERT INTO $TABLE(id, note) VALUES (202, 'barrier');"

if wait_for_row 202 60; then
  pass "the capture published the transaction that follows the prepare"
else
  fail "the capture did not publish the transaction that follows the prepare" \
       "the stream of the table is empty"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

if stream_ids | grep -qx 102; then
  fail "the prepare of the XA transaction published its rows" \
       "the stream holds the row 102 before the commit"
else
  pass "the prepare of the XA transaction published nothing"
fi

mysql_root "$DB" -e "XA COMMIT 'xa2';"
if wait_for_row 102 60; then
  pass "the commit of the XA transaction published its rows"
else
  fail "the commit of the XA transaction did not publish its rows" \
       "the stream of the table does not hold the row 102"
  tail -20 "$WORK/capture.log" >&2 || true
fi

# The rows of the XA transaction are published when it is committed, so they come after the
# transaction that was written in between.
POSITION_BARRIER=$(row_position 202)
POSITION_XA=$(row_position 102)
if [ -n "$POSITION_BARRIER" ] && [ -n "$POSITION_XA" ] && [ "$POSITION_BARRIER" -lt "$POSITION_XA" ]; then
  pass "the rows of the XA transaction are published after the transaction that came in between"
else
  fail "the rows of the XA transaction are not published in the order of the binlog" \
       "the row 202 is at the position $POSITION_BARRIER, the row 102 at the position $POSITION_XA"
fi

# ---------------------------------------------------------------------------
# 5. the two XA transactions
# ---------------------------------------------------------------------------
log "the two XA transactions"
mysql_root "$DB" -e "
  XA START 'xa3';
  INSERT INTO $TABLE(id, note) VALUES (103, 'xa3');
  XA END 'xa3';
  XA PREPARE 'xa3';
  XA START 'xa4';
  INSERT INTO $TABLE(id, note) VALUES (104, 'xa4');
  XA END 'xa4';
  XA PREPARE 'xa4';"
mysql_root "$DB" -e "INSERT INTO $TABLE(id, note) VALUES (203, 'barrier');"

if wait_for_row 203 60; then
  pass "the capture published the transaction that follows the two prepares"
else
  fail "the capture did not publish the transaction that follows the two prepares" \
       "the stream of the table is empty"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

if stream_ids | grep -qx 103 || stream_ids | grep -qx 104; then
  fail "the prepare of an XA transaction published its rows" \
       "the stream holds the rows of the transactions that are not committed"
else
  pass "the prepares of the two XA transactions published nothing"
fi

# The commits are done in the reverse order of the writes: the rows of the transactions have to
# be published in the order of the commits. When they are mixed in a batch of their own, they
# are published in the order of the binlog instead.
mysql_root "$DB" -e "XA COMMIT 'xa4';"
if wait_for_row 104 60; then
  pass "the commit of the first XA transaction published its rows"
else
  fail "the commit of the first XA transaction did not publish its rows" \
       "the stream of the table does not hold the row 104"
fi

mysql_root "$DB" -e "XA COMMIT 'xa3';"
if wait_for_row 103 60; then
  pass "the commit of the second XA transaction published its rows"
else
  fail "the commit of the second XA transaction did not publish its rows" \
       "the stream of the table does not hold the row 103"
fi

POSITION_XA3=$(row_position 103)
POSITION_XA4=$(row_position 104)
if [ -n "$POSITION_XA3" ] && [ -n "$POSITION_XA4" ] && [ "$POSITION_XA4" -lt "$POSITION_XA3" ]; then
  pass "the rows of the two XA transactions are published in the order of the commits"
else
  fail "the rows of the two XA transactions are mixed" \
       "the row 104 is at the position $POSITION_XA4, the row 103 at the position $POSITION_XA3"
fi

# Every XA transaction has a GTID of its own: the rows of the two transactions do not carry
# the same one.
GTID_XA3=$(row_gtid 103)
GTID_XA4=$(row_gtid 104)
if [ -n "$GTID_XA3" ] && [ -n "$GTID_XA4" ] && [ "$GTID_XA3" != "$GTID_XA4" ]; then
  pass "the rows of the two XA transactions carry two different GTIDs"
else
  fail "the rows of the two XA transactions do not carry two different GTIDs" \
       "the GTIDs are '$GTID_XA3' and '$GTID_XA4'"
fi

# ---------------------------------------------------------------------------
# 6. the tagged transaction
# ---------------------------------------------------------------------------
log "the tagged transaction (SET GTID_NEXT='AUTOMATIC:$TAG')"
mysql_root "$DB" -e "
  SET GTID_NEXT='AUTOMATIC:$TAG';
  INSERT INTO $TABLE(id, note) VALUES (300, 'tagged');
  SET GTID_NEXT='AUTOMATIC';"

if wait_for_row 300 60; then
  pass "the capture published the tagged transaction"
else
  fail "the capture did not publish the tagged transaction" \
       "the stream of the table does not hold the row 300"
  tail -20 "$WORK/capture.log" >&2 || true
fi

# The tag is a part of the GTID: the set of the executed GTIDs has to keep it, otherwise the
# server sends the transaction again.
sleep 2
OFFSET=$(cat "$WORK/offset.json" 2>/dev/null || echo "")
if printf '%s' "$OFFSET" | grep -q ":$TAG:1"; then
  pass "the tag is in the set of the executed GTIDs of the offset"
else
  fail "the tag is not in the set of the executed GTIDs of the offset" \
       "the offset holds ${OFFSET:-nothing}"
fi

# ---------------------------------------------------------------------------
# 7. the crash and the restart
# ---------------------------------------------------------------------------
log "the crash and the restart"
BEFORE=$(stream_count)
info "the stream holds $BEFORE messages before the crash"

kill -9 "$CAPTURE_PID" 2>/dev/null || true
wait "$CAPTURE_PID" 2>/dev/null || true
info "the capture is killed"

start_capture "$WORK/capture2.log"
if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready again"
else
  fail "the capture is not ready again" "the log of the capture is in $WORK/capture2.log"
  tail -20 "$WORK/capture2.log" >&2 || true
  exit 1
fi

# The capture resumes from the offset it stored: the transactions that were published are not
# published again.
sleep 5
AFTER=$(stream_count)
if [ "$BEFORE" = "$AFTER" ]; then
  pass "the capture does not publish the transactions again after the crash ($AFTER messages)"
else
  fail "the capture published the transactions again after the crash" \
       "the stream held $BEFORE messages before the crash and holds $AFTER now"
fi

# The capture starts in the GTID mode with the tag in the set: the tagged transaction is not
# read again.
if grep -q "starting in GTID mode: .*:$TAG:" "$WORK/capture2.log" 2>/dev/null; then
  pass "the capture starts again with the tag in the set of the executed GTIDs"
else
  fail "the capture does not start again with the tag in the set of the executed GTIDs" \
       "the log of the second run does not hold the tag"
fi

# The capture goes on where it stopped: the rows that are written after the crash land.
mysql_root "$DB" -e "INSERT INTO $TABLE(id, note) VALUES (301, 'after the crash');"
if wait_for_row 301 60; then
  pass "the capture published the row that was written after the crash"
else
  fail "the capture did not publish the row that was written after the crash" \
       "the stream of the table does not hold the row 301"
  tail -20 "$WORK/capture2.log" >&2 || true
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the XA transactions passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the XA transactions FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
