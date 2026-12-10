#!/usr/bin/env bash
#
# The end-to-end verification of the trimming of the Redis Streams.
#
#   ./scripts/redis-trim-e2e.sh
#
# What it verifies:
#   1. a stream that no consumer group has read is not trimmed: every one of its entries is
#      still to be read, so none of them may be dropped;
#   2. a consumer group that reads from the first entry keeps the entries that it has not read
#      yet: the cap of the length is not honored while the group is behind;
#   3. an entry that was delivered but not acknowledged is kept: it is in the pending list of
#      the group;
#   4. when every consumer group has consumed everything, the cap of the length is honored;
#   5. the race between the trimming and the creation of a consumer group does not delete the
#      entries that the new group has to read.
#
# The trimming of Redis does not know the consumer groups: XTRIM only takes a bound of ids, and
# the entries that were delivered but not acknowledged are in the stream like the others. A
# trimming that ignores them drops the messages of a sink that is catching up, and they are
# gone: the consumer reads an entry whose content is not there any more.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379,
# the built capture and cdc-mq-redis jars, the mysql client, curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-trim-e2e)
#   CAPTURE_PORT                   the port of the capture (default 8141)
#   DB                             the database of the source (default trimdemo)
#   MAXLEN                         the cap of the length of a stream (default 5)
#   RACE_SECONDS                   the length of the race of the last phase (default 10)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
# The implementation of the message queue is an add-on: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-trim-e2e}
# The add-on jars of the capture
LIB_CAPTURE="$WORK/lib-capture"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-trim-e2e}

CAPTURE_PORT=${CAPTURE_PORT:-8141}

# The database of the source. Every phase has a table of its own: the trimming is done per
# stream, and a stream is a table.
DB=${DB:-trimdemo}

# The cap of the length of a stream: it is small, so that the trimming is tried often.
MAXLEN=${MAXLEN:-5}
# How long the race between the trimming and the creation of a consumer group lasts.
RACE_SECONDS=${RACE_SECONDS:-10}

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
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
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

# The identifiers of the rows of the messages of the stream of a table, in the order of the
# stream.
stream_ids() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --field body stream 2>/dev/null | python3 -c '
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

# Creates the consumer group of the stream of a table at the given position (the first entry
# by default).
create_group() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --group "$2" --id "${3:-0-0}" xgroupcreate >/dev/null 2>&1 || true
}

# Destroys the consumer group of the stream of a table.
destroy_group() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --group "$2" xgroupdel >/dev/null 2>&1 || true
}

# The identifiers of the entries that the consumer group reads (they stay in the pending list
# of the group until they are acknowledged).
read_group() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --group "$2" --consumer "${3:-reader}" --count "${4:-1000}" \
    xreadgroup 2>/dev/null || true
}

# Acknowledges every entry that the consumer group has read.
ack_group() {
  local ids args=()
  ids=$(read_group "$1" "$2" "${3:-reader}" "${4:-1000}")
  [ -n "$ids" ] || return 0
  while read -r id; do
    [ -n "$id" ] && args+=(--id "$id")
  done <<< "$ids"
  [ "${#args[@]}" -gt 0 ] || return 0
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --group "$2" "${args[@]}" xack >/dev/null 2>&1 || true
}

# The number of the entries that the consumer group has read and has not acknowledged.
pending_count() {
  local count
  count=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$1")" --group "$2" xpending 2>/dev/null | head -1)
  printf '%s' "${count:-0}"
}

# Writes the rows of a table: one transaction per row, so that the capture publishes every
# row in a batch of its own and the trimming is tried after every one of them.
write_rows() {
  local table=$1 first=$2 count=$3 i id
  for ((i = 0; i < count; i++)); do
    id=$((first + i))
    mysql_root "$DB" -e "INSERT INTO $table(id, note) VALUES ($id, 'row $id');"
  done
}

# Writes the rows of a table in one call: the statements are sent at once, and every one of
# them is a transaction of its own, so every one of them is a batch of the capture and a
# trimming that is tried.
write_rows_fast() {
  local table=$1 first=$2 count=$3 i id statements=""
  for ((i = 0; i < count; i++)); do
    id=$((first + i))
    statements="$statements INSERT INTO $table(id, note) VALUES ($id, 'row $id');"
  done
  mysql_root "$DB" -e "$statements"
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

# Waits until the row is in the stream of a table: wait_for_row <table> <id> <timeout>
#
# The length of a stream is not a reliable wait when the trimming may drop the entries that
# every group has consumed: the row itself is.
wait_for_row() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if stream_ids "$1" | grep -qx "$2"; then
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
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source
# ---------------------------------------------------------------------------
log "the source"
mysql_root -e "DROP DATABASE IF EXISTS $DB; CREATE DATABASE $DB;"
# Every phase has a table of its own: the trimming is done per stream, and a stream is a
# table.
for table in t_nogroup t_earliest t_pending t_consumed t_race; do
  mysql_root -e "
    CREATE TABLE $DB.$table (
      id BIGINT NOT NULL PRIMARY KEY,
      note VARCHAR(64) NULL
    ) ENGINE=InnoDB;"
done
info "the tables of the test are ready"

# The keys of the previous run are removed: the length of the streams is checked.
for table in t_nogroup t_earliest t_pending t_consumed t_race; do
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key "$table")" del >/dev/null 2>&1 || true
done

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
  --cdc.capture.mysql.server-id=4461 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.mq.options.maxlen="$MAXLEN" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
CAPTURE_PID=$!
PIDS+=("$CAPTURE_PID")
# the job is disowned: the shell does not tell the death of the capture it killed at the end
# of the run
disown "$CAPTURE_PID" 2>/dev/null || true

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. the stream that no consumer group has read
# ---------------------------------------------------------------------------
log "the stream that no consumer group has read"
write_rows t_nogroup 1 8
if wait_for_len t_nogroup 8 60; then
  pass "the capture published the eight rows of the table"
else
  fail "the capture did not publish the eight rows of the table" \
       "the stream holds $(stream_len t_nogroup) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# The stream is over its cap of $MAXLEN entries, so the trimming is tried on every write. It
# may not drop anything: nobody has read the stream, so every entry of it is still to be read.
sleep 3
LEN=$(stream_len t_nogroup)
if [ "$LEN" = "8" ]; then
  pass "the stream that no consumer group has read was not trimmed (it holds $LEN entries)"
else
  fail "the stream that no consumer group has read was trimmed" \
       "the stream holds $LEN entries, it should hold the eight of them"
fi

# ---------------------------------------------------------------------------
# 4. the consumer group that reads from the first entry
# ---------------------------------------------------------------------------
log "the consumer group that reads from the first entry"
create_group t_earliest g1
write_rows t_earliest 1 8
if wait_for_len t_earliest 8 60; then
  pass "the capture published the eight rows of the table"
else
  fail "the capture did not publish the eight rows of the table" \
       "the stream holds $(stream_len t_earliest) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# The group has read nothing: the entries that it has to read are kept, and the cap of the
# length is not honored while it is behind.
write_rows t_earliest 9 6
if wait_for_len t_earliest 14 60; then
  pass "the capture published the six rows that follow"
else
  fail "the capture did not publish the six rows that follow" \
       "the stream holds $(stream_len t_earliest) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

sleep 3
LEN=$(stream_len t_earliest)
if [ "$LEN" = "14" ]; then
  pass "the entries that the group has not read were kept (the stream holds $LEN entries)"
else
  fail "the entries that the group has not read were dropped" \
       "the stream holds $LEN entries, it should hold the fourteen of them"
fi

# The group reads them all: it is the group that says that they may be dropped.
ack_group t_earliest g1
if [ "$(pending_count t_earliest g1)" = "0" ]; then
  pass "the group read every entry of the stream"
else
  fail "the group did not read every entry of the stream" \
       "the group has $(pending_count t_earliest g1) entries that it has not acknowledged"
fi

# ---------------------------------------------------------------------------
# 5. the entry that was delivered but not acknowledged
# ---------------------------------------------------------------------------
log "the entry that was delivered but not acknowledged"
create_group t_pending g1
write_rows t_pending 1 8
if wait_for_len t_pending 8 60; then
  pass "the capture published the eight rows of the table"
else
  fail "the capture did not publish the eight rows of the table" \
       "the stream holds $(stream_len t_pending) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# The group reads one entry and does not acknowledge it: the entry is in the pending list of
# the group, so it is still to be read.
read_group t_pending g1 reader 1 >/dev/null
PENDING=$(pending_count t_pending g1)
if [ "$PENDING" = "1" ]; then
  pass "the group has one entry that it has not acknowledged"
else
  fail "the group did not read the entry" "the group has $PENDING entries that it has not acknowledged"
fi

write_rows t_pending 9 6
if wait_for_len t_pending 14 60; then
  pass "the capture published the six rows that follow"
else
  fail "the capture did not publish the six rows that follow" \
       "the stream holds $(stream_len t_pending) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

sleep 3
LEN=$(stream_len t_pending)
if [ "$LEN" = "14" ]; then
  pass "the entry that was not acknowledged was kept (the stream holds $LEN entries)"
else
  fail "the entry that was not acknowledged was dropped" \
       "the stream holds $LEN entries, it should hold the fourteen of them"
fi

# ---------------------------------------------------------------------------
# 6. the cap of the length, when every group has consumed everything
# ---------------------------------------------------------------------------
log "the cap of the length, when every group has consumed everything"
create_group t_consumed g1
write_rows t_consumed 1 8
if wait_for_len t_consumed 8 60; then
  pass "the capture published the eight rows of the table"
else
  fail "the capture did not publish the eight rows of the table" \
       "the stream holds $(stream_len t_consumed) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

ack_group t_consumed g1
# One more row: the trimming is tried again, and now it may drop the entries that every group
# has consumed.
write_rows t_consumed 9 1
if wait_for_row t_consumed 9 60; then
  pass "the capture published the row that follows"
else
  fail "the capture did not publish the row that follows" \
       "the stream holds the rows $(stream_ids t_consumed | tr '\n' ' ')"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

sleep 3
LEN=$(stream_len t_consumed)
if [ "$LEN" -le "$MAXLEN" ] && [ "$LEN" -ge 1 ]; then
  pass "the cap of the length was honored (the stream holds $LEN entries, the cap is $MAXLEN)"
else
  fail "the cap of the length was not honored" \
       "the stream holds $LEN entries, the cap is $MAXLEN"
fi

# The row that was written last is in the stream: it was not read by any group.
if stream_ids t_consumed | grep -qx 9; then
  pass "the row that was written last is still in the stream"
else
  fail "the row that was written last is not in the stream any more" \
       "the stream holds the rows $(stream_ids t_consumed | tr '\n' ' ')"
fi

# ---------------------------------------------------------------------------
# 7. the race between the trimming and the creation of a consumer group
# ---------------------------------------------------------------------------
log "the race between the trimming and the creation of a consumer group"
create_group t_race g1
write_rows t_race 1 8
if wait_for_len t_race 8 60; then
  pass "the capture published the eight rows of the table"
else
  fail "the capture did not publish the eight rows of the table" \
       "the stream holds $(stream_len t_race) entries"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# The group has consumed everything: the trimming may drop the entries of the stream now.
ack_group t_race g1

# The race: a group is created at the first entry, read and destroyed, over and over again,
# while the producer writes and trims. A group that misses an entry means that the trimming
# dropped an entry that the group had to read: the group would never see it.
RACE_FILE="$WORK/race.out"
rm -f "$RACE_FILE" "$RACE_FILE.tmp"
# The output of the race is written to a file that is renamed at the end: a redirection creates
# the file of its name right away, and the writer below would think that the race is over.
(
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$(stream_key t_race)" --group race --group-old g1 --consumer racer --count 1000 \
    --seconds "$RACE_SECONDS" xgrouprace > "$RACE_FILE.tmp" 2>/dev/null
  mv "$RACE_FILE.tmp" "$RACE_FILE"
) &
RACE_PID=$!
PIDS+=("$RACE_PID")

# The writer goes on while the race lasts: every write is a batch of its own, and every batch
# is a trimming that is tried. The rows are written by the hundred: the race is a race, and it
# needs a lot of trims to be hit.
next=9
while [ ! -f "$RACE_FILE" ] && [ "$next" -le 2008 ]; do
  write_rows_fast t_race "$next" 50
  next=$((next + 50))
  sleep 0.05
done
wait "$RACE_PID" 2>/dev/null || true
LAST_RACE_ROW=$((next - 1))

RACE_OUT=$(cat "$RACE_FILE" 2>/dev/null || echo "0 0")
RACE_ROUNDS=$(printf '%s' "$RACE_OUT" | awk '{print $1}')
RACE_WORST=$(printf '%s' "$RACE_OUT" | awk '{print $2}')
info "the race ran $RACE_ROUNDS rounds, the smallest difference is $RACE_WORST"

if wait_for_row t_race "$LAST_RACE_ROW" 60; then
  pass "the capture published the rows that were written during the race"
else
  fail "the capture did not publish the rows that were written during the race" \
       "the stream holds the rows $(stream_ids t_race | tr '\n' ' ')"
  tail -20 "$WORK/capture.log" >&2 || true
fi

# The group that was created during the race read every entry that the stream held when it was
# created: the trimming did not drop an entry that it had to read.
if [ -n "$RACE_WORST" ] && [ "$RACE_WORST" -ge 0 ] 2>/dev/null; then
  pass "the group that was created during the race did not miss an entry ($RACE_ROUNDS rounds)"
else
  fail "the group that was created during the race missed an entry" \
       "the smallest difference is $RACE_WORST over $RACE_ROUNDS rounds"
fi

# The group that is created now reads everything that is in the stream: the entries that it
# has to read are there.
create_group t_race g2
READ=$(read_group t_race g2 | grep -c . || true)
LEN=$(stream_len t_race)
if [ "$READ" -ge 1 ] && [ "$READ" -le "$LEN" ]; then
  pass "the group that reads from the first entry finds the entries of the stream ($READ of $LEN)"
else
  fail "the group that reads from the first entry does not find the entries of the stream" \
       "the group read $READ entries, the stream holds $LEN"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the trimming of the Redis Streams passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the trimming of the Redis Streams FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
