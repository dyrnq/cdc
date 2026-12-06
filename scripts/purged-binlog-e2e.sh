#!/usr/bin/env bash
#
# The end-to-end verification of the policy of a purged binlog.
#
#   ./scripts/purged-binlog-e2e.sh
#
# What it verifies:
#   1. the policy 'fail' (the default): the capture refuses to start when the binlog file of its
#      start position is not on the source any more: the process exits with a non-zero status, the
#      log says that the start position is not on the source any more, and the capture does not
#      fall back to the current position of the source;
#   2. the policy 'earliest': the capture starts at the oldest binlog file the source still has, the
#      log says so, the capture goes on and publishes the rows that are written after it started -
#      and the rows of the window (the ones that were written between the recorded position and the
#      purge) are not published;
#   3. the policy 'latest': the capture starts at the current position of the source, the log says
#      so, the capture goes on and publishes the rows that are written after it started - and the
#      rows of the window are not published;
#   4. the HA mode: the leader of a group of two captures is killed, the standby takes over and
#      applies the same policy: it does not misjudge the position, and it does not silently start
#      at the latest and lose the window.
#
# The check of the start position is done in the file/pos mode: in the GTID mode the position is a
# set of transactions and not a file. The source of the test is started without the GTID mode of
# MySQL, so the capture reads the binlog in the file/pos mode.
#
# The source is a MySQL of its own: the test purges the binary logs of the source, and the MySQL
# of the machine may hold something that must not be purged.
#
# The implementation of the message queue and the backend of the HA mode are add-on jars: they are
# dropped into the lib/ directory of the capture, which is what the launcher puts on the
# classpath.
#
# It needs: docker, the mysql client, curl, python3, a running Redis on 127.0.0.1:6379 and the
# built jars (cdc-capture, cdc-mq-redis, cdc-ha-redis).
#
# The environment:
#   MYSQL_IMAGE             the image of the source (default mysql:8.0.46)
#   MYSQL_REGISTRY          the registry of the image (default: none - the CI has Docker Hub; the
#                           machines without it use 192.168.6.130:5000/library)
#   MYSQL_CONTAINER         the container of the source (default cdc-purged-mysql)
#   MYSQL_PORT              the port of the source (default: a free port)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source (default root/root)
#   REDIS_HOST, REDIS_PORT  the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX            the prefix of the keys of the queue (default cdc-purged-e2e-<stamp>)
#   HA_LEASE_MS             the lease of the election of the HA mode (default 8000)
#   MYSQL_HOST              the host of the source (default 127.0.0.1)
#   DB, TABLE               the schema and the table of the test (default purged/t_order)
#   ROW_FIRST, ROW_WINDOW, ROW_EARLIEST, ROW_LATEST
#                           the order numbers of the rows of the single capture (default P1, P2,
#                           P3, P4)
#   ROW_HA_FAIL, ROW_HA_EARLIEST, ROW_HA_WINDOW, ROW_HA_TAKEOVER
#                           the order numbers of the rows of the HA mode (default H1, H2, H3, H4)
#   WORK                    the directory of the logs and of the working files (default
#                           /tmp/cdc-purged-binlog-e2e)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
# The implementation of the message queue is an add-on, and so is the backend of the HA mode.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
HA_JAR="$ROOT/cdc-ha-redis/target/cdc-ha-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/matrix-common.sh
. "$ROOT/scripts/lib/matrix-common.sh"

WORK=${WORK:-/tmp/cdc-purged-binlog-e2e}
# The add-on jars: one directory for the captures that are alone, one for the captures of the HA
# mode (the backend of the election is only needed there).
LIB_ALONE="$WORK/lib-alone"
LIB_HA="$WORK/lib-ha"
# The file of the offset of the captures that are alone, and the copy of it that holds the
# position of the purged binlog (every policy starts from it).
OFFSET_FILE="$WORK/offset.json"
OFFSET_PURGED="$WORK/offset-purged.json"
# The file of the checks
CHECKS="$WORK/checks.tsv"

# The source: a MySQL of its own, because the test purges its binary logs.
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql:8.0.46}
# The registry of the image: it is empty when the machine has Docker Hub (the CI), and it is the
# internal one on the machines that do not have it. The name of the image that is given as it is
# (with its registry) is used as it is.
MYSQL_REGISTRY=${MYSQL_REGISTRY:-}
if [ -n "$MYSQL_REGISTRY" ] && [ "${MYSQL_IMAGE#*/}" = "$MYSQL_IMAGE" ]; then
  MYSQL_IMAGE="${MYSQL_REGISTRY%/}/$MYSQL_IMAGE"
fi
MYSQL_CONTAINER=${MYSQL_CONTAINER:-cdc-purged-mysql}
# The source of the run: it is the MySQL of the container above, and not the one of the machine.
MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
# The flags of the source: the binary log is on, in the row format, with the whole image of the
# row. The GTID mode of MySQL is off: the position of the capture is a file and a position, and
# not a set of transactions (the check of a purged binlog is done in the file/pos mode).
MYSQL_FLAGS=(--server-id=1 --binlog-format=ROW --binlog-row-image=FULL --log-bin=binlog)

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
# The prefix of the keys of this run: it isolates the runs that share one Redis.
REDIS_PREFIX=${REDIS_PREFIX:-"cdc-purged-e2e-$$-$(date +%s):"}

# The lease of the election of the HA mode: it bounds the failover, and the test purges the
# binary logs while the leader is dead. The purge has to happen before the standby takes over.
HA_LEASE_MS=${HA_LEASE_MS:-8000}

# The database and the table of the test
DB=${DB:-purged}
TABLE=${TABLE:-t_order}

# The rows of the test: the first one is published before the purge, the second one is the row of
# the window (it is written after the recorded position and before the purge), the ones of the
# phases are written after the capture started.
ROW_FIRST=${ROW_FIRST:-P1}
ROW_WINDOW=${ROW_WINDOW:-P2}
ROW_EARLIEST=${ROW_EARLIEST:-P3}
ROW_LATEST=${ROW_LATEST:-P4}
ROW_HA_FAIL=${ROW_HA_FAIL:-H1}
ROW_HA_EARLIEST=${ROW_HA_EARLIEST:-H2}
ROW_HA_WINDOW=${ROW_HA_WINDOW:-H3}
ROW_HA_TAKEOVER=${ROW_HA_TAKEOVER:-H4}

# The messages that the log of the capture has to hold
MSG_PURGED="The start position of the capture is not on the source any more"
MSG_EARLIEST="the capture starts at the oldest binlog file of the source"
MSG_LATEST="the capture starts at the current position of the source"

CELL_FAILED=0
PIDS=()

# The ports of the run: the source and the captures of the phases. The ports of the machine
# (3306, 6379, ...) are taken, so the run takes free ones.
read -r PORT_RECORD PORT_FAIL PORT_EARLIEST PORT_LATEST PORT_HA_A PORT_HA_B \
  <<< "$(free_ports 6)"
MYSQL_PORT=${MYSQL_PORT:-$(free_ports 1)}

# ---------------------------------------------------------------------------
# the helpers
# ---------------------------------------------------------------------------

# The body of the messages of the table of the test, one per line: stream_bodies [prefix]
stream_bodies() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "${1:-$REDIS_PREFIX}flink.$DB.$TABLE" --field body stream 2>/dev/null || true
}

# Whether the row of the given order_no has been published: published <order_no> [prefix]
published() {
  local bodies
  bodies=$(stream_bodies "${2:-}")
  case "$bodies" in
    *"\"order_no\":\"$1\""*) return 0 ;;
    *) return 1 ;;
  esac
}

# Waits until the row of the given order_no has been published: wait_for_row <order_no> <timeout>
wait_for_row() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if published "$1" "${3:-}"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Whether the process still runs: a process that exited and was not reaped is a zombie, and it
# does not run any more.
process_running() {
  local pid="$1" state
  [ -d "/proc/$pid" ] || return 1
  state=$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null || true)
  [ "$state" != "Z" ]
}

# Waits until the process exits: wait_for_exit <pid> <timeout>
wait_for_exit() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    process_running "$1" || return 0
    sleep 1
  done
  return 1
}

# The exit code of a process that exited: exit_code <pid>
#
# The status is left in EXIT_CODE and not echoed: the wait is done in the shell itself, a command
# substitution would run it in a subshell that does not always know the job any more.
#
# The process has to be a child of the shell: a process that was disowned is not waited for any
# more, and the code is then unknown (127).
exit_code() {
  EXIT_CODE=0
  wait "$1" 2>/dev/null || EXIT_CODE=$?
  if [ "$EXIT_CODE" -eq 127 ] || [ "$EXIT_CODE" -lt 0 ]; then
    # bash does not know the job any more (127) or has nothing to wait for (-1): the status of
    # the process is then unknown.
    EXIT_CODE="unknown"
  fi
}

# Waits until the log holds a text: wait_for_log <log> <text> <timeout>
wait_for_log() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if grep -qF "$2" "$1" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Stops a capture: stop_capture <pid>
#
# The process is disowned before it is stopped: the shell does not have to report the death of a
# job that the test killed on purpose.
stop_capture() {
  local pid="$1" deadline
  disown "$pid" 2>/dev/null || true
  kill -TERM "$pid" 2>/dev/null || true
  deadline=$(( $(date +%s) + 30 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    process_running "$pid" || return 0
    sleep 1
  done
  kill -9 "$pid" 2>/dev/null || true
  return 0
}

# The role of a replica of the HA mode: leader / standby / unreachable
role_of() {
  local role
  role=$(json_get "localhost:$1/status" ha.role)
  [ -n "$role" ] || role="unreachable"
  echo "$role"
}

# Waits until the election of the HA mode has settled: exactly one of the two replicas is the
# leader. The roles are in ROLE_A and ROLE_B.
wait_for_election() {
  local deadline=$(( $(date +%s) + $3 ))
  ROLE_A=""
  ROLE_B=""
  while [ "$(date +%s)" -lt "$deadline" ]; do
    ROLE_A=$(role_of "$1")
    ROLE_B=$(role_of "$2")
    if { [ "$ROLE_A" = "leader" ] && [ "$ROLE_B" = "standby" ]; } \
       || { [ "$ROLE_A" = "standby" ] && [ "$ROLE_B" = "leader" ]; }; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Writes a row of the table of the test: insert_row <order_no>
insert_row() {
  mysql_root "$DB" -e "INSERT INTO $TABLE(order_no) VALUES ('$1');"
}

# The position of the offset file of the captures that are alone: offset_position
offset_position() {
  python3 -c '
import json, sys
try:
    with open(sys.argv[1]) as f:
        offset = json.load(f)
except Exception:
    sys.exit(0)
file = offset.get("file") or ""
position = offset.get("position") or 0
if file and position > 0:
    print("%s:%s" % (file, position))
' "$OFFSET_FILE" 2>/dev/null || true
}

# The binary logs of the source, one per line: binlog_files
binlog_files() {
  mysql_root -N -B -e "SHOW BINARY LOGS" 2>/dev/null | awk '{print $1}' || true
}

# Purges the binary logs of the source: the file that is given and everything before it is
# removed. The source is rotated first, so that there is always a file to purge to.
purge_binlogs() {
  local target
  if ! mysql_root -e "FLUSH BINARY LOGS;" 2>/dev/null; then
    echo ""
    return 0
  fi
  target=$(binlog_files | tail -1)
  if [ -z "$target" ]; then
    echo ""
    return 0
  fi
  if ! mysql_root -e "PURGE BINARY LOGS TO '$target';" 2>/dev/null; then
    echo ""
    return 0
  fi
  echo "$target"
}

# The position of the shared offset of the HA mode: shared_position <prefix>
shared_position() {
  local key="$1cdc:offset:$MYSQL_HOST:$MYSQL_PORT"
  local file position
  file=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$key" --field file hget 2>/dev/null || true)
  position=$(python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$key" --field position hget 2>/dev/null || true)
  if [ -n "$file" ]; then
    echo "$file:$position"
  fi
}

# Starts a capture that is alone: start_capture <port> <server-id> <log> [options...]
#
# The pid of the capture is in LAST_PID.
start_capture() {
  local port="$1" server_id="$2" log="$3"
  shift 3
  local args=(
    --server.port="$port"
    --cdc.capture.mysql.host="$MYSQL_HOST"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$MYSQL_ROOT_USER"
    --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD"
    --cdc.capture.mysql.server-id="$server_id"
    --cdc.capture.mysql.include-databases="$DB"
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX"
    # the offset of a capture that is alone lives in a file of its own
    --cdc.capture.offset-store=file
    "--cdc.capture.offset-options.path=$OFFSET_FILE"
  )
  args+=("$@")
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_ALONE" "$CAPTURE_LAUNCHER" "${args[@]}" > "$log" 2>&1 &
  LAST_PID=$!
  PIDS+=("$LAST_PID")
}

# Starts a replica of the HA mode: start_capture_ha <port> <server-id> <log> <prefix> [options...]
#
# The pid of the replica is in LAST_PID.
start_capture_ha() {
  local port="$1" server_id="$2" log="$3" prefix="$4"
  shift 4
  local args=(
    --server.port="$port"
    --cdc.capture.mysql.host="$MYSQL_HOST"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$MYSQL_ROOT_USER"
    --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD"
    --cdc.capture.mysql.server-id="$server_id"
    --cdc.capture.mysql.include-databases="$DB"
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$prefix"
    # the HA mode: the election and the shared offset are in the same Redis
    --cdc.capture.ha.elector=redis
    --cdc.capture.offset-store=redis
    "--cdc.capture.offset-options.host=$REDIS_HOST"
    "--cdc.capture.offset-options.port=$REDIS_PORT"
    "--cdc.capture.offset-options.key-prefix=$prefix"
    "--cdc.capture.ha.options.host=$REDIS_HOST"
    "--cdc.capture.ha.options.port=$REDIS_PORT"
    "--cdc.capture.ha.options.key-prefix=$prefix"
    "--cdc.capture.ha.lock-name=cdc-purged-e2e"
    # the lease of the election bounds the failover: the standby takes over when it expires
    "--cdc.capture.ha.options.lease-ms=$HA_LEASE_MS"
    "--cdc.capture.ha.retry-interval=1000"
    "--cdc.capture.ha.lease-check-interval=1000"
  )
  args+=("$@")
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_HA" "$CAPTURE_LAUNCHER" "${args[@]}" > "$log" 2>&1 &
  LAST_PID=$!
  PIDS+=("$LAST_PID")
}

# The keys of the run are removed from the Redis: the prefix of the run is unique, and the Redis of
# the machine is shared with the other tests.
redis_cleanup() {
  [ -n "${REDIS_PREFIX:-}" ] || return 0
  python3 - "$REDIS_SCRIPT" "$REDIS_HOST" "$REDIS_PORT" "$REDIS_PREFIX" >/dev/null 2>&1 <<'PY' || true
import importlib.util
import sys

path, host, port, prefix = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
spec = importlib.util.spec_from_file_location("redis_stream", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
connection = module.Connection(host, port, "", "", 0, 5.0)
cursor = "0"
while True:
    cursor, keys = connection.command("SCAN", cursor, "MATCH", prefix + "*", "COUNT", "500")
    if keys:
        connection.command("DEL", *keys)
    if cursor == "0":
        break
connection.close()
PY
}

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    disown "$pid" 2>/dev/null || true
    kill -9 "$pid" 2>/dev/null || true
  done
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
  redis_cleanup
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_ALONE" "$LIB_HA"
: > "$CHECKS"
for jar in "$CAPTURE_JAR" "$MQ_JAR" "$HA_JAR"; do
  if [ ! -f "$jar" ]; then
    fail "the jar is missing" "$jar, run './mvnw clean install' first"
    exit 1
  fi
done
cp "$MQ_JAR" "$LIB_ALONE/"
cp "$MQ_JAR" "$LIB_HA/"
cp "$HA_JAR" "$LIB_HA/"
for tool in docker mysql curl python3; do
  command -v "$tool" >/dev/null || {
    fail "the $tool is missing" "the test needs it"
    exit 1
  }
done
if ! python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1; then
  fail "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" \
       "the Redis of the queue is needed"
  exit 1
fi
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source
# ---------------------------------------------------------------------------
log "the source (a MySQL of the image $MYSQL_IMAGE)"
docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
docker run -d --name "$MYSQL_CONTAINER" \
  -p "$MYSQL_PORT:3306" \
  -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
  "$MYSQL_IMAGE" "${MYSQL_FLAGS[@]}" >/dev/null \
  || {
    fail "the source did not start" \
         "the image $MYSQL_IMAGE could not be pulled or run"
    exit 1
  }

# The server needs a moment before it accepts the connections: the first start writes the data
# directory.
deadline=$(( $(date +%s) + 180 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  if mysql_root -e "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
if ! mysql_root -e "SELECT 1" >/dev/null 2>&1; then
  fail "the source did not become ready on $MYSQL_HOST:$MYSQL_PORT" \
       "the server of the source did not answer"
  exit 1
fi
info "the source is a MySQL $(mysql_root -N -B -e 'SELECT VERSION();' | tr -d '\r')"

# The table of the test: a key and a text that tells the row from the others.
mysql_root -e "
  DROP DATABASE IF EXISTS $DB;
  CREATE DATABASE $DB;
  CREATE TABLE $DB.$TABLE (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    order_no VARCHAR(64) NOT NULL
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE is ready"

# ---------------------------------------------------------------------------
# 2. the capture that records the position
# ---------------------------------------------------------------------------
log "the capture that records the position"
start_capture "$PORT_RECORD" 4401 "$WORK/record.log"
RECORD_PID=$LAST_PID
if wait_for_ready "$PORT_RECORD" 120; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/record.log"
  tail -30 "$WORK/record.log" >&2 || true
  exit 1
fi

insert_row "$ROW_FIRST"
if wait_for_row "$ROW_FIRST" 60; then
  pass "the capture published the row $ROW_FIRST"
else
  fail "the capture did not publish the row $ROW_FIRST" "the stream of the table is empty"
  tail -30 "$WORK/record.log" >&2 || true
  exit 1
fi

# The offset is written after the delivery of the batch: the test waits for it, so that the
# position it records is the one of the row that was published.
deadline=$(( $(date +%s) + 30 ))
POSITION=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  POSITION=$(offset_position)
  [ -n "$POSITION" ] && break
  sleep 1
done
if [ -n "$POSITION" ]; then
  pass "the capture recorded its offset ($POSITION)"
else
  fail "the capture did not record its offset" "the file of the offset is $OFFSET_FILE"
  tail -30 "$WORK/record.log" >&2 || true
  exit 1
fi

stop_capture "$RECORD_PID"
info "the capture is stopped, the recorded position is $POSITION"

# ---------------------------------------------------------------------------
# 3. the purge
# ---------------------------------------------------------------------------
log "the window and the purge"
# The row of the window: it is written after the recorded position and before the purge, so it is
# in a binary log that is not on the source any more when the capture starts again.
insert_row "$ROW_WINDOW"

PURGED_FILE="${POSITION%%:*}"
PURGE_TARGET=$(purge_binlogs)
info "the binary logs were purged to $PURGE_TARGET"
if [ -z "$PURGE_TARGET" ]; then
  fail "the binary logs of the source were not purged" "the source did not accept the purge"
  exit 1
fi
if binlog_files | grep -qx "$PURGED_FILE"; then
  fail "the binary log of the recorded position is still on the source" \
       "the file $PURGED_FILE is still there: the purge did not remove it"
  exit 1
fi
pass "the binary log of the recorded position ($PURGED_FILE) is not on the source any more"

# The position of the purge is kept: every policy starts from it.
cp "$OFFSET_FILE" "$OFFSET_PURGED"

# ---------------------------------------------------------------------------
# 4. the policy 'fail' (the default)
# ---------------------------------------------------------------------------
log "the policy 'fail' (the default)"
cp "$OFFSET_PURGED" "$OFFSET_FILE"
BEFORE=$(stream_bodies | grep -c . || true)
start_capture "$PORT_FAIL" 4402 "$WORK/fail.log"
FAIL_PID=$LAST_PID

if wait_for_exit "$FAIL_PID" 120; then
  exit_code "$FAIL_PID"
  RC=$EXIT_CODE
  if [ "$RC" != "0" ] && [ "$RC" != "unknown" ]; then
    pass "the capture refuses to start (the exit code is $RC)"
  else
    fail "the capture did not refuse to start" "the process exited with the code $RC"
  fi
else
  fail "the capture did not stop" "the capture is still running: it did not refuse to start"
  stop_capture "$FAIL_PID"
fi

if grep -qF "$MSG_PURGED" "$WORK/fail.log"; then
  pass "the log says that the start position is not on the source any more"
else
  fail "the log does not say that the start position is not on the source any more" \
       "the text '$MSG_PURGED' is not in $WORK/fail.log"
  tail -30 "$WORK/fail.log" >&2 || true
fi

if grep -qF "$MSG_LATEST" "$WORK/fail.log"; then
  fail "the capture fell back to the current position of the source" \
       "the text '$MSG_LATEST' is in $WORK/fail.log"
else
  pass "the capture did not fall back to the current position of the source"
fi

AFTER=$(stream_bodies | grep -c . || true)
if [ "$BEFORE" = "$AFTER" ]; then
  pass "the capture published nothing"
else
  fail "the capture published something" "the stream holds $AFTER messages, it held $BEFORE"
fi

# ---------------------------------------------------------------------------
# 5. the policy 'earliest'
# ---------------------------------------------------------------------------
log "the policy 'earliest'"
cp "$OFFSET_PURGED" "$OFFSET_FILE"
start_capture "$PORT_EARLIEST" 4403 "$WORK/earliest.log" \
  --cdc.capture.purged-binlog-policy=earliest
EARLIEST_PID=$LAST_PID

if wait_for_ready "$PORT_EARLIEST" 120; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/earliest.log"
  tail -30 "$WORK/earliest.log" >&2 || true
  stop_capture "$EARLIEST_PID"
  exit 1
fi

if grep -qF "$MSG_EARLIEST" "$WORK/earliest.log"; then
  pass "the log says that the capture starts at the oldest binlog file of the source"
else
  fail "the log does not say that the capture starts at the oldest binlog file of the source" \
       "the text '$MSG_EARLIEST' is not in $WORK/earliest.log"
  tail -30 "$WORK/earliest.log" >&2 || true
fi

insert_row "$ROW_EARLIEST"
if wait_for_row "$ROW_EARLIEST" 60; then
  pass "the capture published the row $ROW_EARLIEST"
else
  fail "the capture did not publish the row $ROW_EARLIEST" "the row is not in the stream"
  tail -30 "$WORK/earliest.log" >&2 || true
fi

if published "$ROW_WINDOW"; then
  fail "the capture published the row of the window" \
       "the row $ROW_WINDOW is in the stream: the increments of the window were not lost"
else
  pass "the capture did not publish the row of the window ($ROW_WINDOW)"
fi
stop_capture "$EARLIEST_PID"

# ---------------------------------------------------------------------------
# 6. the policy 'latest'
# ---------------------------------------------------------------------------
log "the policy 'latest'"
cp "$OFFSET_PURGED" "$OFFSET_FILE"
start_capture "$PORT_LATEST" 4404 "$WORK/latest.log" \
  --cdc.capture.purged-binlog-policy=latest
LATEST_PID=$LAST_PID

if wait_for_ready "$PORT_LATEST" 120; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/latest.log"
  tail -30 "$WORK/latest.log" >&2 || true
  stop_capture "$LATEST_PID"
  exit 1
fi

if grep -qF "$MSG_LATEST" "$WORK/latest.log"; then
  pass "the log says that the capture starts at the current position of the source"
else
  fail "the log does not say that the capture starts at the current position of the source" \
       "the text '$MSG_LATEST' is not in $WORK/latest.log"
  tail -30 "$WORK/latest.log" >&2 || true
fi

insert_row "$ROW_LATEST"
if wait_for_row "$ROW_LATEST" 60; then
  pass "the capture published the row $ROW_LATEST"
else
  fail "the capture did not publish the row $ROW_LATEST" "the row is not in the stream"
  tail -30 "$WORK/latest.log" >&2 || true
fi

if published "$ROW_WINDOW"; then
  fail "the capture published the row of the window" \
       "the row $ROW_WINDOW is in the stream: the increments of the window were not lost"
else
  pass "the capture did not publish the row of the window ($ROW_WINDOW)"
fi
stop_capture "$LATEST_PID"

# ---------------------------------------------------------------------------
# 7. the HA mode: the takeover applies the same policy
# ---------------------------------------------------------------------------
log "the HA mode: the takeover of the leader applies the policy 'fail'"
HA_PREFIX_FAIL="${REDIS_PREFIX}ha-fail:"
start_capture_ha "$PORT_HA_A" 4411 "$WORK/ha-fail-a.log" "$HA_PREFIX_FAIL" \
  --cdc.capture.purged-binlog-policy=fail
HA_A_PID=$LAST_PID
start_capture_ha "$PORT_HA_B" 4412 "$WORK/ha-fail-b.log" "$HA_PREFIX_FAIL" \
  --cdc.capture.purged-binlog-policy=fail
HA_B_PID=$LAST_PID

if wait_for_election "$PORT_HA_A" "$PORT_HA_B" 60; then
  pass "exactly one of the replicas is the leader"
else
  fail "the election did not settle" "A=$ROLE_A, B=$ROLE_B"
  exit 1
fi

if [ "$ROLE_A" = "leader" ]; then
  HA_LEADER_PORT=$PORT_HA_A; HA_LEADER_PID=$HA_A_PID
  HA_STANDBY_PORT=$PORT_HA_B; HA_STANDBY_PID=$HA_B_PID
  HA_STANDBY_LOG="$WORK/ha-fail-b.log"
else
  HA_LEADER_PORT=$PORT_HA_B; HA_LEADER_PID=$HA_B_PID
  HA_STANDBY_PORT=$PORT_HA_A; HA_STANDBY_PID=$HA_A_PID
  HA_STANDBY_LOG="$WORK/ha-fail-a.log"
fi
info "the leader is on port $HA_LEADER_PORT, the standby on port $HA_STANDBY_PORT"

insert_row "$ROW_HA_FAIL"
if wait_for_row "$ROW_HA_FAIL" 60 "$HA_PREFIX_FAIL"; then
  pass "the leader published the row $ROW_HA_FAIL"
else
  fail "the leader did not publish the row $ROW_HA_FAIL" "the row is not in the stream"
  tail -30 "$HA_STANDBY_LOG" >&2 || true
  exit 1
fi

# The leader writes its offset into the shared storage: the standby reads it back when it takes
# over.
deadline=$(( $(date +%s) + 30 ))
SHARED=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  SHARED=$(shared_position "$HA_PREFIX_FAIL")
  [ -n "$SHARED" ] && break
  sleep 1
done
if [ -n "$SHARED" ]; then
  pass "the leader wrote its offset into the shared storage ($SHARED)"
else
  fail "the leader did not write its offset into the shared storage" "the hash of the offset is empty"
  exit 1
fi

# The leader dies without any cleanup, and the binary logs are purged right away: the standby
# takes over when the lease of the election expires, and it finds a position that is not on the
# source any more.
log "killing the leader (SIGKILL) and purging the binary logs"
# The leader is disowned before it is killed: the shell does not have to report the death of a
# job that the test killed on purpose.
disown "$HA_LEADER_PID" 2>/dev/null || true
kill -9 "$HA_LEADER_PID" 2>/dev/null || true
PURGE_TARGET=$(purge_binlogs)
info "the binary logs were purged to $PURGE_TARGET"
if [ -z "$PURGE_TARGET" ]; then
  fail "the binary logs of the source were not purged" "the source did not accept the purge"
  exit 1
fi
if binlog_files | grep -qx "${SHARED%%:*}"; then
  fail "the binary log of the shared offset is still on the source" \
       "the file ${SHARED%%:*} is still there: the purge did not remove it"
  exit 1
fi
pass "the binary log of the shared offset (${SHARED%%:*}) is not on the source any more"

if wait_for_exit "$HA_STANDBY_PID" 120; then
  exit_code "$HA_STANDBY_PID"
  RC=$EXIT_CODE
  if [ "$RC" != "0" ] && [ "$RC" != "unknown" ]; then
    pass "the standby refuses to take over (the exit code is $RC)"
  else
    fail "the standby did not refuse to take over" "the process exited with the code $RC"
  fi
else
  fail "the standby did not stop" "the standby is still running: it did not apply the policy"
  stop_capture "$HA_STANDBY_PID"
fi

if grep -qF "$MSG_PURGED" "$HA_STANDBY_LOG"; then
  pass "the log of the standby says that the start position is not on the source any more"
else
  fail "the log of the standby does not say that the start position is not on the source any more" \
       "the text '$MSG_PURGED' is not in $HA_STANDBY_LOG"
  tail -30 "$HA_STANDBY_LOG" >&2 || true
fi

if grep -qF "$MSG_LATEST" "$HA_STANDBY_LOG"; then
  fail "the standby silently started at the current position of the source" \
       "the text '$MSG_LATEST' is in $HA_STANDBY_LOG"
else
  pass "the standby did not silently start at the current position of the source"
fi

# ---------------------------------------------------------------------------
# 8. the HA mode: the takeover of the leader applies the policy 'earliest'
# ---------------------------------------------------------------------------
log "the HA mode: the takeover of the leader applies the policy 'earliest'"
HA_PREFIX_EARLIEST="${REDIS_PREFIX}ha-earliest:"
start_capture_ha "$PORT_HA_A" 4421 "$WORK/ha-earliest-a.log" "$HA_PREFIX_EARLIEST" \
  --cdc.capture.purged-binlog-policy=earliest
HA_A_PID=$LAST_PID
start_capture_ha "$PORT_HA_B" 4422 "$WORK/ha-earliest-b.log" "$HA_PREFIX_EARLIEST" \
  --cdc.capture.purged-binlog-policy=earliest
HA_B_PID=$LAST_PID

if wait_for_election "$PORT_HA_A" "$PORT_HA_B" 60; then
  pass "exactly one of the replicas is the leader"
else
  fail "the election did not settle" "A=$ROLE_A, B=$ROLE_B"
  exit 1
fi

if [ "$ROLE_A" = "leader" ]; then
  HA_LEADER_PID=$HA_A_PID; HA_STANDBY_PID=$HA_B_PID; HA_STANDBY_LOG="$WORK/ha-earliest-b.log"
else
  HA_LEADER_PID=$HA_B_PID; HA_STANDBY_PID=$HA_A_PID; HA_STANDBY_LOG="$WORK/ha-earliest-a.log"
fi

insert_row "$ROW_HA_EARLIEST"
if wait_for_row "$ROW_HA_EARLIEST" 60 "$HA_PREFIX_EARLIEST"; then
  pass "the leader published the row $ROW_HA_EARLIEST"
else
  fail "the leader did not publish the row $ROW_HA_EARLIEST" "the row is not in the stream"
  tail -30 "$HA_STANDBY_LOG" >&2 || true
  exit 1
fi

deadline=$(( $(date +%s) + 30 ))
SHARED=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  SHARED=$(shared_position "$HA_PREFIX_EARLIEST")
  [ -n "$SHARED" ] && break
  sleep 1
done
if [ -n "$SHARED" ]; then
  pass "the leader wrote its offset into the shared storage ($SHARED)"
else
  fail "the leader did not write its offset into the shared storage" "the hash of the offset is empty"
  exit 1
fi

log "killing the leader (SIGKILL) and purging the binary logs"
# The leader is disowned before it is killed: the shell does not have to report the death of a
# job that the test killed on purpose.
disown "$HA_LEADER_PID" 2>/dev/null || true
kill -9 "$HA_LEADER_PID" 2>/dev/null || true
# The row of the window: it is written while nobody captures (the leader is dead and the standby
# has not taken over yet), and it is in a binary log that is purged right away. The new leader
# cannot publish it: it is lost.
insert_row "$ROW_HA_WINDOW"
PURGE_TARGET=$(purge_binlogs)
info "the binary logs were purged to $PURGE_TARGET"
if [ -z "$PURGE_TARGET" ]; then
  fail "the binary logs of the source were not purged" "the source did not accept the purge"
  exit 1
fi

# The standby takes over when the lease of the election expires, and it applies the policy of the
# group: it starts at the oldest binary log the source still has.
if wait_for_log "$HA_STANDBY_LOG" "$MSG_EARLIEST" 120; then
  pass "the standby starts at the oldest binlog file of the source"
else
  fail "the standby did not start at the oldest binlog file of the source" \
       "the text '$MSG_EARLIEST' is not in $HA_STANDBY_LOG"
  tail -30 "$HA_STANDBY_LOG" >&2 || true
  exit 1
fi

insert_row "$ROW_HA_TAKEOVER"
if wait_for_row "$ROW_HA_TAKEOVER" 60 "$HA_PREFIX_EARLIEST"; then
  pass "the new leader published the row $ROW_HA_TAKEOVER"
else
  fail "the new leader did not publish the row $ROW_HA_TAKEOVER" "the row is not in the stream"
  tail -30 "$HA_STANDBY_LOG" >&2 || true
fi

if published "$ROW_HA_WINDOW" "$HA_PREFIX_EARLIEST"; then
  fail "the new leader published the row of the window" \
       "the row $ROW_HA_WINDOW is in the stream: the increments of the window were not lost"
else
  pass "the new leader did not publish the row of the window ($ROW_HA_WINDOW)"
fi
stop_capture "$HA_STANDBY_PID"

# ---------------------------------------------------------------------------
# the summary
# ---------------------------------------------------------------------------
echo
if [ "$CELL_FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the purged-binlog policy passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the purged-binlog policy FAILED\033[0m (the logs are in %s)\n' "$WORK"
  # The checks that failed are listed with their detail: the file of the checks holds it.
  awk -F'\t' '$1 == "failed" { printf "    - %s: %s\n", $2, $3 }' "$CHECKS" 2>/dev/null || true
fi
exit "$CELL_FAILED"
