#!/usr/bin/env bash
#
# The chaos end-to-end test of the HA mode.
#
# It runs a write workload for ten minutes (by default) while the replicas of the capture are
# killed and restarted over and over again (the "jitter"), and while the schema of the table
# changes under the running stream. At the end the state of the source table is compared with the
# state the sink landed, and a summary report is rendered.
#
#   ./scripts/e2e-chaos.sh                          # 10 minutes
#   E2E_DURATION_SECONDS=120 ./scripts/e2e-chaos.sh  # a shorter run
#
# The pieces:
#   - two replicas of the capture (the HA mode, the jdbc backend: the named lock of MySQL and the
#     shared offset table);
#   - one sink that reads the stream of Redis the capture publishes into and logs every message
#     it handles;
#   - a writer that inserts, updates and deletes rows;
#   - a chaos loop that kills the leader (SIGKILL) and the standby (SIGTERM) and measures how
#     long the takeover takes;
#   - a schema loop that adds and drops a column and an index.
#
# The verification (scripts/e2e-report.py) is the point of the test: the capture delivers
# at-least-once, so duplicates are tolerated, but no row may be lost, no row may survive its
# deletion and no value may differ.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture and sink jars, the built cdc-ha-jdbc jar and python3.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
HA_JAR="$ROOT/cdc-ha-jdbc/target/cdc-ha-jdbc.jar"
# the implementation of the message queue is an add-on as well: no implementation of the queue is
# built in
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
REPORT="$ROOT/scripts/e2e-report.py"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-e2e-chaos}
# the backends of the HA mode are add-on jars, they are put into the lib/ directory of the capture
LIB_DIR="$WORK/lib"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

# the Redis that holds the stream the capture publishes into
REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_USERNAME=${REDIS_USERNAME:-}
REDIS_AUTH=${REDIS_AUTH:-}
REDIS_DB=${REDIS_DB:-0}
# the prefix of the keys of this run: it isolates the runs that share one Redis
REDIS_PREFIX=${REDIS_PREFIX:-"cdc-chaos-e2e-$$-$(date +%s):"}

PORT_A=${PORT_A:-8090}
PORT_B=${PORT_B:-8091}
SINK_PORT=${SINK_PORT:-8095}
SERVER_ID_A=${SERVER_ID_A:-10001}
SERVER_ID_B=${SERVER_ID_B:-10002}

# how long the workload runs (seconds)
DURATION=${E2E_DURATION_SECONDS:-600}
# the pause between two kills (seconds), the jitter of the chaos
CHAOS_MIN=${CHAOS_MIN_SECONDS:-20}
CHAOS_MAX=${CHAOS_MAX_SECONDS:-50}
# the pause between two schema changes (seconds)
SCHEMA_MIN=${SCHEMA_MIN_SECONDS:-45}
SCHEMA_MAX=${SCHEMA_MAX_SECONDS:-75}
# the pause between two write batches (seconds)
WRITE_INTERVAL=${WRITE_INTERVAL_SECONDS:-0.25}

# the columns of the table that are compared (the scratch column of the schema changes is not)
COLUMNS="id,order_no,amount,qty,note"

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$*"; FAILED=1; }

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

mysql_root() {
  mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASSWORD" "$@" 2>/dev/null
}

# the role of a replica: leader / standby / unreachable
role_of() {
  curl -s --max-time 3 "localhost:$1/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["ha"]["role"])' 2>/dev/null || echo "unreachable"
}

# an event of the chaos log: the action and its detail, tab separated
chaos_log() {
  printf '%s\t%s\n' "$1" "$2" >> "$WORK/chaos.log"
}

# a random decimal with four digits after the point
amount() {
  printf '%d.%04d' $((RANDOM % 100000)) $((RANDOM % 10000))
}

# a random line of a file (empty when the file is empty)
pick_line() {
  local file="$1" count n
  count=$(wc -l < "$file" 2>/dev/null || echo 0)
  [ "$count" -gt 0 ] || return 0
  n=$(( RANDOM % count + 1 ))
  sed -n "${n}p" "$file"
}

# ---------------------------------------------------------------------------
# the workload
# ---------------------------------------------------------------------------

# The writer: batches of inserts, then an update and a delete of a random row.
writer_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local list="$WORK/order_nos.txt"
  local seq=0 inserted=0 updated=0 deleted=0
  : > "$list"
  while [ "$(date +%s)" -lt "$end" ]; do
    seq=$(( seq + 1 ))
    local no1="W${seq}-1" no2="W${seq}-2" no3="W${seq}-3"
    local a1 a2 a3
    a1=$(amount); a2=$(amount); a3=$(amount)
    if mysql_root demo -e "
        INSERT INTO t_order(order_no,amount,qty,note) VALUES
          ('$no1',$a1,1,'n$seq-1'),
          ('$no2',$a2,2,'n$seq-2'),
          ('$no3',$a3,3,'n$seq-3');"; then
      inserted=$(( inserted + 3 ))
      printf '%s\n' "$no1" "$no2" "$no3" >> "$list"
    fi

    # an update of a random row (the values always change, so the row is really written)
    local target
    target=$(pick_line "$list")
    if [ -n "$target" ]; then
      local amt
      amt=$(amount)
      if mysql_root demo -e "UPDATE t_order SET amount=$amt, qty=qty+1 WHERE order_no='$target';"; then
        updated=$(( updated + 1 ))
      fi
    fi

    # a deletion of a random row
    target=$(pick_line "$list")
    if [ -n "$target" ]; then
      if mysql_root demo -e "DELETE FROM t_order WHERE order_no='$target';"; then
        deleted=$(( deleted + 1 ))
      fi
      grep -vxF "$target" "$list" > "$list.tmp" 2>/dev/null || true
      mv "$list.tmp" "$list"
    fi

    sleep "$WRITE_INTERVAL"
  done
  printf 'inserted=%s\nupdated=%s\ndeleted=%s\n' "$inserted" "$updated" "$deleted" > "$WORK/writer.stats"
}

# The schema loop: a column is added, an index is created on it, the index and the column are
# dropped again. Every step is a DDL that the capture has to notice.
schema_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local state=0 changes=0
  while [ "$(date +%s)" -lt "$end" ]; do
    sleep $(( SCHEMA_MIN + RANDOM % (SCHEMA_MAX - SCHEMA_MIN + 1) ))
    [ "$(date +%s)" -lt "$end" ] || break
    case "$state" in
      0)
        if mysql_root demo -e "ALTER TABLE t_order ADD COLUMN scratch VARCHAR(32) NULL;"; then
          changes=$(( changes + 1 ))
        fi
        ;;
      1)
        if mysql_root demo -e "ALTER TABLE t_order ADD INDEX idx_scratch (scratch);"; then
          changes=$(( changes + 1 ))
        fi
        ;;
      2)
        if mysql_root demo -e "ALTER TABLE t_order DROP INDEX idx_scratch;"; then
          changes=$(( changes + 1 ))
        fi
        ;;
      3)
        if mysql_root demo -e "ALTER TABLE t_order DROP COLUMN scratch;"; then
          changes=$(( changes + 1 ))
        fi
        ;;
    esac
    state=$(( (state + 1) % 4 ))
    printf '%s\n' "$changes" > "$WORK/schema.count"
  done
  printf '%s\n' "$changes" > "$WORK/schema.count"
}

# ---------------------------------------------------------------------------
# the chaos
# ---------------------------------------------------------------------------

# Starts a replica of the capture. The tag ("a" or "b") names the log and the pid file.
start_capture() {
  local tag="$1" port="$2" server_id="$3" log_file="$4"
  local args=(
    --server.port="$port"
    --cdc.capture.mysql.host="$MYSQL_HOST"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$CDC_USER"
    --cdc.capture.mysql.password="$CDC_PASSWORD"
    --cdc.capture.mysql.server-id="$server_id"
    --cdc.capture.mysql.include-databases=demo
    # the messages are published into a stream of Redis
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX"
    # the HA mode: the jdbc backend coordinates through the source MySQL
    --cdc.capture.ha.elector=jdbc
    --cdc.capture.offset-store=jdbc
    --cdc.capture.offset-options.schema=cdc
    --cdc.capture.offset-options.table=cdc_offset
    --cdc.capture.offset-options.auto-create=false
    # a fast takeover: the standby retries every second and the leader checks its lease every
    # two seconds
    --cdc.capture.ha.retry-interval=1000
    --cdc.capture.ha.lease-check-interval=2000
  )
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_DIR" "$LAUNCHER" "${args[@]}" >> "$log_file" 2>&1 &
  local pid=$!
  printf '%s\n' "$pid" > "$WORK/pid-$tag"
  printf '%s\n' "$pid"
}

# The chaos: the leader is killed without any cleanup (SIGKILL) most of the time, the standby is
# stopped gracefully (SIGTERM) every now and then. The killed replica is started again and comes
# back as a standby.
chaos_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local failovers=0 leader_kills=0 graceful_stops=0 restarts=0
  : > "$WORK/latencies.txt"
  while [ "$(date +%s)" -lt "$end" ]; do
    sleep $(( CHAOS_MIN + RANDOM % (CHAOS_MAX - CHAOS_MIN + 1) ))
    [ "$(date +%s)" -lt "$end" ] || break

    local role_a role_b
    role_a=$(role_of "$PORT_A")
    role_b=$(role_of "$PORT_B")

    # the victim: the leader most of the time, the standby every fourth round
    local victim_is_leader=1
    [ $(( RANDOM % 4 )) -eq 0 ] && victim_is_leader=0

    local victim other victim_port other_port
    if [ "$role_a" = "leader" ]; then
      if [ "$victim_is_leader" = "1" ]; then victim="a"; other="b"; else victim="b"; other="a"; fi
    elif [ "$role_b" = "leader" ]; then
      if [ "$victim_is_leader" = "1" ]; then victim="b"; other="a"; else victim="a"; other="b"; fi
    else
      # no leader at the moment (a takeover is in progress): wait and try again
      chaos_log "no-leader" "the roles were $role_a/$role_b, the round is skipped"
      continue
    fi
    if [ "$victim" = "a" ]; then victim_port=$PORT_A; other_port=$PORT_B; else victim_port=$PORT_B; other_port=$PORT_A; fi

    local victim_pid
    victim_pid=$(cat "$WORK/pid-$victim" 2>/dev/null || true)
    [ -n "$victim_pid" ] || continue

    local sig="KILL"
    [ "$victim_is_leader" = "0" ] && sig="TERM"
    local started
    started=$(date +%s)
    kill -"$sig" "$victim_pid" 2>/dev/null || true
    chaos_log "kill-$sig" "the replica $victim on the port $victim_port (the leader was $role_a/$role_b)"

    if [ "$victim_is_leader" = "1" ]; then
      leader_kills=$(( leader_kills + 1 ))
      # the standby has to take over
      local deadline=$(( $(date +%s) + 90 ))
      local took=""
      while [ "$(date +%s)" -lt "$deadline" ]; do
        if [ "$(role_of "$other_port")" = "leader" ]; then
          took=$(( $(date +%s) - started ))
          break
        fi
        sleep 1
      done
      if [ -n "$took" ]; then
        failovers=$(( failovers + 1 ))
        printf '%s\n' "$took" >> "$WORK/latencies.txt"
        chaos_log "takeover" "the replica $other took over after ${took}s"
      else
        chaos_log "takeover-failed" "the replica $other did not take over within 90s"
      fi
    else
      graceful_stops=$(( graceful_stops + 1 ))
      # the leader keeps its role, the standby is only restarted
      sleep 3
      if [ "$(role_of "$other_port")" = "leader" ]; then
        chaos_log "leader-kept" "the replica $other is still the leader"
      else
        chaos_log "leader-lost" "the replica $other is not the leader anymore"
      fi
    fi

    # the killed replica comes back (the old process has to be gone, otherwise the port is taken)
    local gone_deadline=$(( $(date +%s) + 30 ))
    while kill -0 "$victim_pid" 2>/dev/null && [ "$(date +%s)" -lt "$gone_deadline" ]; do
      sleep 1
    done
    if [ "$victim" = "a" ]; then
      start_capture a "$PORT_A" "$SERVER_ID_A" "$WORK/a.log" > /dev/null
    else
      start_capture b "$PORT_B" "$SERVER_ID_B" "$WORK/b.log" > /dev/null
    fi
    restarts=$(( restarts + 1 ))

    # it has to come back as a standby (the other one is the leader now)
    local back_deadline=$(( $(date +%s) + 60 ))
    while [ "$(date +%s)" -lt "$back_deadline" ]; do
      local role
      role=$(role_of "$victim_port")
      if [ "$role" = "standby" ] || [ "$role" = "leader" ]; then
        chaos_log "restarted" "the replica $victim came back as a $role"
        break
      fi
      sleep 1
    done
  done
  printf 'failovers=%s\nleader_kills=%s\ngraceful_stops=%s\nstandby_restarts=%s\n' \
    "$failovers" "$leader_kills" "$graceful_stops" "$restarts" > "$WORK/chaos.stats"
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
[ -f "$CAPTURE_JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$SINK_JAR" ] || { echo "the sink jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$HA_JAR" ] || { echo "the jdbc backend jar is missing, run './mvnw clean install' first" >&2; exit 1; }
[ -f "$REPORT" ] || { echo "the report script is missing: $REPORT" >&2; exit 1; }
[ -f "$REDIS_SCRIPT" ] || { echo "the Redis helper is missing: $REDIS_SCRIPT" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" ping >/dev/null 2>&1 \
  || { echo "Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }

rm -rf "$WORK"
mkdir -p "$LIB_DIR"
cp "$HA_JAR" "$LIB_DIR/"
cp "$MQ_JAR" "$LIB_DIR/"

# ---------------------------------------------------------------------------
# 1. the fixture
# ---------------------------------------------------------------------------
log "preparing the source database and the shared offset table"
# The source has to send the column names of the position in the binlog: the capture rebuilds the
# schema of a table from them when the source is ahead of it (a DDL ran while the capture was not
# reading). Without them the schema guard drops the rows of that window and the data is lost.
if ! enable_row_metadata; then
  fail "the source does not send the row metadata" \
       "the server did not accept binlog_row_metadata=FULL"
fi
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS demo;
-- The table is dropped first: a run that was interrupted in the middle of the schema changes
-- leaves a table with a different shape behind, and the writer would insert nothing into it.
DROP TABLE IF EXISTS demo.t_order;
CREATE TABLE demo.t_order (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note VARCHAR(64) NULL,
  PRIMARY KEY(id),
  UNIQUE KEY uk_order_no(order_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE DATABASE IF NOT EXISTS cdc;
CREATE TABLE IF NOT EXISTS cdc.cdc_offset (
  source_id       VARCHAR(191) NOT NULL,
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
DELETE FROM cdc.cdc_offset;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. the sink and the two replicas
# ---------------------------------------------------------------------------
log "starting the sink"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_DIR" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.instance-id=e2e > "$WORK/sink.log" 2>&1 &
SINK_PID=$!
PIDS+=("$SINK_PID")

log "starting the two replicas of the capture"
start_capture a "$PORT_A" "$SERVER_ID_A" "$WORK/a.log" > /dev/null
start_capture b "$PORT_B" "$SERVER_ID_B" "$WORK/b.log" > /dev/null

# the election has to settle
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  ROLE_A=$(role_of "$PORT_A")
  ROLE_B=$(role_of "$PORT_B")
  if { [ "$ROLE_A" = "leader" ] && [ "$ROLE_B" = "standby" ]; } \
     || { [ "$ROLE_A" = "standby" ] && [ "$ROLE_B" = "leader" ]; }; then
    break
  fi
  sleep 1
done
info "the roles are $ROLE_A/$ROLE_B"
if { [ "$ROLE_A" = "leader" ] && [ "$ROLE_B" = "standby" ]; } \
   || { [ "$ROLE_A" = "standby" ] && [ "$ROLE_B" = "leader" ]; }; then
  pass "exactly one of the replicas is the leader"
else
  fail "the election did not settle"
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. the workload
# ---------------------------------------------------------------------------
log "the workload runs for ${DURATION}s (the writes, the chaos and the schema changes)"
writer_loop &
WRITER_PID=$!
PIDS+=("$WRITER_PID")
schema_loop &
SCHEMA_PID=$!
PIDS+=("$SCHEMA_PID")
chaos_loop &
CHAOS_PID=$!
PIDS+=("$CHAOS_PID")

# the progress of the run
(
  while [ -f "$WORK/running" ]; do
    sleep 30
    printf '    %s rows=%s handled=%s roles=%s/%s\n' \
      "$(date +%H:%M:%S)" \
      "$(mysql_root -N -B -e "SELECT COUNT(*) FROM demo.t_order" 2>/dev/null || echo '?')" \
      "$(curl -s --max-time 2 "localhost:$SINK_PORT/status" 2>/dev/null \
          | python3 -c 'import json,sys; print(json.load(sys.stdin)["counters"]["handled"])' 2>/dev/null || echo '?')" \
      "$(role_of "$PORT_A")" "$(role_of "$PORT_B")"
  done
) &
PROGRESS_PID=$!
PIDS+=("$PROGRESS_PID")
touch "$WORK/running"

wait "$WRITER_PID" || true
wait "$SCHEMA_PID" || true
wait "$CHAOS_PID" || true
rm -f "$WORK/running"

# ---------------------------------------------------------------------------
# 4. the drain
# ---------------------------------------------------------------------------
log "the workload is over, the replicas are stopped"
# the writer and the schema changes are over, the source is final now
kill -TERM "$WRITER_PID" 2>/dev/null || true
kill -TERM "$SCHEMA_PID" 2>/dev/null || true
kill -TERM "$CHAOS_PID" 2>/dev/null || true

# the status of the two replicas, before they are stopped
curl -s --max-time 5 "localhost:$PORT_A/status" > "$WORK/status-a.json" 2>/dev/null || true
curl -s --max-time 5 "localhost:$PORT_B/status" > "$WORK/status-b.json" 2>/dev/null || true

# the replicas flush their queue and stop
for tag in a b; do
  pid=$(cat "$WORK/pid-$tag" 2>/dev/null || true)
  [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null || true
done
for tag in a b; do
  pid=$(cat "$WORK/pid-$tag" 2>/dev/null || true)
  [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
done

# the sink has to consume everything that was published
log "waiting for the sink to drain"
LAST=-1
STABLE=0
DEADLINE=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  HANDLED=$(curl -s --max-time 3 "localhost:$SINK_PORT/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["counters"]["handled"])' 2>/dev/null || echo 0)
  if [ "$HANDLED" = "$LAST" ]; then
    STABLE=$(( STABLE + 1 ))
    [ "$STABLE" -ge 6 ] && break
  else
    STABLE=0
    LAST=$HANDLED
  fi
  sleep 2
done
info "the sink handled $HANDLED messages"

# the workload has to have written something: a run without a single row proves nothing
INSERTED=$(sed -n 's/^inserted=//p' "$WORK/writer.stats" 2>/dev/null | tail -1)
case "$INSERTED" in
  '' | *[!0-9]* | 0) fail "the writer did not insert a single row, the run is not conclusive" ;;
esac

# the status of the sink
curl -s --max-time 5 "localhost:$SINK_PORT/status" > "$WORK/sink-status.json" 2>/dev/null || true

# ---------------------------------------------------------------------------
# 5. the source of truth and the report
# ---------------------------------------------------------------------------
log "reading the final state of the source table"
# the first column is the key (the primary key of the row, the key of the message), the rest are
# the compared columns
mysql_root -N -B -e "
  SELECT id, id, order_no, amount, qty, IFNULL(note,'NULL')
  FROM demo.t_order ORDER BY id;" > "$WORK/source.tsv"

# the statistics of the run
{
  echo "duration=$DURATION"
  [ -f "$WORK/writer.stats" ] && cat "$WORK/writer.stats"
  [ -f "$WORK/chaos.stats" ] && cat "$WORK/chaos.stats"
  echo "schema_changes=$(cat "$WORK/schema.count" 2>/dev/null || echo 0)"
  if [ -s "$WORK/latencies.txt" ]; then
    python3 - "$WORK/latencies.txt" <<'PY'
import sys
values = [int(line) for line in open(sys.argv[1]) if line.strip()]
if values:
    print("takeover_min=%d" % min(values))
    print("takeover_latency=%.1f" % (sum(values) / len(values)))
    print("takeover_max=%d" % max(values))
PY
  fi
} > "$WORK/stats.env"

log "the report"
REPORT_ARGS=(
  --sink-log "$WORK/sink.log"
  --source-tsv "$WORK/source.tsv"
  --columns "$COLUMNS"
  --capture-status "$WORK/capture-status.json"
  --sink-status "$WORK/sink-status.json"
  --chaos-log "$WORK/chaos.log"
  --stats "$WORK/stats.env"
  --out "$WORK/report.md"
)
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  REPORT_ARGS+=(--summary "$GITHUB_STEP_SUMMARY")
fi

# the status of the capture: the two replicas are merged (the role of the leader, the sum of the
# counters of the schema guard)
python3 - "$WORK/status-a.json" "$WORK/status-b.json" "$WORK/capture-status.json" <<'PY'
import json, sys

def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return {}

a = load(sys.argv[1])
b = load(sys.argv[2])
leader = a if a.get("ha", {}).get("role") == "leader" else b
merged = {
    "ha": leader.get("ha", {}),
    "schema": {
        "mismatch": a.get("schema", {}).get("mismatch", 0) + b.get("schema", {}).get("mismatch", 0),
        "skipped": a.get("schema", {}).get("skipped", 0) + b.get("schema", {}).get("skipped", 0),
    },
    "published": a.get("published", 0) + b.get("published", 0),
    "publishFailures": a.get("publishFailures", 0) + b.get("publishFailures", 0),
    "replicas": {
        "a": a.get("ha", {}).get("role", "unreachable"),
        "b": b.get("ha", {}).get("role", "unreachable"),
    },
}
with open(sys.argv[3], "w") as f:
    json.dump(merged, f, indent=2)
PY

set +e
python3 "$REPORT" "${REPORT_ARGS[@]}"
REPORT_CODE=$?
set -e

# the logs are kept when the run failed
if [ "$REPORT_CODE" != "0" ]; then
  FAILED=1
  echo "the report is in $WORK/report.md, the logs are in $WORK" >&2
  tail -40 "$WORK/sink.log" >&2 || true
fi

# the sink is stopped
kill -TERM "$SINK_PID" 2>/dev/null || true

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe chaos end-to-end test passed\033[0m\n'
else
  printf '\033[1;31mthe chaos end-to-end test FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
