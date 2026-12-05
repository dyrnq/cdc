#!/usr/bin/env bash
#
# The chaos end-to-end test of the HA mode.
#
# It runs a write workload for ten minutes (by default) while the replicas of the capture are
# killed and restarted over and over again (the "jitter"), while the schema of the table changes
# under the running stream, and while the source stops answering every now and then (a network
# partition, a broken connection, a slow link). At the end the state of the source table is
# compared with the state the sink landed, and a summary report is rendered.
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
#   - a schema loop that adds and drops a column and an index;
#   - a fault loop that cuts the connection of the capture to the source (and slows it down), with
#     a toxiproxy that sits between the capture and the source.
#
# The verification (scripts/e2e-report.py) is the point of the test: the capture delivers
# at-least-once, so duplicates are tolerated, but no row may be lost, no row may survive its
# deletion and no value may differ.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture and sink jars, the built cdc-ha-jdbc jar, python3 and docker (the toxiproxy of
# the faults runs in a container).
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
# shellcheck source=scripts/lib/cdc-key.sh
. "$ROOT/scripts/lib/cdc-key.sh"
# shellcheck source=scripts/lib/toxiproxy.sh
. "$ROOT/scripts/lib/toxiproxy.sh"

WORK=${WORK:-/tmp/cdc-e2e-chaos}
# the backends of the HA mode are add-on jars, they are put into the lib/ directory of the capture
LIB_DIR="$WORK/lib"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
# the JDBC URL of the source: the election and the shared offset of the jdbc backend live there
SOURCE_JDBC_URL="jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8"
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
# The ports of the two members of the group of the sink side: they read the same stream with the
# same group id, so they share the work between them.
SINK_PORT_A=${SINK_PORT_A:-8096}
SINK_PORT_B=${SINK_PORT_B:-8097}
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

# The consumer group of the sink side: the two replicas of the sink are the members of it, and
# the group has to keep its position when a member dies and comes back.
SINK_GROUP=${SINK_GROUP:-cdc-chaos-e2e-sink}
# The table of the sink side: its rows are written once and never changed, so that the order in
# which the members of the group land them does not matter (the members of a group share the
# work, and they do not keep the order of the messages of one key).
SINK_TABLE=${SINK_TABLE:-t_order_sink}
# The topic of the table of the sink side and the stream of the Redis that holds it: the stream
# is the truth of what was published, and the group is the truth of what was consumed.
SINK_TOPIC="flink.demo.$SINK_TABLE"
SINK_STREAM="$REDIS_PREFIX$SINK_TOPIC"
# How long an entry of a consumer that died waits before another consumer claims it. It is short
# here, so that the test does not wait for the default of half a minute (the member of the group
# that is left claims the entries of the one that died).
CLAIM_MIN_IDLE_MS=${CLAIM_MIN_IDLE_MS:-5000}
# the pause between two kills of the sink (seconds)
SINK_CHAOS_MIN=${SINK_CHAOS_MIN_SECONDS:-40}
SINK_CHAOS_MAX=${SINK_CHAOS_MAX_SECONDS:-70}
# The consumer that reads the entries of the group without acknowledging them: it stands for the
# member of the group that died with entries in hand.
SINK_PROBE_CONSUMER=${SINK_PROBE_CONSUMER:-cdc-chaos-e2e-probe}
# The number of the messages the members of the group of the sink handled: a process that dies
# loses its counters, so the count of every member that is killed is remembered.
SINK_A_HANDLED=0
SINK_B_HANDLED=0

# The faults of the source: the source stops answering for a while, over and over again. The
# capture reads the binlog through a toxiproxy, and the fault is injected into that proxy: the
# source itself is never touched (the restart of the source is the exception, and it is off by
# default: the MySQL of a development machine is often shared with other programs).
FAULT_ENABLED=${E2E_FAULT_ENABLED:-1}
# the pause between two faults (seconds)
FAULT_MIN=${E2E_FAULT_MIN_SECONDS:-30}
FAULT_MAX=${E2E_FAULT_MAX_SECONDS:-60}
# how long a fault lasts (seconds)
FAULT_SECONDS=${E2E_FAULT_SECONDS:-8}
# the restart of the source: it stops the server and starts it again. It is off by default, and
# the continuous integration turns it on (the source there is a container of the job alone).
FAULT_RESTART=${E2E_FAULT_RESTART:-0}
# the container of the source (empty: the first container of the image of MySQL of the machine)
FAULT_MYSQL_CONTAINER=${E2E_MYSQL_CONTAINER:-}
# the types of the fault, in the order they are handed out
FAULT_TYPES=(partition timeout latency bandwidth)
if [ "$FAULT_RESTART" = "1" ]; then
  FAULT_TYPES+=(restart)
fi
# the toxiproxy of the faults
TOXIPROXY_API=${TOXIPROXY_API:-127.0.0.1:8474}
TOXIPROXY_IMAGE=${TOXIPROXY_IMAGE:-shopify/toxiproxy:latest}
TOXIPROXY_CONTAINER=${TOXIPROXY_CONTAINER:-cdc-chaos-toxiproxy}
TOXIPROXY_MANAGE=${TOXIPROXY_MANAGE:-auto}

# The name of the proxy of the source: the capture reads the binlog through it.
FAULT_PROXY="chaos-source"
# The address of the proxy (the capture talks to it instead of the source).
FAULT_HOST=""
FAULT_PORT=""

# the columns of the table that are compared (the scratch column of the schema changes is not)
COLUMNS="id,order_no,amount,qty,note"

FAILED=0
PIDS=()

# Whether the loop of the faults of the source ended the way it has to end (the time of the run is
# over or the run asked for it). It is a global on purpose: the trap that releases the fault runs
# when the loop is over, and a local of the function would be out of scope by then.
FAULT_LOOP_ENDED=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$*"; FAILED=1; }

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  # the members of the group of the sink side
  for tag in a b; do
    pid=$(cat "$WORK/pid-sink-$tag" 2>/dev/null || true)
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  # the proxy of the source and the toxiproxy of the run
  [ -n "${FAULT_PROXY:-}" ] && proxy_delete "$FAULT_PROXY" || true
  stop_toxiproxy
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
  local seq=0 inserted=0 updated=0 deleted=0 sink_inserted=0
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

    # A row of the table of the sink side: it is written once and never changed, so that the
    # order in which the members of the group of the sink land it does not matter.
    local s1
    s1=$(amount)
    if mysql_root demo -e "
        INSERT INTO $SINK_TABLE(order_no,amount,qty,note) VALUES ('S$seq',$s1,1,'s$seq');"; then
      sink_inserted=$(( sink_inserted + 1 ))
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
  printf 'inserted=%s\nupdated=%s\ndeleted=%s\nsink_inserted=%s\n' \
    "$inserted" "$updated" "$deleted" "$sink_inserted" > "$WORK/writer.stats"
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
    # the capture reads the binlog through the proxy of the run: the fault of the source is
    # injected into it, and the source itself is never touched
    --cdc.capture.mysql.host="$FAULT_HOST"
    --cdc.capture.mysql.port="$FAULT_PORT"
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
    # The election and the shared offset live in the source MySQL. The fault of the source must
    # not move the leadership (that is the job of the kills of the chaos), so the coordination
    # points at the source itself and not at the proxy of the run.
    "--cdc.capture.offset-options.url=$SOURCE_JDBC_URL"
    "--cdc.capture.ha.options.url=$SOURCE_JDBC_URL"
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
    # the marker tells the watchdog that this replica is on its way out: it must not start it
    # again behind the back of the chaos
    printf '%s\n' "$victim_pid" > "$WORK/killing-$victim"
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
    rm -f "$WORK/killing-$victim"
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

# The watchdog: a replica that died on its own is started again.
#
# The chaos kills the replicas on purpose and starts them again itself. A replica that dies on
# its own is another thing: the process gave up (a fault of the source it could not survive, a
# bug), and a replica that stays down takes its share of the work with it - the standby cannot
# take over when the leader dies, and the rows that are written in the meantime are not
# published any more.
#
# The death is also written to the chaos log and to the statistics: a capture that gives up on
# its own is a defect, and the report has to say so.
watchdog_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local deaths=0
  printf 'deaths=0\n' > "$WORK/deaths.stats"
  while [ "$(date +%s)" -lt "$end" ]; do
    sleep 5
    [ "$(date +%s)" -lt "$end" ] || break
    for tag in a b; do
      # the chaos is restarting this replica itself: it is not a death
      local marker="$WORK/killing-$tag"
      if [ -f "$marker" ]; then
        local age=$(( $(date +%s) - $(stat -c %Y "$marker" 2>/dev/null || echo 0) ))
        if [ "$age" -lt 120 ]; then
          continue
        fi
        # a marker that is too old: the chaos is not coming back for this one
        rm -f "$marker"
      fi
      local pid
      pid=$(cat "$WORK/pid-$tag" 2>/dev/null || true)
      [ -n "$pid" ] || continue
      if kill -0 "$pid" 2>/dev/null; then
        continue
      fi
      # the process is gone and nobody asked it to go
      deaths=$(( deaths + 1 ))
      printf 'deaths=%s\n' "$deaths" > "$WORK/deaths.stats"
      chaos_log "died" "the replica $tag died on its own (the process $pid is gone)"
      if [ "$tag" = "a" ]; then
        start_capture a "$PORT_A" "$SERVER_ID_A" "$WORK/a.log" > /dev/null
      else
        start_capture b "$PORT_B" "$SERVER_ID_B" "$WORK/b.log" > /dev/null
      fi
      chaos_log "restarted-after-death" "the replica $tag is started again"
    done
  done
  printf 'deaths=%s\n' "$deaths" > "$WORK/deaths.stats"
}

# ---------------------------------------------------------------------------
# the sink side
# ---------------------------------------------------------------------------

# Starts a member of the group of the sink side. The tag ("a" or "b") names the log and the pid
# file. The two of them read the same stream with the same group id: the group shares the work
# between its members.
start_sink() {
  local tag="$1" port="$2"
  local args=(
    --server.port="$port"
    --cdc.sink.mq.type=redis
    --cdc.sink.mq.options.host="$REDIS_HOST"
    --cdc.sink.mq.options.port="$REDIS_PORT"
    --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX"
    --cdc.sink.mq.env=PROD
    # the group of the sink side: the members of it share the work
    --cdc.sink.mq.group-id="$SINK_GROUP"
    # the members of the group read the table of the sink side only (the order in which they land
    # the messages of one key does not matter, the table of the sink side is written once)
    "--cdc.sink.mq.topic-pattern=^flink\\.demo\\.$SINK_TABLE\$"
    # the entries of a member that died are claimed quickly, so that the test does not wait for
    # the default of half a minute
    "--cdc.sink.mq.options.claim-min-idle-ms=$CLAIM_MIN_IDLE_MS"
    --cdc.sink.instance-id="e2e-$tag"
  )
  CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_DIR" "$SINK_LAUNCHER" "${args[@]}" >> "$WORK/sink-$tag.log" 2>&1 &
  local pid=$!
  printf '%s\n' "$pid" > "$WORK/pid-sink-$tag"
  printf '%s\n' "$pid"
}

# The state of the consumer group of the sink side: the position of the group (the id of the last
# entry that was delivered to it), the number of the entries that wait for their acknowledgement
# and the number of the consumers of the group.
sink_group_state() {
  python3 "$REDIS_SCRIPT" xgroup --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" \
    --key "$SINK_STREAM" --group "$SINK_GROUP" 2>/dev/null || true
}

# The position of the group of the sink side: the id of the last entry that was delivered to it.
group_position() {
  local state
  state=$(sink_group_state)
  [ -n "$state" ] || return 0
  printf '%s\n' "$state" | awk '{print $2}'
}

# The number of the entries of the group of the sink side that wait for their acknowledgement.
# Nothing is printed when the group does not exist yet.
group_pending() {
  local state
  state=$(sink_group_state)
  [ -n "$state" ] || return 0
  printf '%s\n' "$state" | awk '{print $3}'
}

# The number of the entries of the stream of the sink side: the number of the messages that were
# published into it.
stream_length() {
  python3 "$REDIS_SCRIPT" xlen --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" \
    --key "$SINK_STREAM" 2>/dev/null || printf '0\n'
}

# The id of the last entry of the stream of the sink side.
stream_last_id() {
  python3 "$REDIS_SCRIPT" xlast --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" \
    --key "$SINK_STREAM" 2>/dev/null || true
}

# Whether the position of the group went back: the ids of the entries are "<milliseconds>-<seq>"
# and they have to be compared as numbers ("0-10" is greater than "0-9").
position_went_back() {
  python3 - "$1" "$2" <<'PY'
import sys


def parse(value):
    """The id of an entry as a pair of numbers."""
    text = (value or "").strip()
    if not text:
        return (0, 0)
    milliseconds, _, sequence = text.partition("-")
    try:
        return (int(milliseconds), int(sequence or 0))
    except ValueError:
        return (0, 0)


before = parse(sys.argv[1])
after = parse(sys.argv[2])
sys.exit(0 if after >= before else 1)
PY
}

# The number of the messages a sink handled.
sink_handled() {
  local port="$1" count
  count=$(curl -s --max-time 3 "localhost:$port/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["counters"]["handled"])' 2>/dev/null) || count=""
  case "$count" in
    '' | *[!0-9]*) printf '0\n' ;;
    *) printf '%s\n' "$count" ;;
  esac
}

# Remembers the counter of a member of the group of the sink before it is killed: a process that
# dies loses its counters, and the ones of the process that comes back only count what it handled
# itself.
remember_sink() {
  local tag="$1" port="$2" handled
  handled=$(sink_handled "$port")
  case "$tag" in
    a) SINK_A_HANDLED=$(( SINK_A_HANDLED + handled )) ;;
    b) SINK_B_HANDLED=$(( SINK_B_HANDLED + handled )) ;;
  esac
}

# Pauses a sink: it stops polling and stops committing, and the messages it has polled are kept.
sink_pause() {
  curl -s -X POST --max-time 5 "localhost:$1/pause" > /dev/null 2>&1 || true
}

# Resumes a sink.
sink_resume() {
  curl -s -X POST --max-time 5 "localhost:$1/resume" > /dev/null 2>&1 || true
}

# The consumer that reads the entries of the group without acknowledging them: they wait in the
# pending list of the group, the way the entries of a member that died wait there.
#
# The number of the entries it read is printed: they are the ones that were published after the
# members of the group were paused.
sink_probe() {
  python3 "$REDIS_SCRIPT" xreadgroup --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" \
    --key "$SINK_STREAM" --group "$SINK_GROUP" --consumer "$SINK_PROBE_CONSUMER" --count 50 \
    2>/dev/null | grep -c . || true
}

# Waits until the group of the sink side has no entry that waits for its acknowledgement any
# more: the entries of the member that died were claimed by the member that is left.
#
# wait_for_group_pending_zero <timeout>
wait_for_group_pending_zero() {
  local timeout="$1"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(group_pending)" = "0" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until a sink answers its status: the member that comes back has to be a member of the
# group again.
#
# wait_for_sink_ready <port> <timeout>
wait_for_sink_ready() {
  local port="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if curl -s --max-time 3 "localhost:$port/status" 2>/dev/null \
      | python3 -c 'import json,sys; print(json.load(sys.stdin).get("running"))' 2>/dev/null \
      | grep -q "True"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The chaos of the sink: the members of the group of the sink side are killed and started again,
# over and over again. The group has to keep its position, the member that is left has to take
# over the entries of the member that died, and no row may be lost.
#
# The entries that a member had read but not acknowledged are simulated by a consumer that reads
# them and does not acknowledge them: the member that is left claims them, the way it claims the
# entries of a member that died with entries in hand.
sink_chaos_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local kills=0 takeovers=0 rounds=0
  local victim="a"
  while [ "$(date +%s)" -lt "$end" ]; do
    sleep $(( SINK_CHAOS_MIN + RANDOM % (SINK_CHAOS_MAX - SINK_CHAOS_MIN + 1) ))
    [ "$(date +%s)" -lt "$end" ] || break
    rounds=$(( rounds + 1 ))

    local victim_port other_port other_tag
    if [ "$victim" = "a" ]; then
      victim_port=$SINK_PORT_A; other_port=$SINK_PORT_B; other_tag="b"
    else
      victim_port=$SINK_PORT_B; other_port=$SINK_PORT_A; other_tag="a"
    fi

    # the position of the group before the kill: it must not go back
    local before
    before=$(group_position)

    # The members of the group are paused: the consumer that reads the entries without
    # acknowledging them is then the only one that takes the entries that wait.
    sink_pause "$SINK_PORT_A"
    sink_pause "$SINK_PORT_B"
    local probe=0 attempt=0
    while [ "$probe" -lt 1 ] && [ "$attempt" -lt 20 ]; do
      probe=$(sink_probe)
      attempt=$(( attempt + 1 ))
      [ "$probe" -ge 1 ] || sleep 1
    done
    sink_resume "$SINK_PORT_A"
    sink_resume "$SINK_PORT_B"

    # the member that is killed: the group loses a member
    local pid pending
    pid=$(cat "$WORK/pid-sink-$victim" 2>/dev/null || true)
    pending=$(group_pending)
    if [ -n "$pid" ]; then
      remember_sink "$victim" "$victim_port"
      kill -9 "$pid" 2>/dev/null || true
      kills=$(( kills + 1 ))
      chaos_log "kill-sink" \
        "the member $victim of the group of the sink was killed ($probe entries waited for their acknowledgement)"
    fi

    # the member that is left claims the entries of the one that died
    if wait_for_group_pending_zero 90; then
      takeovers=$(( takeovers + 1 ))
      chaos_log "takeover-sink" "the member $other_tag of the group of the sink took the entries over"
    else
      chaos_log "takeover-sink-failed" \
        "the member $other_tag of the group of the sink did not take the entries over ($pending entries are pending)"
    fi

    # the member comes back and takes the work of the group again
    start_sink "$victim" "$victim_port" > /dev/null
    if ! wait_for_sink_ready "$victim_port" 60; then
      chaos_log "restart-sink-failed" "the member $victim of the group of the sink did not come back"
    fi

    # the position of the group must not have gone back
    local after
    after=$(group_position)
    if position_went_back "$before" "$after"; then
      chaos_log "position-sink" "the position of the group of the sink did not go back ($before -> $after)"
    else
      chaos_log "position-sink-back" "the position of the group of the sink went back ($before -> $after)"
    fi

    # the members of the group take turns
    if [ "$victim" = "a" ]; then victim="b"; else victim="a"; fi
  done
  printf 'sink_kills=%s\nsink_takeovers=%s\nsink_rounds=%s\n' "$kills" "$takeovers" "$rounds" \
    > "$WORK/sink-chaos.stats"
}

# ---------------------------------------------------------------------------
# the faults of the source
# ---------------------------------------------------------------------------

# The source stops answering for a while, over and over again. The types rotate, so that a run
# covers a network partition, a broken connection, a slow source and a slow link (and the restart
# of the source, when it is enabled).
#
# The capture has to reconnect and to go on where it stopped: the rows that are written during
# the fault have to be delivered all the same (the comparison of the source with the sink at the
# end of the run is the proof).
fault_loop() {
  local end=$(( $(date +%s) + DURATION ))
  local count=0 partition=0 timeout=0 latency=0 bandwidth=0 restart=0
  : > "$WORK/faults.stats"
  # The fault is taken off when the loop ends, whatever happened: a fault that stays behind breaks
  # the source for the whole rest of the run (the capture cannot read the binlog any more, and the
  # run fails for a reason that has nothing to do with the capture).
  #
  # The loop that dies on its own is reported: the run is then without the faults it was supposed
  # to inject, and it is not conclusive. The run that asks the loop to stop (the file) and the
  # loop that ends because its time is over are not deaths.
  trap 'fault_release "$FAULT_PROXY"; [ "$FAULT_LOOP_ENDED" = "1" ] || [ -f "$WORK/stop-faults" ] \
    || chaos_log "fault-loop-died" "the loop of the faults of the source stopped before the end of the run: the run is not conclusive"' EXIT
  # A signal ends the loop the way it ends on its own, so that the fault is taken off in that
  # case as well.
  trap 'exit 0' TERM INT
  while [ "$(date +%s)" -lt "$end" ] && [ ! -f "$WORK/stop-faults" ]; do
    sleep $(( FAULT_MIN + RANDOM % (FAULT_MAX - FAULT_MIN + 1) ))
    [ "$(date +%s)" -lt "$end" ] || break
    [ -f "$WORK/stop-faults" ] && break

    local type="${FAULT_TYPES[$(( count % ${#FAULT_TYPES[@]} ))]}"
    count=$(( count + 1 ))
    case "$type" in
      partition) partition=$(( partition + 1 )) ;;
      timeout) timeout=$(( timeout + 1 )) ;;
      latency) latency=$(( latency + 1 )) ;;
      bandwidth) bandwidth=$(( bandwidth + 1 )) ;;
      restart) restart=$(( restart + 1 )) ;;
    esac
    if [ "$type" = "restart" ]; then
      # The source itself goes down and comes back: the binlog connection dies and the
      # coordination with the source (the election and the shared offset) goes down with it.
      chaos_log "fault-restart" "the source is restarted"
      restart_source
    else
      chaos_log "fault-$type" "the source stops answering for ${FAULT_SECONDS}s"
      fault_inject "$type" "$FAULT_PROXY"
      sleep "$FAULT_SECONDS"
      fault_release "$FAULT_PROXY"
    fi
    chaos_log "fault-over" "the source answers again (the fault was $type)"
    printf 'faults=%s\nfault_partition=%s\nfault_timeout=%s\nfault_latency=%s\nfault_bandwidth=%s\nfault_restart=%s\n' \
      "$count" "$partition" "$timeout" "$latency" "$bandwidth" "$restart" > "$WORK/faults.stats"
  done
  printf 'faults=%s\nfault_partition=%s\nfault_timeout=%s\nfault_latency=%s\nfault_bandwidth=%s\nfault_restart=%s\n' \
    "$count" "$partition" "$timeout" "$latency" "$bandwidth" "$restart" > "$WORK/faults.stats"
  FAULT_LOOP_ENDED=1
}

# The container of the source: the first one of the images of MySQL that run on the machine.
#
# The image of the continuous integration is pinned (8.0.46), so the pinned one is looked for
# first; the floating tag is tried as well, a development machine may run another one.
find_mysql_container() {
  local image container
  for image in "${E2E_MYSQL_IMAGE:-mysql:8.0.46}" "mysql:8.0"; do
    container=$(docker ps --filter "ancestor=$image" --format '{{.Names}}' 2>/dev/null | head -1)
    if [ -n "$container" ]; then
      echo "$container"
      return 0
    fi
  done
  return 0
}

# The source is restarted: the container of the source is stopped and started again.
#
# The container is the one of E2E_MYSQL_CONTAINER, or the first container of the image of MySQL
# that runs on the machine. The restart is off by default: the MySQL of a development machine is
# often shared with other programs, and the test has no business stopping it. The continuous
# integration turns it on: the source there is a container of the job alone.
restart_source() {
  local container="${E2E_MYSQL_CONTAINER:-}"
  if [ -z "$container" ]; then
    container=$(find_mysql_container)
  fi
  if [ -z "$container" ]; then
    log "the source is not a container of docker: the restart of the source is skipped"
    return 0
  fi

  log "the source is restarted (the container $container)"
  docker restart "$container" >/dev/null 2>&1 || true

  # The source has to answer again before the run goes on: the capture waits for it too.
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if mysql_root -e "SELECT 1" >/dev/null 2>&1; then
      info "the source answers again after the restart"
      # A source that comes back has the default settings: the row metadata is one of them. The
      # capture needs it to rebuild the schema of a position that lies before a DDL, so it is
      # turned on again (it is persisted, so it survives the next restart as well).
      if ! enable_row_metadata; then
        fail "the source does not send the row metadata after the restart" \
             "the server did not accept binlog_row_metadata=FULL"
      else
        info "the row metadata of the source is $(row_metadata_mode unknown) again"
      fi
      # The whole row is a setting of the server as well: a source that comes back goes back to
      # the default (MINIMAL) otherwise, and the capture would not start any more.
      if ! enable_row_image; then
        fail "the source does not send the whole row after the restart" \
             "the server did not accept binlog_row_image=FULL"
      else
        info "the row image of the source is $(row_image_mode unknown) again"
      fi
      return 0
    fi
    sleep 2
  done
  echo "the source did not answer again after the restart" >&2
  return 1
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

# The proxy of the source: the capture reads the binlog through it, and the fault of the source
# is injected into it. The source itself is never touched, so the fault is a fault of the
# connection of the capture and not of the server.
if [ "$FAULT_ENABLED" = "1" ]; then
  log "the proxy of the source (the faults of the source)"
  toxiproxy_prepare || { echo "there is no toxiproxy on $TOXIPROXY_API" >&2; exit 1; }
  FAULT_PORT=$(proxy_create "$FAULT_PROXY" "$MYSQL_HOST" "$MYSQL_PORT")
  if [ -z "$FAULT_PORT" ]; then
    echo "the proxy of the source could not be created" >&2
    exit 1
  fi
  FAULT_HOST="127.0.0.1"
  info "the capture reads the source through $FAULT_HOST:$FAULT_PORT"
else
  FAULT_HOST="$MYSQL_HOST"
  FAULT_PORT="$MYSQL_PORT"
fi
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
# reading). Without them the capture blocks on the rows of that window: they are not lost,
# but they are not published either.
if ! enable_row_metadata; then
  fail "the source does not send the row metadata" \
       "the server did not accept binlog_row_metadata=FULL"
fi
info "the row metadata of the source is $(row_metadata_mode unknown)"
# The source has to send the whole row: the columns that did not change are not in the image of a
# row otherwise, and the landing would overwrite them with NULL.
if ! enable_row_image; then
  fail "the source does not send the whole row" \
       "the server did not accept binlog_row_image=FULL"
fi
info "the row image of the source is $(row_image_mode unknown)"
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

-- The table of the sink side: the rows of it are written once and never changed, so that the
-- order in which the members of the group of the sink land them does not matter (the members of
-- a consumer group share the work, and they do not keep the order of the messages of one key).
DROP TABLE IF EXISTS demo.$SINK_TABLE;
CREATE TABLE demo.$SINK_TABLE (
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

CREATE TABLE IF NOT EXISTS cdc.cdc_offset_term (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
DELETE FROM cdc.cdc_offset_term;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset TO '$CDC_USER'@'%';
GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset_term TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. the sink and the two replicas
# ---------------------------------------------------------------------------
log "starting the sink"
# The main sink reads the table of the source: the DDL of a table goes to the topic of the table
# it belongs to, so the pattern holds the DDL of the source as well.
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_DIR" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.env=PROD \
  "--cdc.sink.mq.topic-pattern=^flink\\.demo\\.t_order\$" \
  --cdc.sink.instance-id=e2e > "$WORK/sink.log" 2>&1 &
SINK_PID=$!
PIDS+=("$SINK_PID")

# The two members of the group of the sink side: they read the table of the sink side with the
# same group id, so they share the work between them.
log "starting the two members of the group of the sink side"
start_sink a "$SINK_PORT_A" > /dev/null
start_sink b "$SINK_PORT_B" > /dev/null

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
sink_chaos_loop &
SINK_CHAOS_PID=$!
PIDS+=("$SINK_CHAOS_PID")
watchdog_loop &
WATCHDOG_PID=$!
PIDS+=("$WATCHDOG_PID")
if [ "$FAULT_ENABLED" = "1" ]; then
  fault_loop &
  FAULT_PID=$!
  PIDS+=("$FAULT_PID")
fi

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
kill -TERM "$SINK_CHAOS_PID" 2>/dev/null || true
# the watchdog stops here: the replicas are stopped on purpose below, and it must not start them
# again
kill -TERM "$WATCHDOG_PID" 2>/dev/null || true
wait "$WATCHDOG_PID" 2>/dev/null || true
# The loop of the faults is asked to stop before it is killed: it takes the fault off the proxy
# when it ends, and the run has to know that it ended the way it has to end (the file is the
# mark of a stop that was asked for, a death of the loop is reported in the chaos log).
if [ -n "${FAULT_PID:-}" ]; then
  touch "$WORK/stop-faults"
  kill -TERM "$FAULT_PID" 2>/dev/null || true
  wait "$FAULT_PID" 2>/dev/null || true
fi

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

# the sinks have to consume everything that was published
log "waiting for the sinks to drain"
LAST=-1
STABLE=0
DEADLINE=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  HANDLED="$(sink_handled "$SINK_PORT")$(sink_handled "$SINK_PORT_A")$(sink_handled "$SINK_PORT_B")"
  if [ "$HANDLED" = "$LAST" ]; then
    STABLE=$(( STABLE + 1 ))
    [ "$STABLE" -ge 6 ] && break
  else
    STABLE=0
    LAST=$HANDLED
  fi
  sleep 2
done
GROUP_HANDLED=$(( SINK_A_HANDLED + SINK_B_HANDLED + $(sink_handled "$SINK_PORT_A") + $(sink_handled "$SINK_PORT_B") ))
info "the sink handled $(sink_handled "$SINK_PORT") messages, the group of the sink side handled $GROUP_HANDLED"

# The group of the sink side: everything that was published has to be consumed and acknowledged.
# An entry is acknowledged when it was landed, so a group without a pending entry has landed
# everything that was published into its stream.
if wait_for_group_pending_zero 90; then
  pass "the group of the sink side has no entry that waits for its acknowledgement"
else
  fail "the group of the sink side still has entries that wait for their acknowledgement" \
       "$(group_pending) entries are pending"
fi

# The position of the group has to be the end of the stream: every entry was delivered to it.
POSITION=$(group_position)
LAST_ID=$(stream_last_id)
if [ -z "$LAST_ID" ]; then
  fail "the stream of the sink side is empty" "the capture published nothing into it"
elif position_went_back "$POSITION" "$LAST_ID"; then
  pass "the group of the sink side consumed the whole stream" \
       "the position of the group is $POSITION, the last entry of the stream is $LAST_ID"
else
  fail "the group of the sink side did not consume the whole stream" \
       "the position of the group is $POSITION, the last entry of the stream is $LAST_ID"
fi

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
# the compared columns. The key is written the way the capture writes it, so that the report can
# compare the identity of the rows of the source with the identity of the rows the sink landed.
mysql_root -N -B -e "
  SELECT id, id, order_no, amount, qty, IFNULL(note,'NULL')
  FROM demo.t_order ORDER BY id;" | cdc_key_column > "$WORK/source.tsv"

# the state of the table of the sink side: its rows are the ones the members of the group of the
# sink landed
mysql_root -N -B -e "
  SELECT id, id, order_no, amount, qty, IFNULL(note,'NULL')
  FROM demo.$SINK_TABLE ORDER BY id;" | cdc_key_column > "$WORK/source-sink.tsv"

# the statistics of the run
{
  echo "duration=$DURATION"
  [ -f "$WORK/writer.stats" ] && cat "$WORK/writer.stats"
  [ -f "$WORK/chaos.stats" ] && cat "$WORK/chaos.stats"
  [ -f "$WORK/sink-chaos.stats" ] && cat "$WORK/sink-chaos.stats"
  [ -f "$WORK/deaths.stats" ] && cat "$WORK/deaths.stats"
  [ -f "$WORK/faults.stats" ] && cat "$WORK/faults.stats"
  echo "schema_changes=$(cat "$WORK/schema.count" 2>/dev/null || echo 0)"
  # the mode of the row metadata of the source: the capture needs the column names of a position
  # to rebuild the schema of a position that lies before a DDL
  echo "row_metadata=$(row_metadata_mode)"
  # the mode of the row image of the source: the capture needs the whole row, the columns that did
  # not change are not in the image of a row otherwise
  echo "row_image=$(row_image_mode)"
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
  --sink-log "$WORK/sink-a.log"
  --sink-log "$WORK/sink-b.log"
  --source-tsv "$WORK/source.tsv"
  --columns "$COLUMNS"
  # the table of the source and the table of the sink side are compared one by one: the members
  # of the group of the sink land the table of the sink side, and the order in which they land
  # it does not matter
  --table t_order
  --sink-table "$SINK_TABLE"
  --source-tsv-sink "$WORK/source-sink.tsv"
  --capture-status "$WORK/capture-status.json"
  --capture-log "$WORK/a.log"
  --capture-log "$WORK/b.log"
  --sink-status "$WORK/sink-status.json"
  --chaos-log "$WORK/chaos.log"
  --stats "$WORK/stats.env"
  --out "$WORK/report.md"
)
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  REPORT_ARGS+=(--summary "$GITHUB_STEP_SUMMARY")
fi

# the status of the capture: the two replicas are merged (the role of the leader, the sum of the
# counters of the rows that could not be decoded)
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
        "blocked": a.get("schema", {}).get("blocked", 0) + b.get("schema", {}).get("blocked", 0),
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
