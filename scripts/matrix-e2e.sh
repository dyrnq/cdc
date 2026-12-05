#!/usr/bin/env bash
#
# The end-to-end matrix of the product.
#
# The product has three axes that can be combined:
#
#   the message queue   redis | kafka | rocketmq
#   the HA mode         none | jdbc | zookeeper | redis
#   the landing         log | jdbc | postgresql | es
#
# The version of MySQL is not one of the axes: every cell of a run reads the same source, so the
# version is a property of the run (the image of the source is given with MATRIX_MYSQL_IMAGE).
# The cells are the same whatever the version is, and a run of a version proves that they hold on
# it.
#
# Every combination of them is a cell of the matrix, and every cell is verified the same way:
# the rows of the source land in the destination (row by row, the values byte for byte), and the
# HA mode hands the stream over to the other replica when the leader dies (the epoch moves on and
# the new leader resumes from the shared offset).
#
# The single instance deployment (the offset in a file) has no other replica to hand the stream
# over to: the capture is killed and started again there, and it has to resume from its file (the
# rows it published before the crash must not be published again).
#
# A cell can also read the binlog in the GTID mode (the position is the set of the transactions
# that the server has executed, and not the file and the position in the binlog): the last
# component of the name of the cell says it (mq/ha/sink/gtid). The GTID mode needs a source that
# has the GTID mode of MySQL turned on: the driver starts one with docker for those cells (the
# source of the other cells does not need it).
#
# The last component of the name of a cell is the variant of the cell, and a cell can have more
# than one (mq/ha/sink/gtid,nokey):
#
#   gtid   the capture reads the binlog in the GTID mode
#   nokey  the capture builds no key (the option key-strategy=NONE): the rows have no identity
#          of their own, and the landing has to find the row that a change replaces in the
#          image before the change
#
# Every cell but the ones that are left out is put under a fault: a toxiproxy sits between the
# cell and the source (and between the cell and the queue, when the queue is a single server),
# and the fault cuts the connections or slows them down. The capture has to reconnect and to
# resume from its offset, and no row may be lost on the way. The type of the fault rotates over
# the faulted cells, so that a run that has four of them covers a network partition, a broken
# connection, a slow source and a slow link.
#
#   MATRIX_TIER=smoke ./scripts/matrix-e2e.sh                  # the key combinations
#   MATRIX_TIER=pr MATRIX_PARALLEL=4 ./scripts/matrix-e2e.sh   # the pairwise array
#   MATRIX_TIER=full MATRIX_PARALLEL=4 ./scripts/matrix-e2e.sh  # the whole matrix
#   MATRIX_TIER=gtid ./scripts/matrix-e2e.sh                   # the cells of the GTID mode only
#   MATRIX_CELLS=redis/jdbc/jdbc,redis/none/log ./scripts/matrix-e2e.sh   # these cells only
#   MATRIX_FAULT=none ./scripts/matrix-e2e.sh                  # without any fault
#
# The cells are isolated from each other: every cell has its own database of the source, its own
# table of the shared offset, its own lock, its own keys of the Redis, its own path of ZooKeeper,
# its own consumer group, its own destination and its own ports. The cells can therefore run at
# the same time.
#
# A markdown report of the run (a table per landing, the queue on the rows and the HA mode on the
# columns) is rendered at the end: $WORK/report.md. It is appended to the summary of the job when
# the CI runs it (the variable GITHUB_STEP_SUMMARY).
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a Redis on 127.0.0.1:6379, the built
# capture and sink jars, the built add-on jars (the implementations of the queue, the backends of
# the HA mode and the landings), the mysql and the psql clients, curl and python3. The cells of
# PostgreSQL need a PostgreSQL, the cells of ZooKeeper a ZooKeeper, the cells of Elasticsearch an
# Elasticsearch (the script starts one with docker when there is none).
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   MATRIX_MYSQL_IMAGE             the image of the source of the run (default: empty, the source
#                                  that is already there is used). When it is set, the driver
#                                  starts a MySQL of that image and the cells of the run read it:
#                                  the version of MySQL is a property of the whole run, not an
#                                  axis of the matrix (the number of the cells would explode).
#   MATRIX_MYSQL_MANAGE            auto (start a source when an image is given), 1 (always start
#                                  one), 0 (never start one)
#   CDC_USER, CDC_PASSWORD         the account of the capture
#   PG_HOST, PG_PORT               the destination PostgreSQL (default 127.0.0.1:5432)
#   PG_USER, PG_PASSWORD, PG_DATABASE      the account of the destination
#   PG_CONTAINER                   the container of the PostgreSQL, used when the psql client is
#                                  not installed on the host
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   MATRIX_ES_URL                  the cluster of Elasticsearch (default http://127.0.0.1:9200)
#   GTID_HOST, GTID_PORT           the source of the cells of the GTID mode (default
#                                  127.0.0.1:3307)
#   MATRIX_TIER                    smoke | pr | full | gtid (default pr)
#   MATRIX_CELLS                   the cells of the run, comma separated (overrides the tier)
#   MATRIX_PARALLEL                the cells that run at the same time (default 1)
#   MATRIX_WORK                    the directory of the run (default /tmp/cdc-matrix-e2e)
#   MATRIX_FAULT                   the fault of the cells (auto, none, partition, timeout, latency,
#                                  bandwidth; default auto: the type rotates over the cells)
#   MATRIX_FAULT_EVERY             how many cells there are between two faulted ones (default 3)
#   MATRIX_FAULT_SECONDS           how long the fault lasts (default 8)
#   MATRIX_TOXIPROXY_MANAGE        auto (use the toxiproxy of the machine, start one when there is
#                                  none), 1 (always start one), 0 (never start one)
#   MATRIX_TOXIPROXY_IMAGE         the image of the toxiproxy
#   TOXIPROXY_API                  the address of the API of the toxiproxy (default
#                                  127.0.0.1:8474)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source=scripts/lib/cdc-key.sh
. "$ROOT/scripts/lib/cdc-key.sh"
# shellcheck source=scripts/lib/matrix-common.sh
. "$ROOT/scripts/lib/matrix-common.sh"
# shellcheck source=scripts/lib/matrix-source.sh
. "$ROOT/scripts/lib/matrix-source.sh"
# shellcheck source=scripts/lib/matrix-mq.sh
. "$ROOT/scripts/lib/matrix-mq.sh"
# shellcheck source=scripts/lib/matrix-ha.sh
. "$ROOT/scripts/lib/matrix-ha.sh"
# shellcheck source=scripts/lib/matrix-sink.sh
. "$ROOT/scripts/lib/matrix-sink.sh"
# shellcheck source=scripts/lib/matrix-gtid.sh
. "$ROOT/scripts/lib/matrix-gtid.sh"
# shellcheck source=scripts/lib/matrix-keys.sh
. "$ROOT/scripts/lib/matrix-keys.sh"
# shellcheck source=scripts/lib/matrix-fault.sh
. "$ROOT/scripts/lib/matrix-fault.sh"

CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REPORT="$ROOT/scripts/matrix-e2e-report.py"
# the verifier of the log landing: it rebuilds the state that the sink landed out of its log
LOG_REPORT="$ROOT/scripts/e2e-report.py"

WORK=${MATRIX_WORK:-/tmp/cdc-matrix-e2e}
CELLS_DIR="$WORK/cells"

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
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_USERNAME=${REDIS_USERNAME:-}
REDIS_AUTH=${REDIS_AUTH:-}
REDIS_DB=${REDIS_DB:-0}
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

# the brokers of the queue
# The port of the Kafka of the run: it is not the default one (9092), because that port is often
# taken by something else on a development machine.
KAFKA_PORT=${KAFKA_PORT:-19092}
KAFKA_BROKERS=${KAFKA_BROKERS:-"127.0.0.1:$KAFKA_PORT"}
# The name server of the RocketMQ of the run: it is not the default one (9876), because that port
# is often taken by another RocketMQ on a development machine, and the broker of the run has to
# be its own (the topics of the cells of the previous runs must not be there).
NAMESRV=${NAMESRV:-127.0.0.1:19876}
ZK_CONNECT=${ZK_CONNECT:-127.0.0.1:2181}
# the cluster of the destination of the cells of Elasticsearch
MATRIX_ES_URL=${MATRIX_ES_URL:-http://127.0.0.1:9200}

# the tier of the run and the way the cells are run
MATRIX_TIER=${MATRIX_TIER:-pr}
MATRIX_PARALLEL=${MATRIX_PARALLEL:-1}
MATRIX_CELLS=${MATRIX_CELLS:-}

# the faults of the cells: a toxiproxy sits between the cell and the source (and between the
# cell and the queue), and the fault is injected into the proxy of the cell alone.
MATRIX_FAULT=${MATRIX_FAULT:-auto}
MATRIX_FAULT_EVERY=${MATRIX_FAULT_EVERY:-3}
MATRIX_FAULT_SECONDS=${MATRIX_FAULT_SECONDS:-8}
# The toxiproxy of the faults: the adapter of it is scripts/lib/toxiproxy.sh, and the matrix
# gives it its own container (the one of the machine may be busy with another run).
TOXIPROXY_API=${TOXIPROXY_API:-127.0.0.1:8474}
TOXIPROXY_MANAGE=${TOXIPROXY_MANAGE:-${MATRIX_TOXIPROXY_MANAGE:-auto}}
TOXIPROXY_IMAGE=${TOXIPROXY_IMAGE:-${MATRIX_TOXIPROXY_IMAGE:-shopify/toxiproxy:latest}}
TOXIPROXY_CONTAINER=${TOXIPROXY_CONTAINER:-${MATRIX_TOXIPROXY_CONTAINER:-cdc-matrix-toxiproxy}}

# the ports of the cells: every cell has its own, so that the cells can run at the same time
MATRIX_CAPTURE_PORT_BASE=${MATRIX_CAPTURE_PORT_BASE:-8200}
MATRIX_SINK_PORT_BASE=${MATRIX_SINK_PORT_BASE:-8400}
MATRIX_SERVER_ID_BASE=${MATRIX_SERVER_ID_BASE:-20000}

# the axes of the matrix
MQ_AXIS=(redis kafka rocketmq)
HA_AXIS=(none jdbc zookeeper redis)
SINK_AXIS=(log jdbc postgresql es)

# the brokers that the run started
STARTED_KAFKA=0
STARTED_ROCKETMQ=0
STARTED_ES=0

# ---------------------------------------------------------------------------
# the cells of the tiers
# ---------------------------------------------------------------------------

# The cells of a tier: tier_cells <tier>
#
#   smoke  8 cells: every level of every axis is there, and the key combinations too (the HA
#          mode with a real landing, the Kafka with a landing, the Elasticsearch)
#   pr     16 cells: the pairwise array. Every pair of levels of two axes is in one cell: the
#          queue of a cell is the one of the two other axes (mq = (ha + sink) mod 3), so that
#          the 12 pairs of the queue and of the HA mode, the 12 pairs of the queue and of the
#          landing and the 16 pairs of the HA mode and of the landing are all covered
#   full   48 cells: the whole matrix
#   gtid   the cells of the GTID mode only
#
# Every tier but the one of the GTID mode also holds the cells of the scenarios: the cells of
# the GTID mode and the cells of the capture that builds no key (the two lists are added to the
# cells of the tier).
#
# The cells of the GTID mode are in every tier: they are the ones that prove that the capture
# reads the offset storage back when it reads the binlog in the GTID mode.
tier_cells() {
  local cells=()
  case "$1" in
    smoke)
      cells=(
        redis/none/log
        redis/jdbc/jdbc
        kafka/none/postgresql
        kafka/redis/es
        rocketmq/jdbc/log
        rocketmq/zookeeper/jdbc
        redis/zookeeper/es
        kafka/redis/jdbc
      )
      ;;
    pr)
      local h s
      for h in 0 1 2 3; do
        for s in 0 1 2 3; do
          cells+=("${MQ_AXIS[$(( (h + s) % 3 ))]}/${HA_AXIS[$h]}/${SINK_AXIS[$s]}")
        done
      done
      ;;
    full)
      local mq ha sink
      for mq in "${MQ_AXIS[@]}"; do
        for ha in "${HA_AXIS[@]}"; do
          for sink in "${SINK_AXIS[@]}"; do
            cells+=("$mq/$ha/$sink")
          done
        done
      done
      ;;
    gtid)
      cells=($GTID_CELLS)
      ;;
    *)
      echo "unknown tier: $1 (smoke, pr, full or gtid)" >&2
      return 1
      ;;
  esac
  if [ "$1" != "gtid" ]; then
    cells+=($GTID_CELLS)
    cells+=($NOKEY_CELLS)
  fi
  printf '%s\n' "${cells[@]}"
}

# ---------------------------------------------------------------------------
# the helpers of a cell
# ---------------------------------------------------------------------------

# The number of the messages the capture published: published_count <port>
published_count() {
  local count
  count=$(json_get "localhost:$1/status" published)
  [ -n "$count" ] || count=0
  echo "$count"
}

# The number of the messages the sink handled: handled_count <port>
handled_count() {
  local count
  count=$(json_get "localhost:$1/status" counters.handled)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Whether the sink of the cell is still running: sink_alive
#
# The sink binds its port before it creates its landing: a sink that dies in between (the
# destination is not reachable) leaves the port open for a moment. The liveness of the process
# is what tells the two apart.
sink_alive() {
  [ -n "$SINK_PID" ] || return 1
  kill -0 "$SINK_PID" 2>/dev/null
}

# Whether the landing of the sink is up: landing_ready <port>
#
# The sink waits for its landing and consumes nothing while the destination cannot be reached,
# so a sink whose landing is not up never drains anything.
landing_ready() {
  [ "$(json_get "localhost:$1/status" landingReady)" = "True" ]
}

# Waits until the landing of the sink is up: wait_for_landing_ready <port> <timeout>
#
# The sink that comes up without a landing is a sink that consumes nothing: the cell says that
# the sink did not come up instead of waiting for a drain that cannot happen.
wait_for_landing_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    landing_ready "$1" && return 0
    sink_alive || return 1
    sleep 1
  done
  return 1
}

# Waits until the capture is connected to MySQL: wait_for_connected <port> <timeout> [log]
#
# A capture that cannot bind its port is gone: waiting for it to connect would wait for nothing.
wait_for_connected() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(json_get "localhost:$1/status" connected)" = "True" ] && return 0
    if [ -n "${3:-}" ] && grep -q "Failed to bind" "$3" 2>/dev/null; then
      return 1
    fi
    sleep 1
  done
  return 1
}

# The reason why a capture did not come up: capture_failure_reason <log> <where>
capture_failure_reason() {
  if grep -q "Failed to bind" "$1" 2>/dev/null; then
    echo "the capture could not bind its port"
  else
    echo "the capture is not connected to $2"
  fi
}

# Waits until the replica is the leader: wait_for_leader <port> <timeout>
wait_for_leader() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(ha_role "$1")" = "leader" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the epoch of the shared offset moved on: wait_for_epoch <ha> <epoch> <timeout>
wait_for_epoch() {
  local deadline=$(( $(date +%s) + $3 )) epoch
  while [ "$(date +%s)" -lt "$deadline" ]; do
    epoch=$(ha_shared_epoch "$1")
    if [ -n "$epoch" ] && [ "$epoch" -gt "$2" ] 2>/dev/null; then
      echo "$epoch"
      return 0
    fi
    sleep 1
  done
  return 1
}

# The number of the messages the capture published: the counters of the two replicas are added
# up (the one that was killed keeps the count it had reached).
published_total() {
  local total=0 count
  for port in "$CAPTURE_PORT_A" "$CAPTURE_PORT_B"; do
    count=$(published_count "$port")
    total=$(( total + count ))
  done
  echo "$total"
}

# Waits until the capture published everything: the counter of the workload does not move anymore.
# The number of the messages comes out.
wait_for_published_stable() {
  local deadline=$(( $(date +%s) + 90 )) last=-1 stable=0 count
  while [ "$(date +%s)" -lt "$deadline" ]; do
    count=$(published_total)
    if [ "$count" = "$last" ]; then
      stable=$(( stable + 1 ))
      if [ "$stable" -ge 3 ]; then
        echo "$count"
        return 0
      fi
    else
      stable=0
      last="$count"
    fi
    sleep 2
  done
  return 1
}

# Waits until the sink consumed everything and its counter does not move anymore:
# wait_for_drain <port> <expected> <timeout>
#
# A sink that dies does not consume anything: waiting for it would wait for nothing, and the
# error of the drain ("the sink handled 0 messages") would hide the reason of the death. The
# death is told apart (SINK_DEAD), so that the cell says what really happened.
wait_for_drain() {
  local deadline=$(( $(date +%s) + $3 )) last=-1 stable=0 count
  SINK_DEAD=0
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if ! sink_alive; then
      SINK_DEAD=1
      return 1
    fi
    count=$(handled_count "$1")
    if [ "$count" = "$last" ] && [ "$count" -ge "$2" ]; then
      stable=$(( stable + 1 ))
      [ "$stable" -ge 3 ] && return 0
    else
      stable=0
      last="$count"
    fi
    sleep 2
  done
  return 1
}

# Waits until the capture published at least <want> messages (the two replicas are added up):
# wait_for_published_total <want> <timeout>
wait_for_published_total() {
  local deadline=$(( $(date +%s) + $2 )) count
  while [ "$(date +%s)" -lt "$deadline" ]; do
    count=$(published_total)
    [ "$count" -ge "$1" ] 2>/dev/null && return 0
    sleep 2
  done
  return 1
}

# Whether the connection of the capture on the port <port> is broken:
# wait_for_disconnected <port> <timeout>
wait_for_disconnected() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(json_get "localhost:$1/status" connected)" = "True" ] || return 0
    sleep 1
  done
  return 1
}

# Whether one of the replicas of the cell is connected to the source: cell_connected
#
# Only the leader reads the binlog, so the standby of a cell that has just taken over is the one
# that is connected.
cell_connected() {
  [ "$(json_get "localhost:$CAPTURE_PORT_A/status" connected)" = "True" ] && return 0
  [ "$(json_get "localhost:$CAPTURE_PORT_B/status" connected)" = "True" ] && return 0
  return 1
}

# Waits until one of the replicas of the cell is connected to the source:
# wait_for_cell_connected <timeout>
wait_for_cell_connected() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    cell_connected && return 0
    sleep 1
  done
  return 1
}

# Whether the position moved forward (or stayed where it was):
# position_not_backward <before> <after>
#
# The positions are of the form "file:position". The files of the binlog are numbered, so a
# different file is a position that moved forward.
position_not_backward() {
  python3 - "$1" "$2" <<'PY'
import sys


def parse(value):
    if not value or ":" not in value:
        return None
    file, _, position = value.rpartition(":")
    try:
        return file, int(position)
    except ValueError:
        return None


before = parse(sys.argv[1])
after = parse(sys.argv[2])
if before is None or after is None:
    # there is no position to compare
    sys.exit(0)
if before[0] == after[0]:
    sys.exit(0 if after[1] >= before[1] else 1)
# the binlog rotated: the files are numbered, so the new file is in front
sys.exit(0 if after[0] >= before[0] else 1)
PY
}

# The fault of the cell: fault_phase <fault> <ha>
#
# The fault is injected into the proxies of the cell: the source stops answering and the queue
# does too. A row is written while the fault is on: it has to cross the fault and land in the
# destination, the capture has to reconnect, and the position must not go backwards.
fault_phase() {
  local type="$1" ha="$2"
  local seconds="${MATRIX_FAULT_SECONDS:-8}"

  log "the fault of the cell: $type (the source and the queue stop answering for ${seconds}s)"

  local position_before published_before
  position_before=$(ha_shared_position "$ha")
  published_before=$(published_total)

  fault_cell_inject "$type"
  # the fault needs a moment to reach the connections that are open
  sleep 2

  # The row that crosses the fault: it is written while the source does not answer, so the
  # capture can only read it after the fault is over.
  mysql_root "$DB" -e "
    INSERT INTO $TABLE(order_no, amount, qty, note) VALUES
      ('MX-F',0.0000,0,'the row that crossed the fault');"

  if fault_breaks "$type"; then
    if wait_for_disconnected "$leader_port" 30; then
      pass "the fault broke the connection of the capture"
    else
      fail "the fault did not break the connection of the capture" \
           "the capture is still connected to the source after the fault"
    fi
  fi

  sleep "$seconds"

  fault_cell_release
  info "the fault is over"

  if fault_breaks "$type"; then
    if wait_for_cell_connected 90; then
      pass "the capture is connected to the source again after the fault"
    else
      fail "the capture did not reconnect to the source after the fault" \
           "neither of the replicas of the cell is connected to the source"
    fi
  fi

  # The row that crossed the fault is published: no row of the window of the fault is lost.
  if wait_for_published_total $(( published_before + 1 )) 120; then
    pass "the capture published the row that crossed the fault"
  else
    fail "the capture did not publish the row that crossed the fault" \
         "the capture published $(published_total) messages, it had published $published_before before the fault"
  fi

  # The position did not go backwards: the capture resumed where it stopped.
  local position_after
  position_after=$(ha_shared_position "$ha")
  if position_not_backward "$position_before" "$position_after"; then
    pass "the position did not go backwards during the fault ($position_before -> $position_after)"
  else
    fail "the position went backwards during the fault" \
         "the position was $position_before before the fault and $position_after after it"
  fi
}

# The column and the index that the evolution of the schema of the source touches.
DDL_COLUMN="scratch"
DDL_INDEX="idx_mx_scratch"

# The evolution of the schema of the source, and the way the destination follows it:
# ddl_phase <sink>
#
# A column is added to the table of the source, an index is created on it, and the index and the
# column are dropped again. The steps are applied one after the other, and the next one waits for
# the destination to have followed the previous one: the sink cannot apply the steps at once (the
# state in between would not be seen), and every step of the evolution is checked.
#
# The landing that applies the DDL of the source (the two JDBC ones) has to follow every step.
# The landing that does not (the log landing has no destination, an index of Elasticsearch has no
# table to alter) has to consume the messages of the DDL and to leave the destination alone.
ddl_phase() {
  local sink="$1"
  local before
  before=$(handled_count "$SINK_PORT")

  if sink_applies_ddl "$sink"; then
    mysql_root "$DB" -e "ALTER TABLE $TABLE ADD COLUMN $DDL_COLUMN VARCHAR(32) NULL;"
    if sink_wait_for_column "$sink" "$DDL_COLUMN" present 90; then
      pass "the destination has the column that the DDL of the source added"
    else
      fail "the destination does not have the column that the DDL of the source added" \
           "the columns of the destination are: $(sink_dest_columns "$sink" | tr '\n' ' ')"
    fi

    mysql_root "$DB" -e "ALTER TABLE $TABLE ADD INDEX $DDL_INDEX ($DDL_COLUMN);"
    if sink_wait_for_index "$sink" "$DDL_INDEX" present 90; then
      pass "the destination has the index that the DDL of the source created"
    else
      fail "the destination does not have the index that the DDL of the source created" \
           "the indexes of the destination are: $(sink_dest_indexes "$sink" | tr '\n' ' ')"
    fi

    mysql_root "$DB" -e "ALTER TABLE $TABLE DROP INDEX $DDL_INDEX;"
    if sink_wait_for_index "$sink" "$DDL_INDEX" absent 90; then
      pass "the index of the destination is gone"
    else
      fail "the index of the destination is not gone" \
           "the indexes of the destination are: $(sink_dest_indexes "$sink" | tr '\n' ' ')"
    fi

    mysql_root "$DB" -e "ALTER TABLE $TABLE DROP COLUMN $DDL_COLUMN;"
    if sink_wait_for_column "$sink" "$DDL_COLUMN" absent 90; then
      pass "the column of the destination is gone"
    else
      fail "the column of the destination is not gone" \
           "the columns of the destination are: $(sink_dest_columns "$sink" | tr '\n' ' ')"
    fi
  else
    # The DDL is not applied to the destination: the sink has to consume the messages of it, and
    # the destination must not change.
    mysql_root "$DB" -e "
      ALTER TABLE $TABLE ADD COLUMN $DDL_COLUMN VARCHAR(32) NULL;
      ALTER TABLE $TABLE ADD INDEX $DDL_INDEX ($DDL_COLUMN);
      ALTER TABLE $TABLE DROP INDEX $DDL_INDEX;
      ALTER TABLE $TABLE DROP COLUMN $DDL_COLUMN;"

    if wait_for_drain "$SINK_PORT" $(( before + 4 )) 120; then
      pass "the sink consumed the messages of the DDL of the source"
    else
      fail "the sink did not consume the messages of the DDL of the source" \
           "the sink handled $(handled_count "$SINK_PORT") messages instead of $(( before + 4 ))"
    fi
  fi

  # The schema of the destination is the schema of the source: the column that the DDL added is
  # gone and the index is gone.
  if sink_has_destination "$sink"; then
    local src_columns dst_columns
    src_columns=$(source_columns | sort)
    dst_columns=$(sink_dest_columns "$sink" | sort)
    if [ "$src_columns" = "$dst_columns" ]; then
      pass "the schema of the destination is the schema of the source"
    else
      fail "the schema of the destination is not the schema of the source" \
           "the source holds the columns: $(echo "$src_columns" | tr '\n' ' '), the destination holds: $(echo "$dst_columns" | tr '\n' ' ')"
    fi
  fi
}

# ---------------------------------------------------------------------------
# a cell
# ---------------------------------------------------------------------------

# Runs one cell of the matrix: run_cell <mq> <ha> <sink> <variant> <index> <fault>
#
# The variant of the cell is the list of its variants, separated by commas: "pos" (the file and
# the position in the binlog), "gtid" (the set of the transactions that the server has executed)
# and "nokey" (the capture builds no key).
#
# The fault is the type of the fault of the cell (empty when the cell has no fault): a proxy
# sits between the cell and the source, and the fault is injected into it.
#
# The cell runs in a subshell: its variables, its processes and its trap belong to it alone.
run_cell() {
  local mq="$1" ha="$2" sink="$3" variant="$4" idx="$5" fault="${6:-}"
  [ -n "$variant" ] || variant="pos"
  # The position mode of the capture and the strategy of its key: the two are independent, and a
  # cell can be in one, in the other, or in both.
  local position="pos" keys="pk"
  # The cells of a variant have their own names: they do not share the database, the topic, the
  # offset table and the lock with the cells of the other variants.
  local suffix=""
  case ",$variant," in
    *,gtid,*)
      position="gtid"
      suffix="${suffix}_gtid"
      ;;
  esac
  case ",$variant," in
    *,nokey,*)
      keys="none"
      suffix="${suffix}_nokey"
      ;;
  esac
  local cell="${mq}_${ha}_${sink}${suffix}"
  local started
  started=$(date +%s)

  CELL_FAILED=0
  CELL_DETAIL=""
  CELL_DIR="$CELLS_DIR/$cell"
  CHECKS="$CELL_DIR/checks.tsv"
  rm -rf "$CELL_DIR"
  mkdir -p "$CELL_DIR"

  # ---------------------------------------------------------------------------
  # the identity of the cell: everything it touches belongs to it alone
  # ---------------------------------------------------------------------------
  # The source of the cells of the GTID mode is a server of its own: it has the GTID mode of
  # MySQL turned on. It is also the destination of the landing of the cell and the storage of
  # the shared offset of its HA mode.
  if [ "$position" = "gtid" ]; then
    MYSQL_HOST="$GTID_HOST"
    MYSQL_PORT="$GTID_PORT"
  fi
  # The database of the source (the capture includes only this one, so the cells that run at the
  # same time do not see the tables of each other).
  DB="mx_${mq}_${ha}_${sink}${suffix}"
  TABLE="t_order"
  # The destination: a database of MySQL, a schema of PostgreSQL or the index of Elasticsearch.
  # It is not the database of the source: the fixture of the cell empties it.
  DEST="mxd_${mq}_${ha}_${sink}${suffix}"
  # The prefix of the keys of the Redis (the queue and the HA mode of the Redis).
  CELL_PREFIX="mx-${mq}-${ha}-${sink}${suffix}:"
  # The table of the shared offset of the jdbc backend.
  OFFSET_TABLE="cdc_offset_${mq}_${ha}_${sink}${suffix}"
  # The table of the terms of the jdbc backend: the fencing token lives there.
  OFFSET_TERM_TABLE="${OFFSET_TABLE}_term"
  # The name of the lock of the election.
  LOCK_NAME="cdc-mx-${mq}-${ha}-${sink}${suffix}"
  SOURCE_ID="$MYSQL_HOST:$MYSQL_PORT"
  # The identity of the stream of the capture: it is the address the capture talks to, which is
  # the proxy of the cell when the cell is faulted. The shared offset is stored under it.
  CAPTURE_SOURCE_ID="$SOURCE_ID"
  # The paths of the zookeeper backend.
  ZK_ROOT="/cdc-mx/${mq}-${ha}-${sink}${suffix}"
  ZK_OFFSET_PATH="$ZK_ROOT/offset"
  ZK_TERM_PATH="$ZK_OFFSET_PATH-term"
  ZK_ELECTION_PATH="$ZK_ROOT/election"
  # The keys of the Redis of the HA mode.
  REDIS_LOCK_KEY="${CELL_PREFIX}cdc:lock:${LOCK_NAME}"
  # The JDBC URLs of the destinations.
  MYSQL_DEST_URL="jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8"
  PG_DEST_URL="jdbc:postgresql://${PG_HOST}:${PG_PORT}/${PG_DATABASE}"
  # The ports of the cell: the ones of the base of the run when they are free, the ones of the
  # kernel otherwise. A cell that takes a port that is still held fights with the process that
  # holds it, and the application does not come up.
  local -a ports=()
  local port
  for port in $(( MATRIX_CAPTURE_PORT_BASE + 2 * idx )) \
              $(( MATRIX_CAPTURE_PORT_BASE + 2 * idx + 1 )) \
              $(( MATRIX_SINK_PORT_BASE + idx )); do
    if ! port_open 127.0.0.1 "$port"; then
      ports+=("$port")
    fi
  done
  if [ "${#ports[@]}" -lt 3 ]; then
    # Some of the ports of the base are taken: the kernel gives the missing ones.
    local -a extra=()
    read -r -a extra <<< "$(free_ports $(( 3 - ${#ports[@]} )))"
    ports+=("${extra[@]}")
  fi
  CAPTURE_PORT_A="${ports[0]}"
  CAPTURE_PORT_B="${ports[1]}"
  SINK_PORT="${ports[2]}"
  # The replica ids of the cell.
  SERVER_ID_A=$(( MATRIX_SERVER_ID_BASE + 2 * idx ))
  SERVER_ID_B=$(( MATRIX_SERVER_ID_BASE + 2 * idx + 1 ))

  CAPTURE_PID_A=""
  CAPTURE_PID_B=""
  SINK_PID=""
  # The sink died while it was consuming: the drain stops at once and the cell says that the
  # sink died instead of saying that it handled nothing.
  SINK_DEAD=0
  TAKEOVER_LATENCY=0

  # The address of the source that the capture talks to. It is the source of the machine, unless
  # the fault of the cell puts a proxy in front of it.
  CAPTURE_MYSQL_HOST="$MYSQL_HOST"
  CAPTURE_MYSQL_PORT="$MYSQL_PORT"

  # The processes of the cell are killed when it ends, and a cell that stops early is reported as
  # a failure instead of disappearing from the matrix.
  cell_cleanup() {
    local rc=$?
    kill -9 "$CAPTURE_PID_A" "$CAPTURE_PID_B" "$SINK_PID" 2>/dev/null || true
    fault_cell_cleanup "$cell"
    if [ "$rc" != "0" ] && [ ! -f "$CELLS_DIR/$cell.tsv" ]; then
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the cell stopped with the exit code $rc" "$fault"
    fi
  }
  trap cell_cleanup EXIT

  # ---------------------------------------------------------------------------
  # 1. the fixture
  # ---------------------------------------------------------------------------
  log "the fixture of the cell $cell"
  prepare_source
  prepare_account
  # The authentication of the account of the capture is checked before anything else: the capture
  # connects to the source without TLS, so the account has to authenticate with the plugin of
  # MySQL 8.0 (caching_sha2_password).
  verify_capture_auth
  ha_prepare "$ha"
  if [ "$ha" = "jdbc" ]; then
    # The table of the shared offset is created by the test: the account of the capture may not
    # have the right to create a table.
    prepare_offset_table
  fi
  sink_prepare "$sink"
  # The topic of the cell is created before the capture publishes into it: the broker would
  # create it with four queues, and the stream of a table has to stay in one queue to keep its
  # order (the DDL of the table has no key of its own).
  mq_prepare_topic "$mq"

  # The position of the first start of the capture in the GTID mode: the set of the transactions
  # that the source has executed. It is read after the fixture, so that the DDL of the fixture is
  # not captured again.
  local gtid_set=""
  if [ "$position" = "gtid" ]; then
    gtid_set=$(gtid_executed)
    if [ -n "$gtid_set" ]; then
      pass "the source has the GTID mode of MySQL turned on ($gtid_set)"
    else
      fail "the source does not have the GTID mode of MySQL turned on" \
           "the set of the executed transactions of $MYSQL_HOST:$MYSQL_PORT is empty"
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" \
        "the source does not have the GTID mode of MySQL turned on" "$fault"
      return 1
    fi
  fi

  # ---------------------------------------------------------------------------
  # 2. the add-on jars
  # ---------------------------------------------------------------------------
  # No implementation of the queue, no backend of the HA mode and no landing is built into the
  # applications: the jars are dropped into the lib/ directory, the launcher puts that directory
  # on the classpath.
  LIB_CAPTURE="$CELL_DIR/lib-capture"
  LIB_SINK="$CELL_DIR/lib-sink"
  mkdir -p "$LIB_CAPTURE" "$LIB_SINK"
  cp "$(mq_jar "$mq")" "$LIB_CAPTURE/"
  cp "$(mq_jar "$mq")" "$LIB_SINK/"
  local jar
  jar=$(ha_jar "$ha")
  if [ -n "$jar" ]; then
    cp "$jar" "$LIB_CAPTURE/"
  fi
  jar=$(sink_jar "$sink")
  if [ -n "$jar" ]; then
    cp "$jar" "$LIB_SINK/"
  fi

  # ---------------------------------------------------------------------------
  # 3. the capture
  # ---------------------------------------------------------------------------
  # The proxies of the cell: the capture talks to the source (and to the queue) through them, so
  # that the fault of the cell hits the cell alone and not the other cells of the run.
  if [ -n "$fault" ]; then
    log "the proxies of the cell $cell (the fault is $fault)"
    if fault_cell_prepare "$cell" "$MYSQL_HOST" "$MYSQL_PORT" "$mq"; then
      CAPTURE_MYSQL_HOST="$FAULT_SOURCE_HOST"
      CAPTURE_MYSQL_PORT="$FAULT_SOURCE_PORT"
      # The shared offset is stored under the identity of the stream of the capture, and that
      # identity is the address of the proxy now.
      CAPTURE_SOURCE_ID="$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT"
      if [ -n "$FAULT_MQ_PORT" ]; then
        MQ_REDIS_HOST="$FAULT_MQ_HOST"
        MQ_REDIS_PORT="$FAULT_MQ_PORT"
      fi
    else
      fail "the proxies of the cell could not be created" \
           "the toxiproxy on $TOXIPROXY_API did not answer"
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" \
        "the proxies of the cell could not be created" "$fault"
      return 1
    fi
  fi

  mq_capture_args "$mq"
  ha_capture_args "$ha"

  # The arguments of a replica of the capture: the queue, the HA mode and the takeover.
  capture_args() {
    CAPTURE_ARGS=(
      --server.port="$1"
      --cdc.capture.mysql.host="$CAPTURE_MYSQL_HOST"
      --cdc.capture.mysql.port="$CAPTURE_MYSQL_PORT"
      --cdc.capture.mysql.username="$CDC_USER"
      --cdc.capture.mysql.password="$CDC_PASSWORD"
      --cdc.capture.mysql.server-id="$2"
      --cdc.capture.mysql.include-databases="$DB"
      --cdc.capture.mq.env=PROD
    )
    CAPTURE_ARGS+=("${MQ_ARGS[@]}")
    CAPTURE_ARGS+=("${HA_ARGS[@]}")
    # The strategy of the key of the message: the rows have no identity of their own when the
    # capture builds no key.
    key_capture_args "$keys"
    if [ "$position" = "gtid" ]; then
      # The position of the first start: the set of the transactions that the source has executed.
      # The set of the offset storage is merged into it on every start, so that the capture
      # resumes where the previous one stopped.
      CAPTURE_ARGS+=("--cdc.capture.mysql.gtid-set=$gtid_set")
    fi
    if [ "$ha" != "none" ]; then
      # A fast takeover: the standby retries every second and the leader checks its lease every
      # two seconds.
      CAPTURE_ARGS+=(--cdc.capture.ha.retry-interval=1000 --cdc.capture.ha.lease-check-interval=2000)
    fi
  }

  log "the capture of the cell $cell (mq=$mq, ha=$ha)"
  # The ports of the cell have to be free: a process that is dying still holds its port.
  local port
  for port in "$CAPTURE_PORT_A" "$CAPTURE_PORT_B" "$SINK_PORT"; do
    if ! wait_for_port_free 127.0.0.1 "$port" 60; then
      fail "the port $port is not free" "something is still listening on the port $port"
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the port $port is not free" "$fault"
      return 1
    fi
  done

  # Starts a replica of the capture and waits for its control plane.
  #
  # A replica that cannot bind its port does not come up: the application stops when its server
  # does not come up. The port is asked of the kernel again and the replica is started again,
  # and the log of the attempt that failed is kept.
  #
  # The port that the replica uses and its process are in STARTED_CAPTURE_PORT and
  # STARTED_CAPTURE_PID: the port can change when the replica is started again.
  STARTED_CAPTURE_PORT=""
  STARTED_CAPTURE_PID=""
  start_capture() {
    local port="$1" server_id="$2" log_file="$3" attempt pid
    for attempt in 1 2 3; do
      capture_args "$port" "$server_id"
      CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" "${CAPTURE_ARGS[@]}" \
        > "$log_file" 2>&1 &
      pid=$!
      disown 2>/dev/null || true

      local deadline=$(( $(date +%s) + 30 ))
      while [ "$(date +%s)" -lt "$deadline" ]; do
        if port_open 127.0.0.1 "$port"; then
          STARTED_CAPTURE_PORT="$port"
          STARTED_CAPTURE_PID="$pid"
          return 0
        fi
        # The replica that did not bind its port is gone: there is no point in waiting for it.
        grep -q "Failed to bind" "$log_file" 2>/dev/null && break
        sleep 1
      done
      if port_open 127.0.0.1 "$port"; then
        STARTED_CAPTURE_PORT="$port"
        STARTED_CAPTURE_PID="$pid"
        return 0
      fi

      kill -9 "$pid" 2>/dev/null || true
      if grep -q "Failed to bind" "$log_file" 2>/dev/null; then
        cp "$log_file" "$log_file.attempt-$attempt"
        info "the capture could not bind the port $port, another port is tried"
        port=$(free_ports 1)
        continue
      fi
      return 1
    done
    return 1
  }

  if ! start_capture "$CAPTURE_PORT_A" "$SERVER_ID_A" "$CELL_DIR/capture-a.log"; then
    fail "the capture did not come up" \
         "$(capture_failure_reason "$CELL_DIR/capture-a.log" "$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT")"
    tail -20 "$CELL_DIR/capture-a.log" >&2 || true
    cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the capture did not come up" "$fault"
    return 1
  fi
  CAPTURE_PORT_A="$STARTED_CAPTURE_PORT"
  CAPTURE_PID_A="$STARTED_CAPTURE_PID"

  if ! wait_for_connected "$CAPTURE_PORT_A" 90 "$CELL_DIR/capture-a.log"; then
    fail "the capture did not connect to MySQL" \
         "$(capture_failure_reason "$CELL_DIR/capture-a.log" "$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT")"
    tail -20 "$CELL_DIR/capture-a.log" >&2 || true
    cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the capture did not connect to MySQL" "$fault"
    return 1
  fi
  pass "the capture is connected to $CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT"

  if [ "$ha" != "none" ]; then
    # The second replica competes for the lock.
    if ! start_capture "$CAPTURE_PORT_B" "$SERVER_ID_B" "$CELL_DIR/capture-b.log"; then
      fail "the second replica did not come up" \
           "$(capture_failure_reason "$CELL_DIR/capture-b.log" "$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT")"
      tail -20 "$CELL_DIR/capture-b.log" >&2 || true
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the second replica did not come up" "$fault"
      return 1
    fi
    CAPTURE_PORT_B="$STARTED_CAPTURE_PORT"
    CAPTURE_PID_B="$STARTED_CAPTURE_PID"

    # Exactly one of the replicas is the leader.
    local deadline=$(( $(date +%s) + 90 )) settled=0 role_a role_b
    while [ "$(date +%s)" -lt "$deadline" ]; do
      role_a=$(ha_role "$CAPTURE_PORT_A")
      role_b=$(ha_role "$CAPTURE_PORT_B")
      if { [ "$role_a" = "leader" ] && [ "$role_b" = "standby" ]; } \
         || { [ "$role_a" = "standby" ] && [ "$role_b" = "leader" ]; }; then
        settled=1
        break
      fi
      sleep 1
    done
    if [ "$settled" = "1" ]; then
      pass "exactly one of the replicas is the leader"
    else
      fail "the election did not settle" "the roles are $role_a/$role_b"
    fi

    # Both replicas are ready: the leader captures and the standby waits for the leader. A
    # standby that is not ready would be restarted by the orchestrator for ever.
    local ready_a ready_b
    wait_for_ready "$CAPTURE_PORT_A" 60
    wait_for_ready "$CAPTURE_PORT_B" 60
    ready_a=$(ready_code "$CAPTURE_PORT_A")
    ready_b=$(ready_code "$CAPTURE_PORT_B")
    if [ "$ready_a" = "200" ] && [ "$ready_b" = "200" ]; then
      pass "the leader and the standby are ready"
    else
      fail "a replica is not ready" "the replicas answer $ready_a and $ready_b on /ready"
    fi
  fi

  # ---------------------------------------------------------------------------
  # 4. the workload, the first phase
  # ---------------------------------------------------------------------------
  log "the rows of the first phase"
  mysql_root "$DB" -e "
    INSERT INTO $TABLE(order_no, amount, qty, note) VALUES
      ('MX-1',1.0000,1,'n1'),
      ('MX-2',2.0000,2,NULL),
      ('MX-3',3.0000,3,'n3'),
      ('MX-4',4.0000,4,'n4'),
      ('MX-5',5.0000,5,'n5');"

  local leader_port
  if [ "$ha" = "none" ] || [ "$(ha_role "$CAPTURE_PORT_A")" = "leader" ]; then
    leader_port="$CAPTURE_PORT_A"
  else
    leader_port="$CAPTURE_PORT_B"
  fi

  if wait_for_published "$leader_port" 5 60; then
    pass "the capture published the 5 rows of the first phase"
  else
    fail "the capture did not publish the 5 rows of the first phase" \
         "the capture published $(published_count "$leader_port") rows"
  fi

  # ---------------------------------------------------------------------------
  # 5. the fault of the cell
  # ---------------------------------------------------------------------------
  # The source and the queue of the cell stop answering for a while: the capture has to reconnect
  # and to resume from its offset, and the row that crosses the fault has to land.
  if [ -n "$fault" ]; then
    fault_phase "$fault" "$ha"
  fi

  # ---------------------------------------------------------------------------
  # 6. the failover of the HA mode, or the crash of the single replica
  # ---------------------------------------------------------------------------
  # The HA mode hands the stream over to the other replica: the epoch of the shared offset moves
  # on and the new leader resumes from the shared offset.
  #
  # The single instance deployment (the offset in a file) has no other replica to hand the stream
  # over to: the capture is killed and started again there. It has to resume from its file, and
  # the rows it published before the crash must not be published again.
  local failover=0
  local crash=0
  if [ "$ha" != "none" ]; then
    log "the leader of the cell $cell is killed (SIGKILL)"
    local leader_pid standby_port epoch_before position_before
    if [ "$(ha_role "$CAPTURE_PORT_A")" = "leader" ]; then
      leader_pid="$CAPTURE_PID_A"
      standby_port="$CAPTURE_PORT_B"
    else
      leader_pid="$CAPTURE_PID_B"
      standby_port="$CAPTURE_PORT_A"
    fi
    epoch_before=$(ha_shared_epoch "$ha")
    position_before=$(ha_shared_position "$ha")
    # a shared offset that is not there yet means that the first term did not bump the epoch
    [ -n "$epoch_before" ] || epoch_before=0
    info "the shared offset is at $position_before, the epoch is $epoch_before"
    local kill_at
    kill_at=$(date +%s)
    kill -9 "$leader_pid" 2>/dev/null || true

    if wait_for_leader "$standby_port" 90; then
      pass "the standby took over"
      failover=1
      TAKEOVER_LATENCY=$(( $(date +%s) - kill_at ))
      info "the takeover took ${TAKEOVER_LATENCY}s"
    else
      fail "the standby did not take over within 90s" \
           "the roles are $(ha_role "$CAPTURE_PORT_A")/$(ha_role "$CAPTURE_PORT_B")"
    fi

    # The fencing token of the shared offset moved on.
    local epoch_after
    epoch_after=$(wait_for_epoch "$ha" "$epoch_before" 60) || epoch_after=$(ha_shared_epoch "$ha")
    if [ -n "$epoch_after" ] && [ "$epoch_after" -gt "$epoch_before" ] 2>/dev/null; then
      pass "the fencing token moved on ($epoch_before -> $epoch_after)"
    else
      fail "the fencing token did not move on ($epoch_before -> $epoch_after)" \
           "the epoch of the shared offset is $epoch_after"
    fi

    # The new leader resumes from the shared offset.
    if [ "$position" = "gtid" ]; then
      # In the GTID mode the position is the set of the transactions: the new leader has to start
      # in the GTID mode, and its set has to cover the set of the shared offset (the offset
      # storage is read back in the GTID mode).
      gtid_resume_check "$standby_port" "$ha" "the new leader"
    else
      local start_offset
      start_offset=$(json_get "localhost:$standby_port/status" startOffset)
      if [ -z "$position_before" ]; then
        fail "the shared offset is empty" "the leader did not write the shared offset"
      else
        case "$start_offset" in
          *"$position_before (resume)"*)
            pass "the new leader resumed from the shared offset" ;;
          *)
            fail "the new leader did not resume from the shared offset" \
                 "the new leader starts at $start_offset, the shared offset was at $position_before" ;;
        esac
      fi
    fi

    leader_port="$standby_port"
    printf 'takeover\tthe replica on the port %s took over\n' "$standby_port" > "$CELL_DIR/chaos.log"
  else
    log "the capture of the cell $cell is killed (SIGKILL) and started again"
    crash=1

    # The offset is written after the delivery of a batch: the file has to be there before the
    # capture is killed. Without it the restart would start from the current offset of the
    # server, and the rows of the first phase would never be published.
    local saved
    local deadline=$(( $(date +%s) + 60 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
      saved=$(ha_shared_position none)
      [ -n "$saved" ] && break
      sleep 1
    done
    if [ -n "$saved" ]; then
      pass "the capture wrote its offset file ($saved)"
    else
      fail "the capture did not write its offset file" \
           "the file $CELL_DIR/offset.json is missing or empty"
    fi

    kill -9 "$CAPTURE_PID_A" 2>/dev/null || true
    if wait_for_port_free 127.0.0.1 "$CAPTURE_PORT_A" 60; then
      pass "the capture is gone"
    else
      fail "the capture did not release its port" \
           "the port $CAPTURE_PORT_A is still taken"
    fi
    # MySQL keeps the registration of the replica for a moment after the process is gone: the new
    # replica waits a little, so that it does not fight with the one that was killed.
    sleep 2

    if ! start_capture "$CAPTURE_PORT_A" "$SERVER_ID_A" "$CELL_DIR/capture-a-restart.log"; then
      fail "the capture did not come up again" \
           "$(capture_failure_reason "$CELL_DIR/capture-a-restart.log" "$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT")"
      tail -20 "$CELL_DIR/capture-a-restart.log" >&2 || true
      cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the capture did not come up again" "$fault"
      return 1
    fi
    CAPTURE_PORT_A="$STARTED_CAPTURE_PORT"
    CAPTURE_PID_A="$STARTED_CAPTURE_PID"
    leader_port="$CAPTURE_PORT_A"

    if wait_for_connected "$CAPTURE_PORT_A" 90 "$CELL_DIR/capture-a-restart.log"; then
      pass "the capture is connected to $CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT again"
    else
      fail "the capture did not connect to MySQL again" \
           "$(capture_failure_reason "$CELL_DIR/capture-a-restart.log" "$CAPTURE_MYSQL_HOST:$CAPTURE_MYSQL_PORT")"
      tail -20 "$CELL_DIR/capture-a-restart.log" >&2 || true
    fi

    # The capture resumes from the file of its offset.
    if [ "$position" = "gtid" ]; then
      # In the GTID mode the position is the set of the transactions: the capture has to start in
      # the GTID mode, and its set has to cover the set of the file (the offset storage is read
      # back in the GTID mode).
      gtid_resume_check "$CAPTURE_PORT_A" none "the capture"
    else
      local start_offset
      start_offset=$(json_get "localhost:$CAPTURE_PORT_A/status" startOffset)
      case "$start_offset" in
        *"$saved (resume)"*)
          pass "the capture resumed from the offset of the file" ;;
        *)
          fail "the capture did not resume from the offset of the file" \
               "the capture starts at $start_offset, the file held $saved" ;;
      esac
    fi

    # The file of the offset is still readable, and the offset did not move backwards.
    local after
    after=$(ha_shared_position none)
    if [ -n "$after" ]; then
      pass "the offset file is still valid after the crash ($after)"
    else
      fail "the offset file is broken after the crash" \
           "the file $CELL_DIR/offset.json cannot be read"
    fi

    # The rows of the first phase are not published again.
    sleep 3
    local replayed
    replayed=$(published_count "$CAPTURE_PORT_A")
    if [ "$replayed" -lt 5 ] 2>/dev/null; then
      pass "the capture did not publish the rows of the first phase again" \
           "the capture published $replayed messages after the restart"
    else
      fail "the capture published the rows of the first phase again" \
           "the capture published $replayed messages after the restart, the first phase had 5"
    fi
  fi

  # ---------------------------------------------------------------------------
  # 7. the workload, the second phase
  # ---------------------------------------------------------------------------
  log "the rows of the second phase"
  # The note of the last row holds the text of the Asian languages: the rows of the source and the
  # rows of the destination are compared byte by byte, so the text has to land as it was written
  # (the Chinese, the Japanese, the Korean and an emoji that is outside the Basic Multilingual
  # Plane).
  mysql_root "$DB" -e "
    INSERT INTO $TABLE(order_no, amount, qty, note) VALUES
      ('MX-6',6.0000,6,'n6'),
      ('MX-7',7.0000,7,'n7'),
      ('MX-8',8.0000,8,'中文-日本語-한국어-😀');
    UPDATE $TABLE SET amount=99.0000 WHERE order_no='MX-2';
    DELETE FROM $TABLE WHERE order_no='MX-3';"

  # The workload is over: the capture published everything.
  #
  # The number of the messages is the number of the workload (5 rows + 3 rows + 1 update + 1
  # deletion), not the counter of the capture: the replica that was killed took its count with
  # it, and the new leader may deliver the messages of the first phase again. The row that
  # crossed the fault is one of them.
  local expected=10
  [ -n "$fault" ] && expected=$(( expected + 1 ))
  wait_for_published_stable >/dev/null || true
  info "the capture published $(published_total) messages (the workload is $expected)"

  # ---------------------------------------------------------------------------
  # 8. the sink
  # ---------------------------------------------------------------------------
  # The sink starts after the workload: the topic of the cell exists already, so the sink finds
  # it at once (the RocketMQ needs the route of the broker, the Kafka the metadata of the topic).
  log "the sink of the cell $cell (sink=$sink)"
  mq_sink_args "$mq"
  sink_args "$sink"

  # Starts the sink of the cell and waits for its control plane.
  #
  # A sink that cannot bind its port does not come up: the application stops when its server
  # does not come up. The port is asked of the kernel again and the sink is started again, and
  # the log of the attempt that failed is kept.
  #
  # The port alone does not mean that the sink works: the sink binds its port before it creates
  # its landing, so a sink that dies in between (the destination is not reachable) leaves the
  # port open for a moment. The process has to be alive and the landing has to be up.
  start_sink() {
    local attempt
    for attempt in 1 2 3; do
      local sink_args_all=(
        --server.port="$SINK_PORT"
        --cdc.sink.mq.env=PROD
        --cdc.sink.mq.group-id="mx-${mq}-${ha}-${sink}"
        "--cdc.sink.mq.topic-pattern=$(mq_topic_pattern)"
        --cdc.sink.instance-id="mx-${mq}-${ha}-${sink}"
        --cdc.sink.dead-letter-dir="$CELL_DIR/dead-letter"
      )
      sink_args_all+=("${MQ_ARGS[@]}")
      sink_args_all+=("${SINK_ARGS[@]}")

      CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_SINK" "$SINK_LAUNCHER" "${sink_args_all[@]}" \
        > "$CELL_DIR/sink.log" 2>&1 &
      SINK_PID=$!
      disown 2>/dev/null || true

      local deadline=$(( $(date +%s) + 60 ))
      local ready=0
      while [ "$(date +%s)" -lt "$deadline" ]; do
        if port_open 127.0.0.1 "$SINK_PORT"; then
          # The sink binds its port before it creates its landing: a sink that dies in
          # between leaves the port open for a moment. The liveness of the process is
          # what tells the two apart.
          if ! sink_alive; then
            info "the sink died right after it bound the port $SINK_PORT"
            break
          fi
          # The landing has to be up before the sink lands anything: a sink whose
          # destination cannot be reached waits for it and consumes nothing.
          if wait_for_landing_ready "$SINK_PORT" 60; then
            ready=1
          else
            info "the landing of the sink did not come up: $(json_get "localhost:$SINK_PORT/status" landingError)"
          fi
          break
        fi
        # The sink that did not bind its port is gone: there is no point in waiting for it.
        grep -q "Failed to bind" "$CELL_DIR/sink.log" 2>/dev/null && break
        sleep 1
      done
      [ "$ready" = "1" ] && return 0

      kill -9 "$SINK_PID" 2>/dev/null || true
      SINK_PID=""
      if grep -q "Failed to bind" "$CELL_DIR/sink.log" 2>/dev/null; then
        cp "$CELL_DIR/sink.log" "$CELL_DIR/sink-attempt-$attempt.log"
        info "the sink could not bind the port $SINK_PORT, another port is tried"
        SINK_PORT=$(free_ports 1)
        continue
      fi
      return 1
    done
    return 1
  }

  if ! start_sink; then
    fail "the sink did not come up" "the sink did not come up on the port $SINK_PORT: $(tail -5 "$CELL_DIR/sink.log" 2>/dev/null | tr '\n' ' ')"
    tail -20 "$CELL_DIR/sink.log" >&2 || true
    cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "the sink did not come up" "$fault"
    return 1
  fi

  if wait_for_drain "$SINK_PORT" "$expected" 240; then
    pass "the sink consumed everything ($(handled_count "$SINK_PORT") messages)"
  else
    if [ "$SINK_DEAD" = "1" ]; then
      # The sink died: the reason is in its log, and it is the reason of the failure of the
      # cell (not the number of the messages it handled).
      fail "the sink died" \
           "the sink died while it was consuming: $(tail -5 "$CELL_DIR/sink.log" 2>/dev/null | tr '\n' ' ')"
    else
      fail "the sink did not consume everything" \
           "the sink handled $(handled_count "$SINK_PORT") messages of the $expected of the workload"
    fi
    # The state of the machine is kept: the port of the sink and the processes that hold it.
    ss -ltnp > "$CELL_DIR/listeners.txt" 2>&1 || true
  fi

  # The rows of the first phase are not published twice: the sink handles the messages of the
  # workload and nothing else. In the HA mode the takeover replays the first phase, so the count
  # is only exact in the single instance deployment.
  if [ "$crash" = "1" ]; then
    local handled
    handled=$(handled_count "$SINK_PORT")
    if [ "$handled" = "$expected" ]; then
      pass "the sink handled exactly the $expected messages of the workload"
    else
      fail "the sink handled $handled messages instead of the $expected of the workload" \
           "the sink handled $handled messages, the workload is $expected messages"
    fi
  fi

  # ---------------------------------------------------------------------------
  # 9. the evolution of the schema of the source
  # ---------------------------------------------------------------------------
  # The schema of the table of the source changes while the sink is running: the DDL of the source
  # is applied to the destination, and the destination has to follow every step of the evolution
  # and to end up with the schema of the source.
  log "the schema of the table of the source changes"
  ddl_phase "$sink"

  # ---------------------------------------------------------------------------
  # 10. the verification
  # ---------------------------------------------------------------------------
  log "the rows of the source and of the destination"
  source_rows > "$CELL_DIR/source.tsv"

  if [ "$sink" = "log" ]; then
    # The log landing: the state that the sink landed is rebuilt out of its log.
    local report_args=(
      --sink-log "$CELL_DIR/sink.log"
      --source-tsv "$CELL_DIR/source.tsv"
      --columns "$MATRIX_COLUMNS"
      --capture-status "$CELL_DIR/capture-status.json"
      --sink-status "$CELL_DIR/sink-status.json"
      --stats "$CELL_DIR/stats.env"
      --out "$CELL_DIR/report.md"
      # a failover is expected only when the cell had one
      --failover-required "$([ "$failover" = "1" ] && echo yes || echo no)"
    )
    if [ "$failover" = "1" ]; then
      report_args+=(--chaos-log "$CELL_DIR/chaos.log")
    fi
    curl -s --max-time 5 "localhost:$leader_port/status" > "$CELL_DIR/capture-status.json" 2>/dev/null || true
    curl -s --max-time 5 "localhost:$SINK_PORT/status" > "$CELL_DIR/sink-status.json" 2>/dev/null || true
    {
      echo "duration=$(( $(date +%s) - started ))"
      echo "failovers=$failover"
      echo "crashes=$crash"
      echo "inserted=$([ -n "$fault" ] && echo 9 || echo 8)"
      echo "updated=1"
      echo "deleted=1"
      echo "schema_changes=4"
      echo "leader_kills=$failover"
      echo "takeover_latency=${TAKEOVER_LATENCY:-0}"
      echo "takeover_min=${TAKEOVER_LATENCY:-0}"
      echo "takeover_max=${TAKEOVER_LATENCY:-0}"
    } > "$CELL_DIR/stats.env"

    if python3 "$LOG_REPORT" "${report_args[@]}" > "$CELL_DIR/verify.log" 2>&1; then
      pass "the rows the sink landed are the rows of the source"
    else
      fail "the rows the sink landed are not the rows of the source" \
           "$(grep -i 'the verification failed' "$CELL_DIR/verify.log" | head -1)"
      tail -20 "$CELL_DIR/verify.log" >&2 || true
    fi
  else
    sink_dest_rows "$sink" > "$CELL_DIR/dest.tsv"
    if diff -q "$CELL_DIR/source.tsv" "$CELL_DIR/dest.tsv" >/dev/null 2>&1; then
      pass "the rows of the destination are the rows of the source ($(grep -c . "$CELL_DIR/source.tsv") rows)"
    else
      fail "the rows of the destination are not the rows of the source" \
           "the source holds $(grep -c . "$CELL_DIR/source.tsv") rows, the destination holds $(grep -c . "$CELL_DIR/dest.tsv") rows"
      diff -u "$CELL_DIR/source.tsv" "$CELL_DIR/dest.tsv" >&2 || true
    fi
  fi

  # ---------------------------------------------------------------------------
  # 11. the result
  # ---------------------------------------------------------------------------
  cell_result "$cell" "$mq" "$ha" "$sink" "$variant" "$started" "" "$fault"
  return 0
}

# Waits until the capture published at least <want> messages:
# wait_for_published <port> <want> <timeout>
wait_for_published() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(published_count "$1")" -ge "$2" ] 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

# The result of the cell, in the file the report reads:
# cell_result <cell> <mq> <ha> <sink> <variant> <start> <detail>
cell_result() {
  local cell="$1" mq="$2" ha="$3" sink="$4" variant="$5" started="$6" detail="$7" fault="${8:-}"
  local status="ok" seconds=$(( $(date +%s) - started ))
  [ "$CELL_FAILED" = "1" ] && status="failed"
  [ -n "$detail" ] || detail="${CELL_DETAIL:-}"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$cell" "$mq" "$ha" "$sink" "$variant" "$status" "$seconds" "$detail" "$fault" > "$CELLS_DIR/$cell.tsv"
}

# ---------------------------------------------------------------------------
# the run
# ---------------------------------------------------------------------------

# The cells of the run: the ones of the environment, or the ones of the tier
run_cells() {
  if [ -n "$MATRIX_CELLS" ]; then
    printf '%s\n' "$MATRIX_CELLS" | tr ',' '\n' | sed 's/^ *//;s/ *$//' | grep -v '^$' || true
  else
    tier_cells "$MATRIX_TIER"
  fi
}

# The preconditions of the run: preconditions <cells...>
preconditions() {
  local cell mq ha sink variant
  local need_pg=0 need_zk=0 need_es=0 need_redis=0 need_kafka=0 need_rocketmq=0 need_gtid=0
  for cell in "$@"; do
    IFS=/ read -r mq ha sink variant <<< "$cell"
    case "$sink" in postgresql) need_pg=1 ;; es) need_es=1 ;; esac
    case "$ha" in zookeeper) need_zk=1 ;; esac
    case "$mq" in redis) need_redis=1 ;; kafka) need_kafka=1 ;; rocketmq) need_rocketmq=1 ;; esac
    case ",$variant," in *,gtid,*) need_gtid=1 ;; esac
  done

  [ -f "$CAPTURE_JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first" >&2; exit 1; }
  [ -f "$SINK_JAR" ] || { echo "the sink jar is missing, run './mvnw clean package' first" >&2; exit 1; }
  [ -f "$REPORT" ] || { echo "the report script is missing: $REPORT" >&2; exit 1; }
  command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
  command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
  command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
  # The source of the run: the one that is there, or the one of the image that the run asks for
  # (the version of MySQL is a property of the whole run).
  source_prepare || { echo "the source of the run is not there" >&2; exit 1; }
  mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
  info "the source of the run is the MySQL $(source_version) on $MYSQL_HOST:$MYSQL_PORT"

  # The jars of the add-ons that the cells need.
  local jar
  for mq in "${MQ_AXIS[@]}"; do
    jar=$(mq_jar "$mq")
    [ -f "$jar" ] || { echo "the add-on of the queue $mq is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
  done
  for ha in "${HA_AXIS[@]}"; do
    jar=$(ha_jar "$ha")
    [ -z "$jar" ] && continue
    [ -f "$jar" ] || { echo "the backend of the HA mode $ha is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
  done
  for sink in "${SINK_AXIS[@]}"; do
    jar=$(sink_jar "$sink")
    [ -z "$jar" ] && continue
    [ -f "$jar" ] || { echo "the landing $sink is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
  done

  if [ "$need_redis" = "1" ]; then
    python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
      --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" ping >/dev/null 2>&1 \
      || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
  fi
  if [ "$need_pg" = "1" ]; then
    # The client of PostgreSQL is either on the machine or in the container of the database.
    if ! command -v psql >/dev/null 2>&1; then
      if ! command -v docker >/dev/null 2>&1 \
         || ! docker ps --format '{{.Names}}' 2>/dev/null | grep -qx "$PG_CONTAINER"; then
        echo "the psql client is missing (and the container $PG_CONTAINER is not there)" >&2
        exit 1
      fi
    fi
    psql_root -c "SELECT 1" >/dev/null \
      || { echo "the PostgreSQL is not reachable on $PG_HOST:$PG_PORT" >&2; exit 1; }
  fi
  if [ "$need_zk" = "1" ]; then
    zk_cli ls / >/dev/null 2>&1 \
      || { echo "the ZooKeeper is not reachable on $ZK_CONNECT" >&2; exit 1; }
  fi
  if [ "$need_kafka" = "1" ]; then
    mq_prepare_broker kafka || { echo "the Kafka is not there" >&2; exit 1; }
  fi
  if [ "$need_rocketmq" = "1" ]; then
    mq_prepare_broker rocketmq || { echo "the RocketMQ is not there" >&2; exit 1; }
  fi
  if [ "$need_es" = "1" ]; then
    es_prepare || { echo "the Elasticsearch is not there" >&2; exit 1; }
  fi
  if [ "$need_gtid" = "1" ]; then
    gtid_prepare || { echo "the source of the cells of the GTID mode is not there" >&2; exit 1; }
  fi
  if [ "$FAULTS_ANY" = "1" ]; then
    # The toxiproxy is the tool that injects the faults: without it the faulted cells cannot be
    # put under a fault at all.
    toxiproxy_prepare || { echo "the toxiproxy is not there" >&2; exit 1; }
  fi
  info "the preconditions are met"
}

# ---------------------------------------------------------------------------
# 0. the run
# ---------------------------------------------------------------------------
CELLS=()
while IFS= read -r line; do
  [ -n "$line" ] && CELLS+=("$line")
done < <(run_cells)

[ "${#CELLS[@]}" -gt 0 ] || { echo "there is no cell to run" >&2; exit 1; }

# The fault of every cell of the run: the type rotates over the faulted cells, so that a run
# that has four of them covers the four types.
FAULTS=()
FAULTS_ANY=0
fault_no=0
for cell in "${CELLS[@]}"; do
  if fault_cell_enabled "${#FAULTS[@]}"; then
    FAULTS+=("$(fault_type_for "$fault_no")")
    fault_no=$(( fault_no + 1 ))
    FAULTS_ANY=1
  else
    FAULTS+=("")
  fi
done

log "the matrix: ${#CELLS[@]} cells (the tier is $MATRIX_TIER, $MATRIX_PARALLEL at a time)"
if [ "$FAULTS_ANY" = "1" ]; then
  log "the faults: $fault_no cells are faulted (every $MATRIX_FAULT_EVERY-th one)"
fi
preconditions "${CELLS[@]}"

rm -rf "$CELLS_DIR"
mkdir -p "$CELLS_DIR"

FAILED=0
idx=0
running=0
for cell in "${CELLS[@]}"; do
  IFS=/ read -r mq ha sink variant <<< "$cell"
  fault="${FAULTS[$idx]}"
  log "the cell $cell${fault:+ (the fault is $fault)}"
  (
    run_cell "$mq" "$ha" "$sink" "$variant" "$idx" "$fault"
  ) > "$CELLS_DIR/$idx.log" 2>&1 &
  idx=$(( idx + 1 ))
  running=$(( running + 1 ))
  if [ "$running" -ge "$MATRIX_PARALLEL" ]; then
    wait -n || true
    running=$(( running - 1 ))
  fi
done
wait || true

# ---------------------------------------------------------------------------
# the report
# ---------------------------------------------------------------------------
log "the report"
REPORT_ARGS=(
  --cells "$CELLS_DIR"
  --out "$WORK/report.md"
  --source "$(source_version)"
)
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  REPORT_ARGS+=(--summary "$GITHUB_STEP_SUMMARY")
fi
python3 "$REPORT" "${REPORT_ARGS[@]}" || FAILED=1

# The cells that failed are shown.
while IFS=$'\t' read -r cell mq ha sink variant status seconds detail; do
  if [ "$status" = "failed" ]; then
    printf '\033[1;31m  FAIL\033[0m %s (%s)\n' "$cell" "$detail"
    FAILED=1
  fi
done < <(cat "$CELLS_DIR"/*.tsv 2>/dev/null || true)

# The brokers that the run started are stopped.
stop_kafka
stop_rocketmq
stop_es
stop_gtid_server
stop_toxiproxy
stop_source_server

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end matrix passed\033[0m (%s cells)\n' "${#CELLS[@]}"
else
  printf '\033[1;31mthe end-to-end matrix FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
