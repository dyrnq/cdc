#!/usr/bin/env bash
#
# End-to-end verification of a cluster of three replicas of the capture.
#
#   ./scripts/ha-cluster-e2e.sh
#
# What it verifies:
#   1. three replicas of the same job compete for the lock of the source: exactly one of them is
#      the leader and the two others are standbys;
#   2. when the leader dies (SIGKILL) exactly one of the standbys takes over, the other one stays
#      a standby, the fencing token moves on and the new leader resumes from the shared offset;
#   3. a replica that comes back comes back as a standby;
#   4. the split brain: the leader is frozen (SIGSTOP, so it cannot see that it lost the
#      coordination), the lock of that replica is cut, another replica takes over, and the frozen
#      leader gives the leadership up as soon as it is resumed. It cannot move the shared offset
#      backwards: the fencing token rejects its writes;
#   5. the minority: a replica that is cut off from the coordination cannot take over, and it comes
#      back as a standby when the coordination is there again;
#   6. no row is lost and the rows keep their order.
#
# The coordination (the election and the shared offset) lives on the source MySQL, but every
# replica reaches it through proxies of its own: the lock of a replica and its shared offset have
# a path each, so the fault of one of them does not touch the other one, and the coordination of
# one replica can be cut without touching the stream of the data and without touching the other
# replicas. The server itself is never touched, so a run does not disturb the other tests of the
# machine.
#
# The messages go into a stream of Redis, so it needs a Redis on 127.0.0.1:6379 as well.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture jar, the built backend jar of the JDBC combination, the built cdc-mq-redis jar, a
# toxiproxy (the script starts one with docker when there is none) and python3 for the JSON
# parsing.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# the implementation of the message queue is an add-on jar: no implementation of the queue is
# built into the capture
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
# the backends of the HA mode are add-on jars as well
HA_JAR="$ROOT/cdc-ha-jdbc/target/cdc-ha-jdbc.jar"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"
# the faults of the coordination are injected into a toxiproxy
# shellcheck source=scripts/lib/toxiproxy.sh
. "$ROOT/scripts/lib/toxiproxy.sh"

WORK=${WORK:-/tmp/cdc-ha-cluster-e2e}
# the lib/ directory of the capture: the launcher puts it on the classpath
LIB_DIR="$WORK/lib"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

# the Redis that holds the messages (the stream of the topic)
REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_USERNAME=${REDIS_USERNAME:-}
REDIS_AUTH=${REDIS_AUTH:-}
REDIS_DB=${REDIS_DB:-0}
# the prefix of the keys of this run: it isolates the runs that share one Redis
REDIS_PREFIX=${REDIS_PREFIX:-"cdc-ha-cluster-e2e-$$-$(date +%s):"}

# the database of the data of this run: it is isolated from the other tests, so a run that shares
# the source with another one does not capture the rows of the other one
DB=${DB:-democl}
TABLE=${TABLE:-t_order}
# the topic the capture publishes into
TOPIC=${TOPIC:-"flink.$DB.$TABLE"}
MQ_STREAM_KEY="${REDIS_PREFIX}${TOPIC}"

# the coordination: the shared offset and the lock of the election
OFFSET_SCHEMA=${OFFSET_SCHEMA:-cdc}
OFFSET_TABLE=${OFFSET_TABLE:-cdc_offset_cluster}
# the table of the terms: the fencing token lives there, so that the restore of the offset does
# not move it
OFFSET_TERM_TABLE=${OFFSET_TERM_TABLE:-${OFFSET_TABLE}_term}
# the identity of the stream: the address of the source
SOURCE_ID="$MYSQL_HOST:$MYSQL_PORT"
# the name of the lock: it is the one of this test, so a run of another test (which coordinates
# through the same server) does not fight with it
LOCK_NAME=${LOCK_NAME:-"cdc-capture-cluster:$MYSQL_HOST:$MYSQL_PORT"}
JDBC_PARAMS=${JDBC_PARAMS:-"useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8"}
# the container of the toxiproxy of this run: it has a name of its own, so a run of another test
# on the same machine does not stop it
TOXIPROXY_CONTAINER=${TOXIPROXY_CONTAINER:-cdc-cluster-toxiproxy}

# the three replicas of the cluster
NAMES=(a b c)
PORT_A=${PORT_A:-8092}
PORT_B=${PORT_B:-8093}
PORT_C=${PORT_C:-8094}
SERVER_ID_A=${SERVER_ID_A:-10011}
SERVER_ID_B=${SERVER_ID_B:-10012}
SERVER_ID_C=${SERVER_ID_C:-10013}
PORTS=("$PORT_A" "$PORT_B" "$PORT_C")
SERVER_IDS=("$SERVER_ID_A" "$SERVER_ID_B" "$SERVER_ID_C")
# the proxies of the coordination of every replica: the lock and the shared offset have a path
# each, so one of them can be cut without touching the other one
LOCK_PROXIES=()
OFFSET_PROXIES=()
LOCK_PORTS=()
OFFSET_PORTS=()
for name in "${NAMES[@]}"; do
  LOCK_PROXIES+=("ha-cluster-$name-lock")
  OFFSET_PROXIES+=("ha-cluster-$name-offset")
  LOCK_PORTS+=("")
  OFFSET_PORTS+=("")
done
# the process of every replica
REPLICA_PIDS=()
PIDS=()

FAILED=0
CURRENT_PHASE="the run"
# the protection that kept the cluster of one leader during the split brain
PROTECTION="none"

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: check <ok|ko> <what> [<detail>]
check() {
  local result="$1" what="$2" detail="${3:-}"
  if [ "$result" = "ok" ]; then
    printf '\033[1;32m  PASS\033[0m %s\n' "$what"
  else
    printf '\033[1;31m  FAIL\033[0m %s\n' "$what"
    FAILED=1
  fi
  printf '%s\t%s\t%s\t%s\n' "$CURRENT_PHASE" "$what" "$result" "$detail" >> "$WORK/checks.tsv"
}

cleanup() {
  # the sampler stops first, it asks the replicas for their role
  rm -f "$WORK/sampling" 2>/dev/null || true
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for name in "${LOCK_PROXIES[@]:-}" "${OFFSET_PROXIES[@]:-}"; do
    [ -n "$name" ] && proxy_delete "$name" >/dev/null 2>&1 || true
  done
  stop_toxiproxy
}
trap cleanup EXIT

mysql_root() {
  mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASSWORD" "$@" 2>/dev/null
}

# How the script talks to the Redis: the helper speaks RESP itself, so neither redis-cli nor
# redis-py has to be installed on the machine that runs the test.
redis_cmd() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" "$@"
}

# the bodies of the entries of a stream, one per line
redis_stream() {
  redis_cmd stream --key "$1" 2>/dev/null || true
}

# removes the keys of a previous run
redis_del() {
  local args=() key
  for key in "$@"; do
    args+=(--key "$key")
  done
  [ "${#args[@]}" -gt 0 ] || return 0
  redis_cmd del "${args[@]}" >/dev/null 2>&1 || true
}

# The role of a replica: leader / standby / unreachable
role_of() {
  local port="$1" timeout="${2:-3}"
  curl -s --max-time "$timeout" "localhost:$port/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["ha"]["role"])' 2>/dev/null || echo "unreachable"
}

# the number of the delivered rows (op=0) in the stream of the topic
delivered_rows() {
  redis_stream "$MQ_STREAM_KEY" | grep -o '"op":0' | wc -l
}

# the order_no of the delivered rows, in the delivery order
delivered_order_nos() {
  redis_stream "$MQ_STREAM_KEY" | grep -oE '"order_no":"[^"]*"' | sed 's/.*:"//; s/"$//'
}

wait_for_role() {
  local port="$1" want="$2" timeout="$3"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(role_of "$port")" = "$want" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the server of the replica answers.
wait_for_http() {
  local port="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    curl -s --max-time 2 "localhost:$port/status" >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}

# The roles of the three replicas, in the order of the replicas
roles_snapshot() {
  local out="" port
  for port in "${PORTS[@]}"; do
    out="$out $(role_of "$port")"
  done
  echo "${out# }"
}

# the number of the leaders of a snapshot of the roles
count_leaders() {
  printf '%s\n' "$1" | tr ' ' '\n' | grep -c '^leader$' || true
}

# Waits until the cluster has the given number of leaders.
wait_for_leaders() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(count_leaders "$(roles_snapshot)")" = "$want" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until one of the two replicas is the leader and the other one is a standby.
#
# The roles of the two are returned in ROLES ("<role of the first> <role of the second>").
wait_for_one_leader() {
  local port1="$1" port2="$2" timeout="$3"
  local deadline=$(( $(date +%s) + timeout ))
  local r1="unreachable" r2="unreachable"
  while [ "$(date +%s)" -lt "$deadline" ]; do
    r1=$(role_of "$port1")
    r2=$(role_of "$port2")
    ROLES="$r1 $r2"
    if { [ "$r1" = "leader" ] && [ "$r2" = "standby" ]; } \
       || { [ "$r1" = "standby" ] && [ "$r2" = "leader" ]; }; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until every row of the list is in the stream.
#
# The rows are looked for by their order_no and not counted: a row that is published twice (the
# at-least-once of a failover) must not pass for a row that is missing.
wait_for_order_nos() {
  local expected="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  local actual no
  while [ "$(date +%s)" -lt "$deadline" ]; do
    actual=$(delivered_order_nos | tr '\n' ' ')
    local missing=""
    for no in $expected; do
      echo "$actual" | grep -q "$no" || missing="$missing $no"
    done
    [ -z "$missing" ] && return 0
    sleep 1
  done
  return 1
}

# the index of the replica that is the leader, -1 when there is none
leader_index() {
  local i
  for i in "${!PORTS[@]}"; do
    if [ "$(role_of "${PORTS[$i]}")" = "leader" ]; then
      echo "$i"
      return 0
    fi
  done
  echo "-1"
  return 1
}

# the position (file:position) of the shared offset
shared_position() {
  mysql_root -N -B -e "SELECT CONCAT(binlog_file,':',binlog_position)
                       FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
}

# the fencing token of the shared offset
shared_epoch() {
  mysql_root -N -B -e "SELECT epoch FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
}

# Whether the second offset is not behind the first one: offset_forward <old> <new>
offset_forward() {
  local old="$1" new="$2"
  [ -z "$old" ] && return 0
  [ -z "$new" ] && return 1
  local old_file="${old%%:*}" old_pos="${old##*:}"
  local new_file="${new%%:*}" new_pos="${new##*:}"
  if [ "$old_file" = "$new_file" ]; then
    [ "$new_pos" -ge "$old_pos" ]
    return
  fi
  # another binlog file: the number of the file decides (the position starts over in it)
  local old_no new_no
  old_no=$(printf '%s' "$old_file" | grep -oE '[0-9]+$' || true)
  new_no=$(printf '%s' "$new_file" | grep -oE '[0-9]+$' || true)
  if [ -z "$old_no" ] || [ -z "$new_no" ]; then
    return 0
  fi
  [ "$new_no" -ge "$old_no" ]
}

# The sampler of the roles: one line per sample with the role of every replica and the column of
# the replica that is frozen (a frozen replica cannot write anything, it is stopped in the middle
# of its work, so it is not counted as a leader).
sample_roles() {
  while [ -f "$WORK/sampling" ]; do
    local frozen="" port
    [ -f "$WORK/frozen" ] && frozen=$(cat "$WORK/frozen" 2>/dev/null || true)
    printf '%s\t%s' "$(date +%s)" "$frozen" >> "$WORK/roles.tsv"
    for port in "${PORTS[@]}"; do
      printf '\t%s' "$(role_of "$port" 1)" >> "$WORK/roles.tsv"
    done
    printf '\n' >> "$WORK/roles.tsv"
    sleep 0.5
  done
}

# The biggest number of leaders that were alive at the same time (the frozen one is not counted).
max_leaders() {
  awk -F'\t' '
    {
      frozen = $2 + 0
      count = 0
      for (i = 3; i <= NF; i++) {
        if (i != frozen && $i == "leader") count++
      }
      if (count > max) max = count
    }
    END { print max + 0 }
  ' "$WORK/roles.tsv" 2>/dev/null || echo 0
}

# Starts a replica: start_replica <index> <log>
#
# The replica reaches the lock and the shared offset through the proxies of its own, so the
# coordination of one replica can be cut without touching the others.
start_replica() {
  local index="$1" log="$2"
  local port="${PORTS[$index]}" server_id="${SERVER_IDS[$index]}"
  local lock_url="jdbc:mysql://127.0.0.1:${LOCK_PORTS[$index]}/?${JDBC_PARAMS}"
  local offset_url="jdbc:mysql://127.0.0.1:${OFFSET_PORTS[$index]}/?${JDBC_PARAMS}"
  local args=(
    --server.port="$port"
    --cdc.capture.mysql.host="$MYSQL_HOST"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$CDC_USER"
    --cdc.capture.mysql.password="$CDC_PASSWORD"
    --cdc.capture.mysql.server-id="$server_id"
    --cdc.capture.mysql.include-databases="$DB"
    # the messages are published into a stream of Redis
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX"
    # no "ha.enabled": the configured election turns the HA mode on by itself
    --cdc.capture.ha.elector=jdbc
    --cdc.capture.ha.lock-name="$LOCK_NAME"
    --cdc.capture.ha.retry-interval=1000
    --cdc.capture.ha.lease-check-interval=10000
    --cdc.capture.offset-store=jdbc
    --cdc.capture.offset-options.url="$offset_url"
    --cdc.capture.offset-options.username="$CDC_USER"
    --cdc.capture.offset-options.password="$CDC_PASSWORD"
    --cdc.capture.offset-options.schema="$OFFSET_SCHEMA"
    --cdc.capture.offset-options.table="$OFFSET_TABLE"
    --cdc.capture.offset-options.auto-create=false
    --cdc.capture.ha.options.url="$lock_url"
    --cdc.capture.ha.options.username="$CDC_USER"
    --cdc.capture.ha.options.password="$CDC_PASSWORD"
    # the lease of the leadership (the timeout of the idle session of the lock) has to be longer
    # than the intervals of the capture below: a lease that expires before it is renewed costs
    # the leadership over and over again, and the capture refuses such a combination
    --cdc.capture.ha.options.lease-ms=30000
  )
  CDC_JAR="$JAR" CDC_LIB="$LIB_DIR" "$LAUNCHER" "${args[@]}" > "$log" 2>&1 &
  local pid=$!
  REPLICA_PIDS[$index]=$pid
  PIDS+=("$pid")
  # the shell does not have to report the death of the replica when it is killed
  disown 2>/dev/null || true
  echo "$pid"
}

# the log of a replica
replica_log() {
  echo "$WORK/$1.log"
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
[ -f "$JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first"; exit 1; }
[ -f "$MQ_JAR" ] || { echo "the message queue jar is missing: $MQ_JAR, run './mvnw clean install' first"; exit 1; }
[ -f "$HA_JAR" ] || { echo "the backend jar is missing: $HA_JAR, run './mvnw clean install' first"; exit 1; }
command -v curl >/dev/null || { echo "curl is missing"; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing"; exit 1; }
[ -f "$REDIS_SCRIPT" ] || { echo "the Redis helper is missing: $REDIS_SCRIPT"; exit 1; }
mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT"; exit 1; }
redis_cmd ping >/dev/null 2>&1 || { echo "Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }

rm -rf "$WORK"
mkdir -p "$LIB_DIR" "$WORK"
: > "$WORK/checks.tsv"
: > "$WORK/roles.tsv"

# the backends of the HA mode and the implementation of the queue are add-on jars: the capture
# only finds them when they are on the classpath, and the launcher only puts the lib/ directory
# on it
cp "$HA_JAR" "$LIB_DIR/"
cp "$MQ_JAR" "$LIB_DIR/"
log "installed the backend and the message queue into $LIB_DIR"

# ---------------------------------------------------------------------------
# 1. the fixture
# ---------------------------------------------------------------------------
CURRENT_PHASE="the fixture"
log "preparing the source, the shared offset and the proxies of the coordination"
# The source has to send the column names of the position in the binlog: the capture rebuilds the
# schema of a table from them when the source is ahead of it. Without them the capture blocks on
# the rows of that window: they are not lost, but they are not published either.
if ! enable_row_metadata; then
  echo "the source does not send the row metadata (the server did not accept binlog_row_metadata=FULL)" >&2
  exit 1
fi
# The source has to send the whole row: the columns that did not change are not in the image of a
# row otherwise, and the landing would overwrite them with NULL.
if ! enable_row_image; then
  echo "the source does not send the whole row (the server did not accept binlog_row_image=FULL)" >&2
  exit 1
fi
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
CREATE TABLE IF NOT EXISTS $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  PRIMARY KEY(id),
  UNIQUE KEY uk_order_no(order_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DELETE FROM $DB.$TABLE;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;

CREATE DATABASE IF NOT EXISTS $OFFSET_SCHEMA;
CREATE TABLE IF NOT EXISTS $OFFSET_SCHEMA.$OFFSET_TABLE (
  source_id       VARCHAR(191) NOT NULL,
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS $OFFSET_SCHEMA.$OFFSET_TERM_TABLE (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DELETE FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID';
DELETE FROM $OFFSET_SCHEMA.$OFFSET_TERM_TABLE WHERE source_id = '$SOURCE_ID';
GRANT SELECT, INSERT, UPDATE ON $OFFSET_SCHEMA.$OFFSET_TABLE TO '$CDC_USER'@'%';
GRANT SELECT, INSERT, UPDATE ON $OFFSET_SCHEMA.$OFFSET_TERM_TABLE TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
# the keys of a previous run would keep its entries and its epoch
redis_del "$MQ_STREAM_KEY"
check ok "the fixture is ready" "the database $DB, the offset table $OFFSET_SCHEMA.$OFFSET_TABLE"

# ---------------------------------------------------------------------------
# 2. the proxies of the coordination
# ---------------------------------------------------------------------------
CURRENT_PHASE="the coordination"
log "starting the proxies of the coordination"
toxiproxy_prepare || exit 1
for i in "${!LOCK_PROXIES[@]}"; do
  port=$(proxy_create "${LOCK_PROXIES[$i]}" "$MYSQL_HOST" "$MYSQL_PORT")
  if [ -z "$port" ]; then
    echo "the proxy ${LOCK_PROXIES[$i]} could not be created" >&2
    exit 1
  fi
  LOCK_PORTS[$i]="$port"
  port=$(proxy_create "${OFFSET_PROXIES[$i]}" "$MYSQL_HOST" "$MYSQL_PORT")
  if [ -z "$port" ]; then
    echo "the proxy ${OFFSET_PROXIES[$i]} could not be created" >&2
    exit 1
  fi
  OFFSET_PORTS[$i]="$port"
  info "the replica ${NAMES[$i]}: the lock through the port ${LOCK_PORTS[$i]}, the offset through the port ${OFFSET_PORTS[$i]}"
done
check ok "every replica has its own paths to the coordination" "the lock: ${LOCK_PORTS[*]}, the offset: ${OFFSET_PORTS[*]}"

# ---------------------------------------------------------------------------
# 3. the three replicas compete for the lock
# ---------------------------------------------------------------------------
CURRENT_PHASE="the three replicas"
log "starting the three replicas"
for i in "${!PORTS[@]}"; do
  start_replica "$i" "$(replica_log "${NAMES[$i]}")" >/dev/null
done
for i in "${!PORTS[@]}"; do
  wait_for_http "${PORTS[$i]}" 60 || true
done
wait_for_leaders 1 60 || true
ROLES=$(roles_snapshot)
info "the roles: $ROLES"
LEADERS=$(count_leaders "$ROLES")
if [ "$LEADERS" = "1" ]; then
  check ok "exactly one of the three replicas is the leader" "$ROLES"
else
  check ko "exactly one of the three replicas is the leader" "$ROLES"
fi
STANDBYS=$(printf '%s\n' "$ROLES" | tr ' ' '\n' | grep -c '^standby$' || true)
if [ "$STANDBYS" = "2" ]; then
  check ok "the two other replicas are standbys" "$ROLES"
else
  check ko "the two other replicas are standbys" "$ROLES"
fi

# the sampler of the roles runs from here on: it watches the cluster while the phases go on
: > "$WORK/roles.tsv"
touch "$WORK/sampling"
sample_roles &
SAMPLER_PID=$!
PIDS+=("$SAMPLER_PID")

# ---------------------------------------------------------------------------
# 4. the leader captures the stream
# ---------------------------------------------------------------------------
CURRENT_PHASE="the stream"
log "inserting the rows of the first phase"
mysql_root "$DB" -e "
  INSERT INTO $TABLE(order_no,amount) VALUES('CL-A1',1.0000),('CL-A2',2.0000),('CL-A3',3.0000);"
if wait_for_order_nos "CL-A1 CL-A2 CL-A3" 60; then
  check ok "the leader delivered the 3 rows" "$(delivered_rows) rows were delivered"
else
  check ko "the leader delivered the 3 rows" "$(delivered_rows) rows were delivered"
fi
POSITION_1=$(shared_position)
EPOCH_1=$(shared_epoch)
info "the shared offset is at $POSITION_1, the epoch is $EPOCH_1"
if [ -n "$POSITION_1" ]; then
  check ok "the leader wrote its offset into the shared storage" "$POSITION_1"
else
  check ko "the leader wrote its offset into the shared storage" "the offset is empty"
fi

# ---------------------------------------------------------------------------
# 5. the leader dies without any cleanup
# ---------------------------------------------------------------------------
CURRENT_PHASE="the failover"
log "killing the leader (SIGKILL)"
LEADER=$(leader_index || true)
if [ "$LEADER" = "-1" ]; then
  check ko "the leader was found" "no replica is the leader"
  exit 1
fi
info "the leader is the replica ${NAMES[$LEADER]} (the port ${PORTS[$LEADER]})"
kill -9 "${REPLICA_PIDS[$LEADER]}" 2>/dev/null || true
OTHERS=()
for i in "${!PORTS[@]}"; do
  [ "$i" != "$LEADER" ] && OTHERS+=("$i")
done
if wait_for_one_leader "${PORTS[${OTHERS[0]}]}" "${PORTS[${OTHERS[1]}]}" 90; then
  check ok "exactly one of the two standbys took over" "$ROLES"
  if [ "$(echo "$ROLES" | cut -d' ' -f1)" = "leader" ]; then
    NEW_LEADER=${OTHERS[0]}
    STANDBY_LEFT=${OTHERS[1]}
  else
    NEW_LEADER=${OTHERS[1]}
    STANDBY_LEFT=${OTHERS[0]}
  fi
  info "the new leader is the replica ${NAMES[$NEW_LEADER]}, the replica ${NAMES[$STANDBY_LEFT]} stays a standby"
else
  check ko "exactly one of the two standbys took over" "$ROLES"
  exit 1
fi
EPOCH_2=$(shared_epoch)
info "the epoch is now $EPOCH_2"
if [ -n "$EPOCH_2" ] && [ -n "$EPOCH_1" ] && [ "$EPOCH_2" -gt "$EPOCH_1" ]; then
  check ok "the fencing token has moved on" "$EPOCH_1 -> $EPOCH_2"
else
  check ko "the fencing token has moved on" "$EPOCH_1 -> $EPOCH_2"
fi
START_OFFSET=$(curl -s --max-time 5 "localhost:${PORTS[$NEW_LEADER]}/status" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["startOffset"])' 2>/dev/null || echo "")
info "the new leader resumes from: $START_OFFSET"
# the offset has to be the one of the shared storage: "(current offset)" would mean that the new
# leader did not find it and started from the current position of the server (the increment in
# between would be skipped)
case "$START_OFFSET" in
  *"$POSITION_1 (resume)"*) check ok "the new leader resumed from the shared offset" "$START_OFFSET" ;;
  *) check ko "the new leader resumed from the shared offset" "$START_OFFSET" ;;
esac

log "inserting the rows of the second phase"
mysql_root "$DB" -e "
  INSERT INTO $TABLE(order_no,amount) VALUES('CL-B1',10.0000),('CL-B2',20.0000);"
if wait_for_order_nos "CL-A1 CL-A2 CL-A3 CL-B1 CL-B2" 60; then
  check ok "the new leader delivered the 2 rows" "$(delivered_rows) rows were delivered"
else
  check ko "the new leader delivered the 2 rows" "$(delivered_rows) rows were delivered"
fi

# ---------------------------------------------------------------------------
# 6. the replica that was killed comes back
# ---------------------------------------------------------------------------
CURRENT_PHASE="the replica that comes back"
log "restarting the replica that was killed"
start_replica "$LEADER" "$(replica_log "${NAMES[$LEADER]}-again")" >/dev/null
if wait_for_role "${PORTS[$LEADER]}" standby 60; then
  check ok "the replica that was killed came back as a standby" "the port ${PORTS[$LEADER]}"
else
  check ko "the replica that was killed came back as a standby" "the role is $(role_of "${PORTS[$LEADER]}")"
fi
ROLES=$(roles_snapshot)
LEADERS=$(count_leaders "$ROLES")
if [ "$LEADERS" = "1" ]; then
  check ok "the cluster is again a leader and two standbys" "$ROLES"
else
  check ko "the cluster is again a leader and two standbys" "$ROLES"
fi

# ---------------------------------------------------------------------------
# 7. the split brain
# ---------------------------------------------------------------------------
CURRENT_PHASE="the split brain"
log "freezing the leader (SIGSTOP) and cutting the lock of its coordination"
LEADER=$(leader_index || true)
if [ "$LEADER" = "-1" ]; then
  check ko "the leader was found" "no replica is the leader"
  exit 1
fi
FROZEN="$LEADER"
info "the leader is the replica ${NAMES[$FROZEN]} (the port ${PORTS[$FROZEN]})"
# The replica is frozen: it cannot see that it lost the coordination, so it keeps believing that
# it is the leader. It is not counted as a leader while it is frozen: it cannot write anything.
kill -STOP "${REPLICA_PIDS[$FROZEN]}" 2>/dev/null || true
echo $((FROZEN + 3)) > "$WORK/frozen"
# The lock of the frozen replica is cut: its session on the server dies, the lock is released and
# another replica can take over. The path of its shared offset is left alone on purpose: the
# frozen leader is then able to write an offset it does not own any more, and the fencing token
# has to reject it.
fault_inject partition "${LOCK_PROXIES[$FROZEN]}"
info "the lock of the coordination of the replica ${NAMES[$FROZEN]} is cut"
OTHERS=()
for i in "${!PORTS[@]}"; do
  [ "$i" != "$FROZEN" ] && OTHERS+=("$i")
done
if wait_for_one_leader "${PORTS[${OTHERS[0]}]}" "${PORTS[${OTHERS[1]}]}" 90; then
  check ok "another replica took over while the old leader was frozen" "$ROLES"
  if [ "$(echo "$ROLES" | cut -d' ' -f1)" = "leader" ]; then
    NEW_LEADER=${OTHERS[0]}
  else
    NEW_LEADER=${OTHERS[1]}
  fi
  info "the new leader is the replica ${NAMES[$NEW_LEADER]}"
else
  check ko "another replica took over while the old leader was frozen" "$ROLES"
  NEW_LEADER=${OTHERS[0]}
fi
POSITION_2=$(shared_position)
EPOCH_3=$(shared_epoch)
info "the shared offset is at $POSITION_2, the epoch is $EPOCH_3"
if [ -n "$EPOCH_3" ] && [ -n "$EPOCH_1" ] && [ "$EPOCH_3" -gt "$EPOCH_1" ]; then
  check ok "the fencing token moved on when the new leader took over" "$EPOCH_1 -> $EPOCH_3"
else
  check ko "the fencing token moved on when the new leader took over" "$EPOCH_1 -> $EPOCH_3"
fi

log "inserting the rows of the third phase"
mysql_root "$DB" -e "
  INSERT INTO $TABLE(order_no,amount) VALUES('CL-C1',30.0000),('CL-C2',40.0000);"
if wait_for_order_nos "CL-A1 CL-A2 CL-A3 CL-B1 CL-B2 CL-C1 CL-C2" 60; then
  check ok "the new leader delivered the rows that crossed the split brain" "$(delivered_rows) rows were delivered"
else
  check ko "the new leader delivered the rows that crossed the split brain" "$(delivered_rows) rows were delivered"
fi

log "resuming the frozen leader (SIGCONT)"
kill -CONT "${REPLICA_PIDS[$FROZEN]}" 2>/dev/null || true
# The frozen leader reads the binlog again: it is behind the new leader, so it publishes the rows
# that the new leader has already published (the at-least-once of a failover) and it tries to
# write an offset it does not own any more.
sleep 3
FROZEN_LOG=$(replica_log "${NAMES[$FROZEN]}")
if grep -q "offset write was rejected\|offset write was fenced" "$FROZEN_LOG" 2>/dev/null; then
  PROTECTION="the fencing token"
  check ok "the frozen leader could not write the offset it does not own any more" \
    "$(grep -m1 -o 'The offset write was rejected[^\"]*' "$FROZEN_LOG" | cut -c1-140)"
elif grep -q "leadership was lost" "$FROZEN_LOG" 2>/dev/null; then
  PROTECTION="the verification of the lock"
  check ok "the frozen leader noticed that it had lost the leadership" \
    "$(grep -m1 -o 'The leadership was lost[^\"]*' "$FROZEN_LOG" | cut -c1-140)"
else
  check ko "the frozen leader noticed that it had lost the leadership" "the log has no message about it"
fi
if wait_for_role "${PORTS[$FROZEN]}" standby 60; then
  check ok "the frozen leader gave the leadership up" "the role is standby"
  rm -f "$WORK/frozen"
else
  check ko "the frozen leader gave the leadership up" "the role is $(role_of "${PORTS[$FROZEN]}")"
fi
POSITION_3=$(shared_position)
EPOCH_4=$(shared_epoch)
info "the shared offset is at $POSITION_3, the epoch is $EPOCH_4"
if offset_forward "$POSITION_2" "$POSITION_3"; then
  check ok "the shared offset did not go backwards" "$POSITION_2 -> $POSITION_3"
else
  check ko "the shared offset did not go backwards" "$POSITION_2 -> $POSITION_3"
fi
if [ -n "$EPOCH_4" ] && [ -n "$EPOCH_3" ] && [ "$EPOCH_4" -ge "$EPOCH_3" ]; then
  check ok "the fencing token did not go backwards" "$EPOCH_3 -> $EPOCH_4"
else
  check ko "the fencing token did not go backwards" "$EPOCH_3 -> $EPOCH_4"
fi

log "healing the coordination of the frozen leader"
fault_release "${LOCK_PROXIES[$FROZEN]}" "${OFFSET_PROXIES[$FROZEN]}"
sleep 5
ROLES=$(roles_snapshot)
if [ "$(role_of "${PORTS[$FROZEN]}")" = "standby" ]; then
  check ok "the frozen leader came back as a standby" "$ROLES"
else
  check ko "the frozen leader came back as a standby" "$ROLES"
fi
LEADERS=$(count_leaders "$ROLES")
if [ "$LEADERS" = "1" ]; then
  check ok "there is again exactly one leader" "$ROLES"
else
  check ko "there is again exactly one leader" "$ROLES"
fi

# ---------------------------------------------------------------------------
# 8. the minority
# ---------------------------------------------------------------------------
CURRENT_PHASE="the minority"
log "cutting a standby off from the coordination and killing the leader"
LEADER=$(leader_index || true)
MINORITY=-1
HEALTHY=-1
for i in "${!PORTS[@]}"; do
  if [ "$i" != "$LEADER" ]; then
    if [ "$MINORITY" = "-1" ]; then
      MINORITY="$i"
    else
      HEALTHY="$i"
    fi
  fi
done
if [ "$LEADER" = "-1" ] || [ "$MINORITY" = "-1" ] || [ "$HEALTHY" = "-1" ]; then
  check ko "the leader and the two standbys were found" "the roles: $ROLES"
  exit 1
fi
info "the leader is the replica ${NAMES[$LEADER]}, the replica ${NAMES[$MINORITY]} is cut off"
# the whole coordination of the standby is cut: it cannot take the lock and it cannot read the
# shared offset
fault_inject partition "${LOCK_PROXIES[$MINORITY]}" "${OFFSET_PROXIES[$MINORITY]}"
kill -9 "${REPLICA_PIDS[$LEADER]}" 2>/dev/null || true
if wait_for_one_leader "${PORTS[$HEALTHY]}" "${PORTS[$MINORITY]}" 90; then
  check ok "the replica that was not cut off took over" "$ROLES"
else
  check ko "the replica that was not cut off took over" "$ROLES"
fi
if [ "$(role_of "${PORTS[$MINORITY]}")" = "standby" ]; then
  check ok "the replica that was cut off did not take over" "the role is standby"
else
  check ko "the replica that was cut off did not take over" "the role is $(role_of "${PORTS[$MINORITY]}")"
fi

log "healing the coordination of the replica that was cut off"
fault_release "${LOCK_PROXIES[$MINORITY]}" "${OFFSET_PROXIES[$MINORITY]}"
sleep 5
ROLES=$(roles_snapshot)
if [ "$(role_of "${PORTS[$MINORITY]}")" = "standby" ]; then
  check ok "the replica that was cut off came back as a standby" "$ROLES"
else
  check ko "the replica that was cut off came back as a standby" "$ROLES"
fi
LEADERS=$(count_leaders "$ROLES")
if [ "$LEADERS" = "1" ]; then
  check ok "the cluster is a leader and two standbys again" "$ROLES"
else
  check ko "the cluster is a leader and two standbys again" "$ROLES"
fi

log "inserting the rows of the fourth phase"
mysql_root "$DB" -e "
  INSERT INTO $TABLE(order_no,amount) VALUES('CL-D1',50.0000),('CL-D2',60.0000);"
if wait_for_order_nos "CL-A1 CL-A2 CL-A3 CL-B1 CL-B2 CL-C1 CL-C2 CL-D1 CL-D2" 60; then
  check ok "the leader delivered the rows of the last phase" "$(delivered_rows) rows were delivered"
else
  check ko "the leader delivered the rows of the last phase" "$(delivered_rows) rows were delivered"
fi

# ---------------------------------------------------------------------------
# 9. the verification of the stream
# ---------------------------------------------------------------------------
CURRENT_PHASE="the stream"
log "checking the continuity of the stream"
EXPECTED="CL-A1 CL-A2 CL-A3 CL-B1 CL-B2 CL-C1 CL-C2 CL-D1 CL-D2"
ACTUAL=$(delivered_order_nos | tr '\n' ' ' | sed 's/ $//')
UNIQUE=$(delivered_order_nos | sort -u | tr '\n' ' ' | sed 's/ $//')
info "delivered: $ACTUAL"
MISSING=""
for no in $EXPECTED; do
  echo "$ACTUAL" | grep -q "$no" || MISSING="$MISSING $no"
done
if [ -z "$MISSING" ]; then
  check ok "no row was lost" "$(delivered_rows) rows were delivered"
else
  check ko "no row was lost" "the rows are missing:$MISSING"
fi
ORDER_OK=1
prev=""
for no in $EXPECTED; do
  if [ -n "$prev" ]; then
    a=$(echo "$ACTUAL" | tr ' ' '\n' | grep -n "^$prev$" | head -1 | cut -d: -f1)
    b=$(echo "$ACTUAL" | tr ' ' '\n' | grep -n "^$no$" | head -1 | cut -d: -f1)
    [ -n "$a" ] && [ -n "$b" ] && [ "$a" -le "$b" ] || ORDER_OK=0
  fi
  prev="$no"
done
if [ "$ORDER_OK" = "1" ]; then
  check ok "the rows keep their order" "$ACTUAL"
else
  check ko "the rows keep their order" "$ACTUAL"
fi
DUPLICATES=0
if [ "$ACTUAL" != "$UNIQUE" ]; then
  DUPLICATES=$(echo "$ACTUAL" | tr ' ' '\n' | wc -l)
  DUPLICATES=$((DUPLICATES - $(echo "$UNIQUE" | wc -w)))
  info "there are $DUPLICATES duplicates (at-least-once), the rows are still complete"
fi

# the sampler stops here
rm -f "$WORK/sampling"
MAX_LEADERS=$(max_leaders)
if [ "$MAX_LEADERS" -le 1 ]; then
  check ok "there was never more than one leader at the same time" "the sampler saw at most $MAX_LEADERS"
else
  check ko "there was never more than one leader at the same time" "the sampler saw $MAX_LEADERS"
fi

# ---------------------------------------------------------------------------
# the report
# ---------------------------------------------------------------------------
{
  echo "## The end-to-end test of the cluster of the capture"
  echo
  if [ "$FAILED" = "0" ]; then
    echo "**Verdict: PASS**"
  else
    echo "**Verdict: FAIL**"
  fi
  echo
  echo "### The checks"
  echo
  echo "| The phase | The check | The result | The detail |"
  echo "| --- | --- | --- | --- |"
  while IFS=$'\t' read -r phase what result detail; do
    mark="❌"
    [ "$result" = "ok" ] && mark="✅"
    echo "| $phase | $what | $mark | $detail |"
  done < "$WORK/checks.tsv"
  echo
  echo "### The cluster"
  echo
  echo "| Item | Value |"
  echo "| --- | --- |"
  echo "| the replicas | 3 |"
  echo "| the rows of the source | 9 |"
  echo "| the rows that were delivered | $(delivered_rows) |"
  echo "| the duplicates (at-least-once) | $DUPLICATES |"
  echo "| the biggest number of leaders at the same time | $MAX_LEADERS |"
  echo "| the protection of the split brain | $PROTECTION |"
  echo
} > "$WORK/report.md"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  cat "$WORK/report.md" >> "$GITHUB_STEP_SUMMARY"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end test of the cluster passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end test of the cluster FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
