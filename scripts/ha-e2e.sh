#!/usr/bin/env bash
#
# End-to-end verification of the HA mode of cdc-capture.
#
#   ./scripts/ha-e2e.sh                                     # jdbc: the named lock and the shared table
#   JDBC_URL=jdbc:postgresql://127.0.0.1:5432/postgres \
#     JDBC_USER=postgres JDBC_PASSWORD=postgres ./scripts/ha-e2e.sh   # jdbc: the advisory lock of PostgreSQL
#   OFFSET_STORE=zookeeper ELECTOR=zookeeper ./scripts/ha-e2e.sh   # zookeeper: the ephemeral nodes
#   OFFSET_STORE=redis ELECTOR=redis ./scripts/ha-e2e.sh           # redis: the hash and the lease
#
# The zookeeper combination can use the digest authentication of the ensemble:
#   OFFSET_STORE=zookeeper ELECTOR=zookeeper ZK_USERNAME=cdc ZK_AUTH=secret \
#     ./scripts/ha-e2e.sh                # zookeeper: the nodes belong to the user of the credential
#
# What it verifies:
#   1. two replicas of the same job compete for the lock of the source MySQL, exactly one of
#      them captures the stream;
#   2. the leader writes its offset into the shared storage;
#   3. when the leader dies (SIGKILL, i.e. without any cleanup) the standby takes over, resumes
#      from the shared offset and continues the stream;
#   4. when the leader is frozen (SIGSTOP, i.e. its session stays alive but it does not talk to
#      the backend any more) the standby takes over as well: the lease of the backend bounds the
#      wait;
#   5. when the leader is stopped gracefully (SIGTERM) the standby takes over within a second;
#   5b. with the backend of zookeeper, which watches the nodes of the election, the standby is told
#      that the lock changed and it checks it at once, without waiting for its poll;
#   6. no row is lost and no row is delivered out of order across the failover;
#   7. the offset of a stream is stored under its identity, and not under the address of the
#      source;
#   8. the status tells the state of the connection to the backend of the election: the backend of
#      zookeeper tells it, the other ones do not;
#   9. with the backend of zookeeper, a term node that is deleted and created again does not give
#      the write right back to the leader that was replaced: its offset is not overwritten and the
#      term of the storage does not go back.
#
# The combination of the offset storage and of the leader election is chosen with the environment:
#   OFFSET_STORE  jdbc | zookeeper | redis   (the storage of the offset, default jdbc)
#   ELECTOR       jdbc | zookeeper | redis   (the leader election, default jdbc)
#
# The zookeeper combination protects its nodes with the digest authentication when a credential is
# given (ZK_USERNAME and ZK_AUTH); without it the nodes are open to everyone.
#
# The jdbc backend coordinates through the database of its JDBC URL; the URL decides whether it is
# MySQL or PostgreSQL. Without a URL it uses the source MySQL.
#
# The HA mode is never switched on explicitly: the configured leader election turns it on, which is
# what the deployments do.
#
# The shared storages and the elections are not built into the capture: they are add-on jars. The
# script installs the ones of the chosen combination into the lib/ directory of the capture, which
# is what the launcher puts on the classpath.
#
# The messages are published into a Redis stream (the Redis Streams implementation of the message
# queue, which is an add-on jar as well: no implementation of the queue is built in), so the script
# needs a Redis as well.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture jar, the built backend jars and the built cdc-mq-redis jar, curl and jq-free
# python3 for the JSON parsing. The
# zookeeper combination also needs a ZooKeeper (the CLI of the ensemble, either on the PATH or
# inside the container of ZK_CONTAINER), the PostgreSQL combination a PostgreSQL (the container of
# PG_CONTAINER).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"
# the implementation of the message queue is an add-on jar too: no implementation of the queue is
# built into the capture
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
WORK=${WORK:-/tmp/cdc-ha-e2e}
# the backends of the HA mode are add-on jars: they are put into the lib/ directory of the capture
LIB_DIR="$WORK/lib"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

PORT_A=${PORT_A:-8090}
PORT_B=${PORT_B:-8091}
PORT_C=${PORT_C:-8092}
PORT_D=${PORT_D:-8093}
SERVER_ID_A=${SERVER_ID_A:-10001}
SERVER_ID_B=${SERVER_ID_B:-10002}
SERVER_ID_C=${SERVER_ID_C:-10003}
SERVER_ID_D=${SERVER_ID_D:-10004}

# the implementations of the SPI that are used
OFFSET_STORE=${OFFSET_STORE:-jdbc}
ELECTOR=${ELECTOR:-jdbc}

# the Redis that holds the messages (the stream of the topic) and, in the redis combination, the
# shared offset and the lock of the election
REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_USERNAME=${REDIS_USERNAME:-}
REDIS_AUTH=${REDIS_AUTH:-}
REDIS_DB=${REDIS_DB:-0}
# the prefix of the keys of this run: it isolates the runs that share one Redis
REDIS_PREFIX=${REDIS_PREFIX:-"cdc-ha-e2e-$$-$(date +%s):"}
# the topic the capture publishes into
TOPIC=${TOPIC:-flink.demo.t_order}
MQ_STREAM_KEY="${REDIS_PREFIX}${TOPIC}"
TOPIC_REGISTRY_KEY="${REDIS_PREFIX}cdc:topics"

# the database the JDBC backend coordinates through: the source MySQL by default, another one
# (PostgreSQL, ...) when the URL is given
JDBC_URL=${JDBC_URL:-}
JDBC_USER=${JDBC_USER:-}
JDBC_PASSWORD=${JDBC_PASSWORD:-}

# the container of the PostgreSQL of the local machine
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}
PG_SUPERUSER=${PG_SUPERUSER:-postgres}

# the kind of the database behind the JDBC URL, and the name of its database
JDBC_KIND="mysql"
JDBC_DATABASE=""
PG_HOST=""
PG_PORT=5432
if [ -n "$JDBC_URL" ]; then
  case "$JDBC_URL" in
    jdbc:postgresql://*)
      JDBC_KIND="postgres"
      JDBC_DATABASE=${JDBC_URL##*/}
      JDBC_DATABASE=${JDBC_DATABASE%%\?*}
      # the host and the port of the PostgreSQL (the JDBC backend talks to it over TCP)
      PG_ADDR=${JDBC_URL#jdbc:postgresql://}
      PG_ADDR=${PG_ADDR%%/*}
      case "$PG_ADDR" in
        *:*) PG_HOST=${PG_ADDR%%:*}; PG_PORT=${PG_ADDR##*:} ;;
        *) PG_HOST=$PG_ADDR ;;
      esac
      ;;
    jdbc:mysql://*)
      JDBC_KIND="mysql"
      ;;
    *)
      echo "unsupported JDBC URL: $JDBC_URL" >&2
      exit 1
      ;;
  esac
fi

# the account of the database the JDBC backend uses: the account of the source for MySQL, the
# superuser of the local PostgreSQL for PostgreSQL
if [ -n "$JDBC_URL" ]; then
  if [ "$JDBC_KIND" = "postgres" ]; then
    [ -n "$JDBC_USER" ] || JDBC_USER="$PG_SUPERUSER"
    [ -n "$JDBC_PASSWORD" ] || JDBC_PASSWORD="$PG_SUPERUSER"
  else
    [ -n "$JDBC_USER" ] || JDBC_USER="$CDC_USER"
    [ -n "$JDBC_PASSWORD" ] || JDBC_PASSWORD="$CDC_PASSWORD"
  fi
fi

# the add-on jar of a backend: the shared storages and the elections are not built into the capture,
# they are separate jars that are dropped into the lib/ directory next to it
backend_jar() {
  case "$1" in
    jdbc) echo "$ROOT/cdc-ha-jdbc/target/cdc-ha-jdbc.jar" ;;
    zookeeper) echo "$ROOT/cdc-ha-zookeeper/target/cdc-ha-zookeeper.jar" ;;
    redis) echo "$ROOT/cdc-ha-redis/target/cdc-ha-redis.jar" ;;
    *) echo "" ;;
  esac
}

# the jars that the chosen combination needs (one backend can serve both roles)
BACKEND_JARS=()
for backend in "$OFFSET_STORE" "$ELECTOR"; do
  jar=$(backend_jar "$backend")
  [ -z "$jar" ] && continue
  case " ${BACKEND_JARS[*]} " in
    *" $jar "*) ;;
    *) BACKEND_JARS+=("$jar") ;;
  esac
done

# the shared storage of the offset
SOURCE_ID="$MYSQL_HOST:$MYSQL_PORT"
OFFSET_SCHEMA=${OFFSET_SCHEMA:-cdc}
OFFSET_TABLE=${OFFSET_TABLE:-cdc_offset}
# the table of the terms: the fencing token lives there, so that the restore of the offset does
# not move it
OFFSET_TERM_TABLE=${OFFSET_TERM_TABLE:-${OFFSET_TABLE}_term}
# the key of the hash that holds the offset in the redis combination
REDIS_OFFSET_KEY="${REDIS_PREFIX}cdc:offset:${SOURCE_ID}"
# the key of the fencing token in the redis combination
REDIS_TERM_KEY="${REDIS_PREFIX}cdc:term:${SOURCE_ID}"
# the key of the lock of the election in the redis combination
REDIS_LOCK_KEY="${REDIS_PREFIX}cdc:lock:cdc-capture:${SOURCE_ID}"
ZK_CONNECT=${ZK_CONNECT:-127.0.0.1:2181}
ZK_ROOT=${ZK_ROOT:-/cdc-e2e}
# the credential of the digest authentication of ZooKeeper: without it the nodes of the backend
# are open to everyone, with it they belong to the user of the credential
ZK_USERNAME=${ZK_USERNAME:-}
ZK_AUTH=${ZK_AUTH:-}
# A node keeps the ACL it was created with, so a run with a credential and a run without one
# cannot share the same tree: the first one would leave the nodes of the second one
# undeletable. Every credential therefore gets its own root.
if [ -n "$ZK_USERNAME" ]; then
  ZK_ROOT="$ZK_ROOT-$ZK_USERNAME"
fi
ZK_OFFSET_PATH="$ZK_ROOT/$SOURCE_ID/offset"
ZK_ELECTION_PATH="$ZK_ROOT/$SOURCE_ID/election"

# the CLI of ZooKeeper: it is either given explicitly, or it is on the PATH, or it is inside the
# container of the ensemble
#
# The "-i" of docker exec keeps the standard input of the container open: the CLI reads the
# commands of the session (the "addauth" of the digest authentication) from it.
ZK_CLI=${ZK_CLI:-}
ZK_CONTAINER=${ZK_CONTAINER:-locks-zookeeper}
if [ -n "$ZK_CLI" ]; then
  ZK_CLI_CMD=($ZK_CLI)
elif command -v zkCli.sh >/dev/null 2>&1; then
  ZK_CLI_CMD=(zkCli.sh)
else
  ZK_CLI_CMD=(docker exec -i "$ZK_CONTAINER" zkCli.sh)
fi

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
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

# How the script talks to PostgreSQL:
#   tcp     the psql of the PATH, over TCP (the continuous integration has no docker)
#   docker  the psql inside the container of PG_CONTAINER (the local machine)
# The default is tcp when the URL points to a host and the psql client is installed.
PSQL_MODE=${PSQL_MODE:-}
if [ -z "$PSQL_MODE" ]; then
  if [ -n "$PG_HOST" ] && command -v psql >/dev/null 2>&1; then
    PSQL_MODE="tcp"
  else
    PSQL_MODE="docker"
  fi
fi

# the psql of the PostgreSQL ("-q" hides the tags of the DDL)
psql_cmd() {
  if [ "$PSQL_MODE" = "tcp" ]; then
    PGPASSWORD="$JDBC_PASSWORD" psql -h "$PG_HOST" -p "$PG_PORT" -U "$JDBC_USER" \
      -d "${JDBC_DATABASE:-postgres}" -tAqc "$1" 2>/dev/null
  else
    docker exec "$PG_CONTAINER" psql -U "$PG_SUPERUSER" -d "${JDBC_DATABASE:-postgres}" -tAqc "$1" 2>/dev/null
  fi
}

# the payload of a znode (the JSON of the offset), empty when the node does not exist
#
# When the backend uses a credential, the nodes are protected: the CLI has to prove it before it
# reads them, otherwise the ensemble refuses the read.
#
# The payload is looked up anywhere in the output of the CLI, and not only on a line of its own:
# the commands that the CLI reads from its standard input were echoed on a line of their own by the
# older line reader, the newer one does not echo them any more, so the payload ends up behind the
# prompt of the next command.
zk_get() {
  if [ -n "$ZK_USERNAME" ]; then
    printf 'addauth digest %s:%s\nget %s\n' "$ZK_USERNAME" "$ZK_AUTH" "$1" \
      | "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" 2>/dev/null | zk_json_payload
  else
    "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" get "$1" 2>/dev/null | zk_json_payload
  fi
}

# the JSON object of the output of the CLI, on a line of its own
zk_json_payload() {
  grep -oE '\{"[A-Za-z_][A-Za-z0-9_]*":.*\}' | head -1
}

# removes a subtree of ZooKeeper
zk_delete() {
  if [ -n "$ZK_USERNAME" ]; then
    printf 'addauth digest %s:%s\ndeleteall %s\n' "$ZK_USERNAME" "$ZK_AUTH" "$1" \
      | "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" >/dev/null 2>&1 || true
  else
    "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" deleteall "$1" >/dev/null 2>&1 || true
  fi
}

# whether a node of ZooKeeper exists
zk_exists() {
  if [ -n "$ZK_USERNAME" ]; then
    printf 'addauth digest %s:%s\nstat %s\n' "$ZK_USERNAME" "$ZK_AUTH" "$1" \
      | "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" 2>/dev/null | grep -q "numChildren"
  else
    "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" stat "$1" 2>/dev/null | grep -q "numChildren"
  fi
}

# the value of a field of the payload of an offset that is stored in a znode:
# zk_offset_field <path> <field>
#
# The payload is the JSON of the offset: it holds the term (the epoch), the file of the binlog and
# the position of the source.
zk_offset_field() {
  zk_get "$1" | python3 -c '
import json, sys
try:
    payload = json.load(sys.stdin)
except Exception:
    payload = {}
value = payload.get(sys.argv[1], "")
print("" if value is None else value)
' "$2" 2>/dev/null
}

# Waits until the term of the offset that is stored in a znode is the expected one:
# wait_for_epoch <path> <epoch> <timeout>
wait_for_epoch() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(zk_offset_field "$1" epoch)" = "$2" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until the position of the offset that is stored in a znode moves:
# wait_for_position <path> <position> <timeout>
wait_for_position() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(zk_offset_field "$1" position)" != "$2" ] && return 0
    sleep 1
  done
  return 1
}

# How the script talks to the Redis: the helper speaks RESP itself, so neither redis-cli nor
# redis-py has to be installed on the machine that runs the test.
redis_cmd() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" "$@"
}

# the value of a field of a hash, empty when the hash or the field is gone
redis_hget() {
  redis_cmd hget --key "$1" --field "$2" 2>/dev/null || true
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

# the position (file:position) of the shared offset
shared_position() {
  case "$OFFSET_STORE" in
    jdbc)
      case "$JDBC_KIND" in
        mysql)
          mysql_root -N -B -e "SELECT CONCAT(binlog_file,':',binlog_position)
                               FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
          ;;
        postgres)
          psql_cmd "SELECT binlog_file || ':' || binlog_position
                    FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
          ;;
      esac
      ;;
    zookeeper)
      zk_get "$ZK_OFFSET_PATH" \
        | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["file"]+":"+str(d["position"]))' 2>/dev/null
      ;;
    redis)
      local file position
      file=$(redis_hget "$REDIS_OFFSET_KEY" file)
      position=$(redis_hget "$REDIS_OFFSET_KEY" position)
      if [ -n "$file" ]; then
        echo "$file:$position"
      fi
      ;;
  esac
}

# the fencing token of the shared offset
shared_epoch() {
  case "$OFFSET_STORE" in
    jdbc)
      case "$JDBC_KIND" in
        mysql)
          mysql_root -N -B -e "SELECT epoch FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
          ;;
        postgres)
          psql_cmd "SELECT epoch FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID'"
          ;;
      esac
      ;;
    zookeeper)
      zk_get "$ZK_OFFSET_PATH" | python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])' 2>/dev/null
      ;;
    redis)
      redis_hget "$REDIS_OFFSET_KEY" epoch
      ;;
  esac
}

# the role of a replica: leader / standby / unreachable
role_of() {
  curl -s --max-time 3 "localhost:$1/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["ha"]["role"])' 2>/dev/null || echo "unreachable"
}

# the state of the connection to the backend of the election: connected / disconnected / lost /
# unknown / unreachable
connection_state_of() {
  curl -s --max-time 3 "localhost:$1/status" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["ha"]["connectionState"])' 2>/dev/null || echo "unreachable"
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

wait_for_rows() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(delivered_rows)" -ge "$want" ] && return 0
    sleep 1
  done
  return 1
}

start_capture() {
  local port="$1" server_id="$2" log="$3"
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
    # no "ha.enabled": the configured election turns the HA mode on by itself
    --cdc.capture.ha.elector="$ELECTOR"
    --cdc.capture.offset-store="$OFFSET_STORE"
    --cdc.capture.ha.retry-interval=2000
    --cdc.capture.ha.lease-check-interval=2000
  )
  # the options of the offset storage
  case "$OFFSET_STORE" in
    jdbc)
      args+=(
        --cdc.capture.offset-options.schema="$OFFSET_SCHEMA"
        --cdc.capture.offset-options.table="$OFFSET_TABLE"
        --cdc.capture.offset-options.auto-create=false
      )
      # the database of the JDBC backend: the source MySQL by default
      if [ -n "$JDBC_URL" ]; then
        args+=(
          --cdc.capture.offset-options.url="$JDBC_URL"
          --cdc.capture.offset-options.username="$JDBC_USER"
          --cdc.capture.offset-options.password="$JDBC_PASSWORD"
        )
      fi
      ;;
    zookeeper)
      args+=(
        --cdc.capture.offset-options.connect="$ZK_CONNECT"
        --cdc.capture.offset-options.path="$ZK_OFFSET_PATH"
      )
      # the credential of the digest authentication: with it the nodes belong to its user
      if [ -n "$ZK_USERNAME" ]; then
        args+=(
          --cdc.capture.offset-options.username="$ZK_USERNAME"
          --cdc.capture.offset-options.auth="$ZK_AUTH"
        )
      fi
      ;;
    redis)
      args+=(
        --cdc.capture.offset-options.host="$REDIS_HOST"
        --cdc.capture.offset-options.port="$REDIS_PORT"
        --cdc.capture.offset-options.key-prefix="$REDIS_PREFIX"
      )
      ;;
    *)
      echo "unknown offset store: $OFFSET_STORE" >&2
      exit 1
      ;;
  esac
  # the options of the leader election
  case "$ELECTOR" in
    jdbc)
      if [ -n "$JDBC_URL" ]; then
        args+=(
          --cdc.capture.ha.options.url="$JDBC_URL"
          --cdc.capture.ha.options.username="$JDBC_USER"
          --cdc.capture.ha.options.password="$JDBC_PASSWORD"
        )
      fi
      ;;
    zookeeper)
      args+=(
        --cdc.capture.ha.lock-name="$ZK_ELECTION_PATH"
        --cdc.capture.ha.options.connect="$ZK_CONNECT"
      )
      # the credential of the digest authentication: with it the nodes belong to its user
      if [ -n "$ZK_USERNAME" ]; then
        args+=(
          --cdc.capture.ha.options.username="$ZK_USERNAME"
          --cdc.capture.ha.options.auth="$ZK_AUTH"
        )
      fi
      ;;
    redis)
      args+=(
        --cdc.capture.ha.options.host="$REDIS_HOST"
        --cdc.capture.ha.options.port="$REDIS_PORT"
        --cdc.capture.ha.options.key-prefix="$REDIS_PREFIX"
      )
      ;;
    *)
      echo "unknown leader election: $ELECTOR" >&2
      exit 1
      ;;
  esac
  CDC_JAR="$JAR" CDC_LIB="$LIB_DIR" "$LAUNCHER" "${args[@]}" > "$log" 2>&1 &
  PIDS+=($!)
}

# Builds the arguments of a capture that is alone (no election): it captures the stream right
# away. The identity of the stream is the name under which its offset is stored, and the policy
# of a missing offset says what an empty storage means.
#
# The last argument is the path of the offset: when it is given, the capture stores its offset
# there and not under the identity of the stream (two captures have to share it).
standalone_args() {
  local port="$1" server_id="$2" host="$3" stream_id="$4" policy="$5" offset_path="${6:-}"
  local args=(
    --server.port="$port"
    --cdc.capture.mysql.host="$host"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$CDC_USER"
    --cdc.capture.mysql.password="$CDC_PASSWORD"
    --cdc.capture.mysql.server-id="$server_id"
    --cdc.capture.mysql.include-databases=demo
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX"
    --cdc.capture.offset-store="$OFFSET_STORE"
    # the identity of the stream, and the policy of a missing offset
    --cdc.capture.stream-id="$stream_id"
    --cdc.capture.offset-missing-policy="$policy"
  )
  # The options of the offset storage. The path of the znode and the key of the hash are not
  # pinned: they are derived from the identity of the stream, which is the point of the phase.
  case "$OFFSET_STORE" in
    jdbc)
      args+=(
        --cdc.capture.offset-options.schema="$OFFSET_SCHEMA"
        --cdc.capture.offset-options.table="$OFFSET_TABLE"
        --cdc.capture.offset-options.auto-create=false
      )
      if [ -n "$JDBC_URL" ]; then
        args+=(
          --cdc.capture.offset-options.url="$JDBC_URL"
          --cdc.capture.offset-options.username="$JDBC_USER"
          --cdc.capture.offset-options.password="$JDBC_PASSWORD"
        )
      fi
      ;;
    zookeeper)
      args+=(--cdc.capture.offset-options.connect="$ZK_CONNECT")
      if [ -n "$offset_path" ]; then
        args+=(--cdc.capture.offset-options.path="$offset_path")
      fi
      if [ -n "$ZK_USERNAME" ]; then
        args+=(
          --cdc.capture.offset-options.username="$ZK_USERNAME"
          --cdc.capture.offset-options.auth="$ZK_AUTH"
        )
      fi
      ;;
    redis)
      args+=(
        --cdc.capture.offset-options.host="$REDIS_HOST"
        --cdc.capture.offset-options.port="$REDIS_PORT"
        --cdc.capture.offset-options.key-prefix="$REDIS_PREFIX"
      )
      ;;
    *)
      echo "unknown offset store: $OFFSET_STORE" >&2
      exit 1
      ;;
  esac
  ARGS=("${args[@]}")
}

# Starts a capture that is alone, in the background.
start_standalone() {
  local port="$1" server_id="$2" log="$3" host="$4" stream_id="$5" policy="$6" offset_path="${7:-}"
  standalone_args "$port" "$server_id" "$host" "$stream_id" "$policy" "$offset_path"
  CDC_JAR="$JAR" CDC_LIB="$LIB_DIR" "$LAUNCHER" "${ARGS[@]}" > "$log" 2>&1 &
  PIDS+=($!)
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
[ -f "$JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first"; exit 1; }
[ -f "$MQ_JAR" ] || { echo "the message queue jar is missing: $MQ_JAR, run './mvnw clean install' first"; exit 1; }
for jar in "${BACKEND_JARS[@]}"; do
  [ -f "$jar" ] || { echo "the backend jar is missing: $jar, run './mvnw clean install' first"; exit 1; }
done
command -v curl >/dev/null || { echo "curl is missing"; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing"; exit 1; }
[ -f "$REDIS_SCRIPT" ] || { echo "the Redis helper is missing: $REDIS_SCRIPT"; exit 1; }
mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT"; exit 1; }
redis_cmd ping >/dev/null 2>&1 || { echo "Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }
if [ "$JDBC_KIND" = "postgres" ]; then
  # the JDBC backend talks to the PostgreSQL over TCP
  if [ "$PSQL_MODE" = "tcp" ]; then
    command -v psql >/dev/null || { echo "the psql client is missing"; exit 1; }
    PGPASSWORD="$JDBC_PASSWORD" psql -h "$PG_HOST" -p "$PG_PORT" -U "$JDBC_USER" \
      -d "${JDBC_DATABASE:-postgres}" -tAc "SELECT 1" >/dev/null 2>&1 \
      || { echo "PostgreSQL is not reachable on $PG_HOST:$PG_PORT"; exit 1; }
  else
    # the fixture goes through the socket of the container
    docker exec "$PG_CONTAINER" psql -U "$PG_SUPERUSER" -d "${JDBC_DATABASE:-postgres}" -tAc "SELECT 1" >/dev/null 2>&1 \
      || { echo "PostgreSQL is not reachable in the container $PG_CONTAINER"; exit 1; }
    python3 -c "import socket; socket.create_connection(('$PG_HOST', $PG_PORT), 3).close()" 2>/dev/null \
      || { echo "PostgreSQL is not reachable on $PG_HOST:$PG_PORT"; exit 1; }
  fi
fi
if [ "$OFFSET_STORE" = "zookeeper" ] || [ "$ELECTOR" = "zookeeper" ]; then
  "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" ls / >/dev/null 2>&1 \
    || { echo "ZooKeeper is not reachable on $ZK_CONNECT (the CLI: ${ZK_CLI_CMD[*]})"; exit 1; }
fi

rm -rf "$WORK"
mkdir -p "$LIB_DIR"
# the keys of a previous run would keep its entries and its epoch
redis_del "$MQ_STREAM_KEY" "$TOPIC_REGISTRY_KEY" "$REDIS_OFFSET_KEY" "$REDIS_TERM_KEY" "$REDIS_LOCK_KEY"

# the backends of the HA mode are add-on jars: the capture only finds them when they are on the
# classpath, and the launcher only puts the lib/ directory on it
for jar in "${BACKEND_JARS[@]}"; do
  cp "$jar" "$LIB_DIR/"
  log "installed the backend $(basename "$jar") into $LIB_DIR"
done
# the implementation of the message queue is an add-on jar as well
cp "$MQ_JAR" "$LIB_DIR/"
log "installed the message queue $(basename "$MQ_JAR") into $LIB_DIR"

# ---------------------------------------------------------------------------
# 1. prepare the source database and the shared offset table
# ---------------------------------------------------------------------------
log "preparing the source database and the shared offset storage (store=$OFFSET_STORE, elector=$ELECTOR)"
# The source has to send the column names of the position in the binlog: the capture rebuilds the
# schema of a table from them when the source is ahead of it. Without them the capture blocks on
# the rows of that window: they are not lost, but they are not published either.
if ! enable_row_metadata; then
  fail "the source does not send the row metadata" \
       "the server did not accept binlog_row_metadata=FULL"
fi
# The source has to send the whole row: the columns that did not change are not in the image of a
# row otherwise, and the landing would overwrite them with NULL.
if ! enable_row_image; then
  fail "the source does not send the whole row" \
       "the server did not accept binlog_row_image=FULL"
fi
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS demo;
CREATE TABLE IF NOT EXISTS demo.t_order (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  PRIMARY KEY(id),
  UNIQUE KEY uk_order_no(order_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DELETE FROM demo.t_order;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL

if [ "$OFFSET_STORE" = "jdbc" ]; then
  # the shared offset table of the database the JDBC backend coordinates through
  case "$JDBC_KIND" in
    mysql)
      mysql_root <<SQL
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
      ;;
    postgres)
      psql_cmd "CREATE SCHEMA IF NOT EXISTS $OFFSET_SCHEMA;"
      psql_cmd "CREATE TABLE IF NOT EXISTS $OFFSET_SCHEMA.$OFFSET_TABLE (
                  source_id       VARCHAR(191) NOT NULL,
                  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
                  binlog_position BIGINT       NOT NULL DEFAULT 0,
                  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
                  event_ts        BIGINT       NOT NULL DEFAULT 0,
                  epoch           BIGINT       NOT NULL DEFAULT 0,
                  updated_at      BIGINT       NOT NULL DEFAULT 0,
                  PRIMARY KEY (source_id));"
      psql_cmd "CREATE TABLE IF NOT EXISTS $OFFSET_SCHEMA.$OFFSET_TERM_TABLE (
                  source_id       VARCHAR(191) NOT NULL,
                  epoch           BIGINT       NOT NULL DEFAULT 0,
                  updated_at      BIGINT       NOT NULL DEFAULT 0,
                  PRIMARY KEY (source_id));"
      psql_cmd "DELETE FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id = '$SOURCE_ID';"
      psql_cmd "DELETE FROM $OFFSET_SCHEMA.$OFFSET_TERM_TABLE WHERE source_id = '$SOURCE_ID';"
      ;;
  esac
elif [ "$OFFSET_STORE" = "zookeeper" ]; then
  # The whole tree is removed, not only the subtree of the source: a node keeps the ACL it was
  # created with, so the root of a run without a credential would stay open to everyone and the
  # run with a credential would warn about it.
  zk_delete "$ZK_ROOT"
fi
pass "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. two replicas compete for the lock
# ---------------------------------------------------------------------------
log "starting the two replicas"
start_capture "$PORT_A" "$SERVER_ID_A" "$WORK/a.log"
start_capture "$PORT_B" "$SERVER_ID_B" "$WORK/b.log"
PID_A=${PIDS[0]}
PID_B=${PIDS[1]}

wait_for_role "$PORT_A" leader 30 || true
wait_for_role "$PORT_B" leader 30 || true

ROLE_A=$(role_of "$PORT_A")
ROLE_B=$(role_of "$PORT_B")
echo "    replica A (port $PORT_A): $ROLE_A"
echo "    replica B (port $PORT_B): $ROLE_B"

if { [ "$ROLE_A" = "leader" ] && [ "$ROLE_B" = "standby" ]; } \
   || { [ "$ROLE_A" = "standby" ] && [ "$ROLE_B" = "leader" ]; }; then
  pass "exactly one of the replicas is the leader"
else
  fail "the election did not settle (A=$ROLE_A, B=$ROLE_B)"
  exit 1
fi

if [ "$ROLE_A" = "leader" ]; then
  LEADER_PORT=$PORT_A; STANDBY_PORT=$PORT_B; LEADER_PID=$PID_A; STANDBY_PID=$PID_B
else
  LEADER_PORT=$PORT_B; STANDBY_PORT=$PORT_A; LEADER_PID=$PID_B; STANDBY_PID=$PID_A
fi
echo "    the leader is on port $LEADER_PORT, the standby on port $STANDBY_PORT"

# The backend of zookeeper tells the state of its connection: the status of the capture says that
# the connection to the ensemble is up. The other backends do not tell it (their lock is released
# by the failure of the connection itself), and the status says "unknown" for them.
CONNECTION_A=$(connection_state_of "$PORT_A")
CONNECTION_B=$(connection_state_of "$PORT_B")
if [ "$ELECTOR" = "zookeeper" ]; then
  if [ "$CONNECTION_A" = "connected" ] && [ "$CONNECTION_B" = "connected" ]; then
    pass "the status tells that the connection to the ensemble is up"
  else
    fail "the status does not tell the state of the connection (A=$CONNECTION_A, B=$CONNECTION_B)"
  fi
else
  if [ "$CONNECTION_A" = "unknown" ] && [ "$CONNECTION_B" = "unknown" ]; then
    pass "the status says that the backend does not tell the state of its connection"
  else
    fail "the status tells a state that the backend does not know (A=$CONNECTION_A, B=$CONNECTION_B)"
  fi
fi

# ---------------------------------------------------------------------------
# 3. the leader captures the stream
# ---------------------------------------------------------------------------
log "inserting the rows of the first phase"
mysql_root demo -e "
  INSERT INTO t_order(order_no,amount) VALUES('HA-A1',1.0000),('HA-A2',2.0000),('HA-A3',3.0000);"

if wait_for_rows 3 30; then
  pass "the leader delivered the 3 rows"
else
  fail "the leader did not deliver the 3 rows"
fi

EPOCH_1=$(shared_epoch)
POSITION_1=$(shared_position)
echo "    the shared offset is at $POSITION_1, the epoch is $EPOCH_1"
[ -n "$POSITION_1" ] && pass "the leader wrote its offset into the shared storage" \
                      || fail "the leader did not write its offset"

# ---------------------------------------------------------------------------
# 4. the leader dies without any cleanup
# ---------------------------------------------------------------------------
log "killing the leader (SIGKILL)"
kill -9 "$LEADER_PID"

if wait_for_role "$STANDBY_PORT" leader 60; then
  pass "the standby took over"
else
  fail "the standby did not take over"
  exit 1
fi

EPOCH_2=$(shared_epoch)
echo "    the epoch is now $EPOCH_2"
[ -n "$EPOCH_2" ] && [ "$EPOCH_2" -gt "$EPOCH_1" ] && pass "the fencing token has moved on" \
                             || fail "the epoch did not move ($EPOCH_1 -> $EPOCH_2)"

START_OFFSET=$(curl -s "localhost:$STANDBY_PORT/status" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["startOffset"])' 2>/dev/null || echo "")
echo "    the new leader resumes from: $START_OFFSET"
# the offset has to be the one of the shared storage: "(current offset)" would mean that the new
# leader did not find it and started from the current position of the server (the increment in
# between would be skipped)
case "$START_OFFSET" in
  *"$POSITION_1 (resume)"*) pass "the new leader resumed from the shared offset" ;;
  *) fail "the new leader did not resume from the shared offset ($START_OFFSET)" ;;
esac

# ---------------------------------------------------------------------------
# 5. the stream continues
# ---------------------------------------------------------------------------
log "inserting the rows of the second phase"
mysql_root demo -e "
  INSERT INTO t_order(order_no,amount) VALUES('HA-B1',10.0000),('HA-B2',20.0000);"

if wait_for_rows 5 30; then
  pass "the new leader delivered the 2 rows"
else
  fail "the new leader did not deliver the 2 rows"
fi

# ---------------------------------------------------------------------------
# 6. no gap, no wrong order
# ---------------------------------------------------------------------------
log "checking the continuity of the stream"
EXPECTED="HA-A1 HA-A2 HA-A3 HA-B1 HA-B2"
ACTUAL=$(delivered_order_nos | tr '\n' ' ' | sed 's/ $//')
UNIQUE=$(delivered_order_nos | sort -u | tr '\n' ' ' | sed 's/ $//')
echo "    delivered: $ACTUAL"

MISSING=""
for no in $EXPECTED; do
  echo "$ACTUAL" | grep -q "$no" || MISSING="$MISSING $no"
done
[ -z "$MISSING" ] && pass "no row was lost" || fail "the rows are missing:$MISSING"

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
[ "$ORDER_OK" = "1" ] && pass "the rows keep their order" || fail "the rows are out of order"

if [ "$ACTUAL" != "$UNIQUE" ]; then
  echo "    note: there are duplicates (at-least-once), the rows are still complete"
fi

# ---------------------------------------------------------------------------
# 7. the restarted replica comes back, and a frozen leader does not hold the
#    leadership for ever
# ---------------------------------------------------------------------------
# A leader that is frozen (SIGSTOP) does not talk to the backend any more: its session, its lease
# or its node has to expire, otherwise the standby waits for ever. The lease of the backend bounds
# that wait.
log "restarting the killed replica"
if [ "$LEADER_PORT" = "$PORT_A" ]; then
  start_capture "$PORT_A" "$SERVER_ID_A" "$WORK/a2.log"
  RESTARTED_PORT=$PORT_A
else
  start_capture "$PORT_B" "$SERVER_ID_B" "$WORK/b2.log"
  RESTARTED_PORT=$PORT_B
fi
RESTARTED_PID=${PIDS[${#PIDS[@]}-1]}
if wait_for_role "$RESTARTED_PORT" standby 30; then
  pass "the restarted replica came back as a standby"
else
  fail "the restarted replica did not come back as a standby"
fi

log "freezing the leader (SIGSTOP)"
# the leader is the replica that is not the restarted one
if [ "$RESTARTED_PORT" = "$PORT_A" ]; then
  FROZEN_PORT=$PORT_B; FROZEN_PID=$PID_B
else
  FROZEN_PORT=$PORT_A; FROZEN_PID=$PID_A
fi
kill -STOP "$FROZEN_PID"

FREEZE_START=$(date +%s)
if wait_for_role "$RESTARTED_PORT" leader 90; then
  pass "the standby took over from the frozen leader after $(( $(date +%s) - FREEZE_START ))s"
else
  fail "the standby did not take over from the frozen leader"
  kill -CONT "$FROZEN_PID" 2>/dev/null || true
  exit 1
fi

log "waking the frozen leader up (SIGCONT)"
kill -CONT "$FROZEN_PID"
if wait_for_role "$FROZEN_PORT" standby 60; then
  pass "the frozen leader went back to standby"
else
  fail "the frozen leader did not go back to standby"
fi

# The session of the frozen leader expired while it was frozen: the backend of zookeeper tells
# it, and the capture gives the leadership up at once instead of waiting for its next check.
if [ "$ELECTOR" = "zookeeper" ]; then
  if [ "$FROZEN_PORT" = "$PORT_A" ]; then
    FROZEN_LOG="$WORK/a.log"
  else
    FROZEN_LOG="$WORK/b.log"
  fi
  if [ -f "$FROZEN_LOG" ] && grep -q "The connection of the election is lost" "$FROZEN_LOG"; then
    pass "the capture was told that the session of the ensemble was lost"
  else
    fail "the capture was not told that the session of the ensemble was lost"
  fi
fi

# ---------------------------------------------------------------------------
# 8. a graceful stop hands the lock over immediately
# ---------------------------------------------------------------------------
log "stopping the leader gracefully (SIGTERM)"
# the leader is the replica that took over from the frozen one
CURRENT_LEADER_PID=$RESTARTED_PID
# the log of the replica that takes over: the backends that tell the change of the lock write a
# line in it, so the number of the lines tells whether the takeover was immediate
if [ "$FROZEN_PORT" = "$PORT_A" ]; then
  TAKEOVER_LOG="$WORK/a.log"
else
  TAKEOVER_LOG="$WORK/b.log"
fi
NOTIFIED_BEFORE=0
if [ -f "$TAKEOVER_LOG" ]; then
  NOTIFIED_BEFORE=$(grep -c "the capture checks the lock at once" "$TAKEOVER_LOG" || true)
fi
START=$(date +%s)
kill -TERM "$CURRENT_LEADER_PID"

DEADLINE=$(( START + 30 ))
TOOK=""
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  if [ "$(role_of "$FROZEN_PORT")" = "leader" ]; then
    TOOK=$(( $(date +%s) - START ))
    break
  fi
  sleep 1
done
if [ -n "$TOOK" ]; then
  pass "the other replica took over after ${TOOK}s"
else
  fail "the other replica did not take over"
fi

# The backend of ZooKeeper watches the nodes of the election, so the standby is told that the
# lock changed and it checks it at once, without waiting for its poll. The other backends cannot
# tell a change: they keep the poll, and nothing is written about it in their log.
if [ "$ELECTOR" = "zookeeper" ]; then
  NOTIFIED_AFTER=0
  if [ -f "$TAKEOVER_LOG" ]; then
    NOTIFIED_AFTER=$(grep -c "the capture checks the lock at once" "$TAKEOVER_LOG" || true)
  fi
  if [ "$NOTIFIED_AFTER" -gt "$NOTIFIED_BEFORE" ]; then
    pass "the standby was told that the lock changed and it checked it at once"
  else
    fail "the standby was not told that the lock changed ($NOTIFIED_BEFORE -> $NOTIFIED_AFTER)"
  fi
fi

# ---------------------------------------------------------------------------
# 9. the identity of the stream
# ---------------------------------------------------------------------------
# The offset of a stream is stored under its identity, and not under the address of the source:
# a source that moves keeps its offset, and another identity does not find it.
log "the identity of the stream"

# The replicas of the HA mode are stopped: the capture of this phase has to be the only one that
# reads the stream of the source.
for pid in "${PIDS[@]:-}"; do
  kill -9 "$pid" 2>/dev/null || true
done
sleep 2

STREAM_ID="ha-e2e-stream-$$"
OTHER_STREAM_ID="ha-e2e-other-stream-$$"

# The default path of the offset of ZooKeeper is derived from the identity of the stream: it is
# under the root "/cdc". The phase removes what it creates, and the root as well when it is the
# one that created it (a node keeps the ACL it was created with).
ZK_CDC_ROOT_EXISTED=yes
if [ "$OFFSET_STORE" = "zookeeper" ]; then
  zk_exists /cdc && ZK_CDC_ROOT_EXISTED=yes || ZK_CDC_ROOT_EXISTED=no
fi

log "starting a capture of a new stream ($STREAM_ID)"
IDX=${#PIDS[@]}
start_standalone "$PORT_C" "$SERVER_ID_C" "$WORK/c1.log" "$MYSQL_HOST" "$STREAM_ID" latest
PID_C=${PIDS[$IDX]}
if wait_for_role "$PORT_C" standalone 30; then
  pass "the capture of the new stream is up"
else
  fail "the capture of the new stream did not come up"
  exit 1
fi
# The storage holds no offset for this stream: it is the first start of this stream, and the
# capture says it (it would have skipped the window otherwise).
if grep -q "holds no offset for the stream $STREAM_ID" "$WORK/c1.log"; then
  pass "the capture says that the storage holds no offset for the new stream"
else
  fail "the capture did not say that the offset of the new stream is missing"
fi

log "inserting the rows of the third phase"
mysql_root demo -e "INSERT INTO t_order(order_no,amount) VALUES('HA-C1',30.0000);"
if wait_for_rows 6 30; then
  pass "the capture of the new stream delivered the row"
else
  fail "the capture of the new stream did not deliver the row"
fi

# The capture is stopped: its offset stays in the storage, under the identity of the stream.
kill -TERM "$PID_C" 2>/dev/null || true
wait "$PID_C" 2>/dev/null || true

# The source moves: the capture comes back under another address of the source, with the same
# identity of the stream. The offset has to be found.
ALT_HOST=localhost
if ! python3 -c "import socket,sys; socket.create_connection((sys.argv[1], int(sys.argv[2])), 3).close()" \
  "$ALT_HOST" "$MYSQL_PORT" 2>/dev/null; then
  log "the source is not reachable under $ALT_HOST: the move of the source is not verified"
else
  log "restarting the capture with another address of the source ($ALT_HOST, the identity does not change)"
  IDX=${#PIDS[@]}
  start_standalone "$PORT_C" "$SERVER_ID_C" "$WORK/c2.log" "$ALT_HOST" "$STREAM_ID" latest
  PID_C=${PIDS[$IDX]}
  if wait_for_role "$PORT_C" standalone 30; then
    pass "the capture is up again"
  else
    fail "the capture did not come up again"
  fi
  START_OFFSET=$(curl -s "localhost:$PORT_C/status" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["startOffset"])' 2>/dev/null || echo "")
  echo "    the capture resumes from: $START_OFFSET"
  # "(current offset)" would mean that the capture did not find the offset of the stream and
  # started from the current position of the source (the increment in between would be skipped)
  case "$START_OFFSET" in
    *"(resume)"*) pass "the capture found the offset of the stream after the source moved" ;;
    *) fail "the capture did not find the offset of the stream after the source moved ($START_OFFSET)" ;;
  esac

  log "inserting the rows of the fourth phase"
  mysql_root demo -e "INSERT INTO t_order(order_no,amount) VALUES('HA-C2',40.0000);"
  if wait_for_rows 7 30; then
    pass "the capture delivered the row after the source moved"
  else
    fail "the capture did not deliver the row after the source moved"
  fi
  # The row of the third phase must not be delivered again: the capture resumed at the offset of
  # the stream, it did not replay it.
  ACTUAL=$(delivered_order_nos | tr '\n' ' ' | sed 's/ $//')
  echo "    delivered: $ACTUAL"
  case "$ACTUAL" in
    *"HA-C1 HA-C2"*) pass "the capture resumed at the offset of the stream" ;;
    *) fail "the capture did not resume at the offset of the stream ($ACTUAL)" ;;
  esac

  kill -TERM "$PID_C" 2>/dev/null || true
  wait "$PID_C" 2>/dev/null || true
fi

# Another identity does not find the offset of the stream: with the policy "fail" the capture
# does not start at all, instead of starting at the current position of the source.
log "starting a capture of another stream with the policy 'fail' (the offset has to be there)"
standalone_args "$PORT_D" "$SERVER_ID_D" "$MYSQL_HOST" "$OTHER_STREAM_ID" fail
EXIT_CODE=0
CDC_JAR="$JAR" CDC_LIB="$LIB_DIR" "$LAUNCHER" "${ARGS[@]}" > "$WORK/d.log" 2>&1 || EXIT_CODE=$?
if [ "$EXIT_CODE" != "0" ]; then
  pass "the capture of another stream did not start (the exit code is $EXIT_CODE)"
else
  fail "the capture of another stream started although the offset of the stream is missing"
fi
if grep -q "holds no offset for the stream $OTHER_STREAM_ID" "$WORK/d.log"; then
  pass "the capture says that the offset of the stream is missing"
else
  fail "the capture did not say that the offset of the stream is missing"
fi

# With the default policy the capture goes on: it starts at the current position of the source,
# and it says that the offset of the stream is missing.
log "starting a capture of another stream with the default policy"
IDX=${#PIDS[@]}
start_standalone "$PORT_D" "$SERVER_ID_D" "$WORK/d2.log" "$MYSQL_HOST" "$OTHER_STREAM_ID" latest
PID_D=${PIDS[$IDX]}
if wait_for_role "$PORT_D" standalone 30; then
  pass "the capture of another stream is up"
else
  fail "the capture of another stream did not come up"
fi
if grep -q "holds no offset for the stream $OTHER_STREAM_ID" "$WORK/d2.log"; then
  pass "the capture of another stream did not find the offset of the first one"
else
  fail "the capture of another stream found the offset of the first one"
fi
kill -TERM "$PID_D" 2>/dev/null || true
wait "$PID_D" 2>/dev/null || true

# The phase leaves nothing behind: the rows of the offset table and the nodes of ZooKeeper are
# removed. The keys of Redis carry the prefix of the run, they are gone with it.
if [ "$OFFSET_STORE" = "jdbc" ]; then
  case "$JDBC_KIND" in
    mysql)
      mysql_root -e "DELETE FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id IN ('$STREAM_ID','$OTHER_STREAM_ID');
                     DELETE FROM $OFFSET_SCHEMA.$OFFSET_TERM_TABLE WHERE source_id IN ('$STREAM_ID','$OTHER_STREAM_ID');"
      ;;
    postgres)
      psql_cmd "DELETE FROM $OFFSET_SCHEMA.$OFFSET_TABLE WHERE source_id IN ('$STREAM_ID','$OTHER_STREAM_ID');"
      psql_cmd "DELETE FROM $OFFSET_SCHEMA.$OFFSET_TERM_TABLE WHERE source_id IN ('$STREAM_ID','$OTHER_STREAM_ID');"
      ;;
  esac
elif [ "$OFFSET_STORE" = "zookeeper" ]; then
  zk_delete "/cdc/$STREAM_ID"
  zk_delete "/cdc/$OTHER_STREAM_ID"
  [ "$ZK_CDC_ROOT_EXISTED" = "no" ] && zk_delete "/cdc"
fi

# ---------------------------------------------------------------------------
# 10. the term node of zookeeper that is deleted and created again
# ---------------------------------------------------------------------------
# The condition of the write of the offset is the version of the data of the znode of the token,
# and that version can be reused: a znode that was deleted and created again starts over at zero.
# A leader that was replaced could therefore pass the check again and overwrite the offset of the
# leader that replaced it (the ABA problem).
#
# The phase plays the two leaders with two captures that share the same node of the offset:
#   1. the first capture takes the term (the epoch 1) and writes its offset;
#   2. it is frozen, and the node of the token is deleted (an operator deletes it by mistake);
#   3. the second capture takes the term (the epoch 2): it creates the node of the token again and
#      the version of its data starts over at zero;
#   4. the first capture is resumed: it publishes a row and it writes an offset that belongs to
#      its own term. That write has to be refused: the offset of the second leader must not be
#      overwritten, and the term of the storage must not go back.
#
# The captures of this phase are alone (there is no election): the phase is about the fencing of
# the offset, and a leader that does not know that it was replaced is the one that writes the
# offset that must not be accepted.
if [ "$OFFSET_STORE" = "zookeeper" ]; then
  log "the term node that is deleted and created again"
  FENCE_PATH="$ZK_ROOT/$SOURCE_ID/fencing-offset"
  FENCE_TERM_PATH="$FENCE_PATH-term"
  FENCE_STREAM_ID="ha-e2e-fencing-$$"
  zk_delete "$FENCE_PATH"

  # The first capture takes the term and writes its offset.
  IDX=${#PIDS[@]}
  start_standalone "$PORT_C" "$SERVER_ID_C" "$WORK/fence1.log" "$MYSQL_HOST" "$FENCE_STREAM_ID" latest "$FENCE_PATH"
  PID_FENCE_1=${PIDS[$IDX]}
  if wait_for_role "$PORT_C" standalone 30; then
    pass "the first capture is up"
  else
    fail "the first capture did not come up"
    tail -20 "$WORK/fence1.log" >&2 || true
    exit 1
  fi

  mysql_root demo -e "INSERT INTO t_order(order_no,amount) VALUES('HA-F1',11.0000);"
  if wait_for_epoch "$FENCE_PATH" 1 30; then
    pass "the first capture took the term and wrote its offset (the epoch 1)"
  else
    fail "the first capture did not take the term"
    tail -20 "$WORK/fence1.log" >&2 || true
    exit 1
  fi

  # The first capture is frozen: it does not write any more. The node of the token is deleted
  # while it sleeps: the version of the data of a znode that is created again starts over at zero,
  # so the version alone cannot tell the two leaders apart any more.
  kill -STOP "$PID_FENCE_1"
  zk_delete "$FENCE_TERM_PATH"
  if zk_exists "$FENCE_TERM_PATH"; then
    fail "the node of the token is still there"
  else
    pass "the node of the token is deleted"
  fi

  # The second capture takes the term: it creates the node of the token again.
  IDX=${#PIDS[@]}
  start_standalone "$PORT_D" "$SERVER_ID_D" "$WORK/fence2.log" "$MYSQL_HOST" "$FENCE_STREAM_ID" latest "$FENCE_PATH"
  PID_FENCE_2=${PIDS[$IDX]}
  if wait_for_role "$PORT_D" standalone 30; then
    pass "the second capture is up"
  else
    fail "the second capture did not come up"
    tail -20 "$WORK/fence2.log" >&2 || true
    exit 1
  fi
  if wait_for_epoch "$FENCE_PATH" 2 30; then
    pass "the second capture took the term and wrote its offset (the epoch 2)"
  else
    fail "the second capture did not take the term"
    tail -20 "$WORK/fence2.log" >&2 || true
    exit 1
  fi

  # A row that the second leader publishes: the first one publishes it again when it is resumed,
  # and the offset it writes then belongs to its own term.
  POSITION_BEFORE=$(zk_offset_field "$FENCE_PATH" position)
  mysql_root demo -e "INSERT INTO t_order(order_no,amount) VALUES('HA-F2',12.0000);"
  if wait_for_position "$FENCE_PATH" "$POSITION_BEFORE" 30; then
    pass "the second capture wrote the offset of the new row"
  else
    fail "the second capture did not write the offset of the new row"
  fi

  # The first capture is resumed: it publishes the row again and it writes an offset that belongs
  # to its own term. The write has to be refused.
  kill -CONT "$PID_FENCE_1"
  FENCED=no
  DEADLINE=$(( $(date +%s) + 90 ))
  while [ "$(date +%s)" -lt "$DEADLINE" ]; do
    if grep -q "The leadership was lost" "$WORK/fence1.log" 2>/dev/null; then
      FENCED=yes
      break
    fi
    sleep 1
  done
  if [ "$FENCED" = "yes" ]; then
    pass "the first capture was told that the write of its offset was refused"
  else
    fail "the first capture wrote its offset although it was replaced"
    tail -20 "$WORK/fence1.log" >&2 || true
  fi

  # The offset of the leader that replaced the first one is not overwritten, and the term of the
  # storage does not go back either.
  EPOCH_AFTER=$(zk_offset_field "$FENCE_PATH" epoch)
  if [ "$EPOCH_AFTER" = "2" ]; then
    pass "the offset of the leader that replaced the first one is not overwritten"
  else
    fail "the offset of the leader that replaced the first one is overwritten" \
         "the term of the storage is $EPOCH_AFTER, it should be 2"
  fi

  kill -TERM "$PID_FENCE_1" 2>/dev/null || true
  kill -TERM "$PID_FENCE_2" 2>/dev/null || true
  wait "$PID_FENCE_1" 2>/dev/null || true
  wait "$PID_FENCE_2" 2>/dev/null || true
  # the phase leaves nothing behind: the node of the offset and the node of the token (with the
  # identities of the terms that it holds) are removed
  zk_delete "$FENCE_PATH"
  zk_delete "$FENCE_TERM_PATH"
fi

# ---------------------------------------------------------------------------
# result
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mHA end-to-end verification passed\033[0m\n'
else
  printf '\033[1;31mHA end-to-end verification FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
