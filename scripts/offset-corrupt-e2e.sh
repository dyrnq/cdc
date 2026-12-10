#!/usr/bin/env bash
#
# The end-to-end verification of the fail-fast of a corrupted offset.
#
#   ./scripts/offset-corrupt-e2e.sh
#
# What it verifies:
#   1. a shared offset storage (the table of a JDBC database, the hash of a Redis, the znode of a
#      ZooKeeper) that holds a corrupted offset stops the capture: the process exits with a
#      non-zero status and the log says that the offset storage of the group is corrupted;
#   2. it stops it with every policy of a corrupted offset (fail, earliest, latest): no replica of
#      a group may decide on its own to replay everything or to skip the window - the policy of a
#      corrupted offset applies to the local file storage only;
#   3. the capture never falls back to the current position of the source: nothing is published for
#      the rows that were written before the start, and the log does not hold the line of a capture
#      that starts at the current position of the source;
#   4. the local file storage honours the three policies: 'fail' stops the capture, 'earliest'
#      starts at the oldest binlog file of the source (everything is replayed) and 'latest' starts
#      at the current position of the source (the increments of the window are lost);
#   5. the policy of a corrupted offset is 'fail' when the configuration does not say otherwise.
#   6. a crash of the capture that writes its offset in a file does not break the file of the
#      offset: the write is atomic, so the crash leaves the old offset or the new one on the
#      disk, and never a file that holds nothing. The capture that is started again resumes from
#      the offset that is on the disk: the increments that were written while it was down are
#      captured, and the batch that was delivered before the crash is not delivered again.
#   7. the write of the offset of the file storage is durable: the content of the temporary file is
#      put on the disk before the file is renamed, and the directory is put on the disk after the
#      rename. A kill does not lose the page cache of the machine, so the trace of the syscalls is
#      the only thing that can show it.
#
# The three kinds of a corrupted offset are covered for every storage: an illegal position, a
# payload that cannot be parsed and an empty value.
#
# The storages of the offset and the implementation of the message queue are add-on jars (they are
# not built into the capture): the script drops them into the lib/ directory of the run, the same
# way the launcher of the capture expects them.
#
# The ZooKeeper ensemble of the run is a container of its own: the ensemble of the machine has the
# digest authentication turned on, and the capture does not know how to authenticate.
#
# The source of the test is a MySQL of its own, in a container: the replay of the oldest binlog
# file (the policy 'earliest') runs into every event of the binlog of the machine, and the tables
# of the other tests do not exist any more by then - the capture blocks on them.
#
# The file of the offset of the file storage is written atomically: the content goes to a
# temporary file, it is put on the disk, and it is renamed over the file of the offset. A crash
# leaves the old offset or the new one on the disk, and never a file that holds nothing. The
# capture that is started again resumes from the offset that is on the disk: the increments that
# were written while it was down are captured, and the batch that was delivered before the crash
# is not delivered again.
#
# It needs: a running Redis on 127.0.0.1:6379 (the queue and the Redis offset storage), the built
# capture jar, the built cdc-mq-redis, cdc-ha-jdbc, cdc-ha-redis and cdc-ha-zookeeper jars,
# docker (for the source and for the ensemble of the run), the mysql client, curl and python3.
#
# The environment:
#   MYSQL_IMAGE, MYSQL_REGISTRY              the image of the source of the run
#   MYSQL_PORT                              the port of the source of the run (default: a free port
#                                            of the machine)
#   MYSQL_CONTAINER                         the container of the source of the run
#   MYSQL_HOST, MYSQL_ROOT_USER             the host and the account of the source of the run
#   MYSQL_ROOT_PASSWORD                     the password of the account of the source of the run
#   REDIS_HOST, REDIS_PORT                   the Redis of the queue and of the offset storage
#                                            (default 127.0.0.1:6379)
#   REDIS_PREFIX                             the prefix of the keys of the Redis
#                                            (default cdc-offset-corrupt)
#   DB                                       the database of the source (default cdc_offset_corrupt)
#   TABLE                                    the table of the source (default t_offset_<stamp>)
#   CDC_USER, CDC_PASSWORD                   the account of the capture
#   STREAM_ID                                the identity of the stream (the key of the offset)
#   OFFSET_TABLE                             the table of the offset (the jdbc storage)
#   ZK_IMAGE, ZK_REGISTRY                    the image of the ensemble of the run
#   ZK_PORT                                  the port of the ensemble of the run (default: a free
#                                            port of the machine)
#   ZK_CONTAINER                             the container of the ensemble of the run
#   PORT                                     the port of the capture (default: a free port of the
#                                            machine)
#   WORK                                     the directory of the logs and of the working files
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
# The implementation of the message queue and the storages of the offset are add-ons: their jars
# are dropped into the lib/ directory of the run, the launcher puts that directory on the
# classpath.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
HA_JDBC_JAR="$ROOT/cdc-ha-jdbc/target/cdc-ha-jdbc.jar"
HA_REDIS_JAR="$ROOT/cdc-ha-redis/target/cdc-ha-redis.jar"
HA_ZK_JAR="$ROOT/cdc-ha-zookeeper/target/cdc-ha-zookeeper.jar"
# The client of Redis: the helper speaks RESP itself, so neither redis-cli nor redis-py has to be
# installed on the machine that runs the test.
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-offset-corrupt-e2e}
# The add-on jars of the run and the logs of the captures
LIB="$WORK/lib"
LOGS="$WORK/logs"
# The file of the checks
CHECKS="$WORK/checks.tsv"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

# The source of the run: a MySQL of its own, in a container. The plain name of the image is the
# one of the scripts of the repository; the Docker Hub is not reachable from every machine, and
# the registry of the machine carries the same image: the registry is the fallback when the image
# of the Docker Hub cannot be pulled.
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql:8.0.46}
MYSQL_REGISTRY=${MYSQL_REGISTRY:-192.168.6.130:5000/library}
MYSQL_CONTAINER=${MYSQL_CONTAINER:-cdc-offset-corrupt-mysql}
# The flags of the server: the binary log in the row format with the whole image of the row and
# with the metadata of the rows (the capture rebuilds the schema of a row out of it).
MYSQL_FLAGS=(--server-id=1 --binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL --log-bin=binlog)

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-offset-corrupt}

DB=${DB:-cdc_offset_corrupt}
STAMP=$(date +%s)
TABLE=${TABLE:-"t_offset_$STAMP"}
# The identity of the stream: it is the key of the offset in the three shared storages (the row of
# the table, the hash of the Redis, the znode of the ZooKeeper).
STREAM_ID=${STREAM_ID:-"cdc-offset-corrupt-$STAMP"}
# The table of the offset of the jdbc storage
OFFSET_TABLE=${OFFSET_TABLE:-cdc_offset_corrupt}

# The image of the ensemble of the run: the plain name is the one of the scripts of the
# repository. The Docker Hub is not reachable from every machine, and the registry of the machine
# carries the same image: the registry is the fallback when the image of the Docker Hub cannot be
# pulled.
ZK_IMAGE=${ZK_IMAGE:-zookeeper:3.9.3}
ZK_REGISTRY=${ZK_REGISTRY:-192.168.6.130:5000/library}
ZK_CONTAINER=${ZK_CONTAINER:-cdc-offset-corrupt-zk}
# The port of the ensemble of the run: a free port of the machine when the environment does not
# name one (the ports of the machine are taken).
ZK_PORT=${ZK_PORT:-}
# The root of the nodes of the offset in the ensemble
ZK_ROOT=${ZK_ROOT:-/cdc-offset-corrupt}
ZK_OFFSET_PATH="$ZK_ROOT/$STREAM_ID/offset"

# The port of the capture: a free port of the machine when the environment does not name one.
PORT=${PORT:-}
# How long a capture that refuses to start may take before it is killed (the capture stops by
# itself: the check fails when it does not).
CAPTURE_TIMEOUT=${CAPTURE_TIMEOUT:-120}
# How long the capture may take to publish a message
PUBLISH_TIMEOUT=${PUBLISH_TIMEOUT:-120}

# The rows of the test: the ones that are written before the start of the capture (they must not
# be published when the capture starts at the current position of the source) and the one that is
# written after it (it must be published when the capture is alive).
BEFORE_VALUE="before-the-start"
AFTER_VALUE="after-the-start"

# The rows of the crash: the one that is delivered before the crash (it must not be delivered
# again after the restart) and the one that is written while the capture is down (it must be
# delivered after the restart: the offset was not lost).
CRASH_VALUE="before-the-crash"
AFTER_CRASH_VALUE="after-the-crash"

# The lines of the log that the checks look for
CORRUPTED_GROUP="The offset storage of the group is corrupted ("
CORRUPTED_FILE="The offset storage is corrupted ("
AT_CURRENT_POSITION="the capture starts at the current position of the source"
AT_OLDEST_BINLOG="the capture starts at the oldest binlog file of the source"
NO_OFFSET="holds no offset for the stream"
OFFSET_FOUND="was found in the storage"

FAILED=0
PIDS=()
# The capture that runs in the background (the cases that start it)
CAPTURE_PID=""
# The ensemble of the run (the script stops the one it started)
STARTED_ZK=0
# The source of the run (the script stops the one it started)
STARTED_MYSQL=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, the summary of the run is rendered
# out of it. The detail is optional.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  record failed "$1" "${2:-}"
  FAILED=1
}

# ---------------------------------------------------------------------------
# the clients
# ---------------------------------------------------------------------------

# The client of MySQL: the password is in the environment, so that the client does not warn about
# it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The client of Redis: the helper of the repository speaks RESP itself.
redis_cmd() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" "$@"
}

# Whether a TCP port accepts a connection: port_open <host> <port>
port_open() {
  python3 - "$1" "$2" <<'PY'
import socket, sys
try:
    socket.create_connection((sys.argv[1], int(sys.argv[2])), 2).close()
except Exception:
    sys.exit(1)
PY
}

# Waits until a port accepts a connection: wait_for_port <host> <port> <timeout>
wait_for_port() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    port_open "$1" "$2" && return 0
    sleep 1
  done
  return 1
}

# Waits until a port is free: wait_for_port_free <host> <port> <timeout>
wait_for_port_free() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    port_open "$1" "$2" || return 0
    sleep 1
  done
  return 1
}

# A free port of the machine: free_port
free_port() {
  python3 - <<'PY'
import socket
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.bind(("0.0.0.0", 0))
print(sock.getsockname()[1])
sock.close()
PY
}

# The status of the readiness of a process: ready_code <port>
ready_code() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 3 "localhost:$1/ready" 2>/dev/null || echo "000"
}

# Waits until a process is ready: wait_for_ready <port> <timeout>
wait_for_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(ready_code "$1")" = "200" ] && return 0
    sleep 1
  done
  return 1
}

# The key of the hash of the offset (the redis storage)
REDIS_OFFSET_KEY="$REDIS_PREFIX""cdc:offset:$STREAM_ID"
# The key of the token of the term (the redis storage): it lives in a key of its own
REDIS_TERM_KEY="$REDIS_PREFIX""cdc:term:$STREAM_ID"
# The key of the stream of the table of the test (the queue of the run)
TOPIC_KEY="$REDIS_PREFIX""flink.$DB.$TABLE"
# The key of the registry of the topics (the queue of the run)
REGISTRY_KEY="$REDIS_PREFIX""cdc:topics"

# The number of the messages of the stream of the table of the test: stream_length
stream_length() {
  local length
  length=$(redis_cmd xlen --key "$TOPIC_KEY" 2>/dev/null || true)
  [ -n "$length" ] || length=0
  echo "$length"
}

# The bodies of the messages of the stream of the table of the test: stream_bodies
stream_bodies() {
  redis_cmd stream --key "$TOPIC_KEY" 2>/dev/null || true
}

# Waits until the stream holds a message whose body holds <text>: wait_for_message <text>
# <timeout>
wait_for_message() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if stream_bodies | grep -qF "$1"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Writes the fields of the hash of the offset: redis_hset <key> <field> <value> ...
#
# The helper of the repository does not know the HSET, so the command is spoken here.
redis_hset() {
  local key="$1"; shift
  python3 - "$REDIS_HOST" "$REDIS_PORT" "$key" "$@" <<'PY'
import socket, sys
host, port, key = sys.argv[1], int(sys.argv[2]), sys.argv[3]
pairs = sys.argv[4:]

def encode(*args):
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        raw = arg.encode("utf-8")
        out.append(b"$%d\r\n" % len(raw))
        out.append(raw)
        out.append(b"\r\n")
    return b"".join(out)

sock = socket.create_connection((host, port), 5)
sock.sendall(encode("HSET", key, *pairs))
sock.recv(1024)
sock.close()
PY
}

# ---------------------------------------------------------------------------
# the ensemble of the run
# ---------------------------------------------------------------------------

# Whether the name of an image carries a registry: image_has_registry <image>
#
# "zookeeper:3.9.3" does not (the Docker Hub), "192.168.6.130:5000/library/zookeeper:3.9.3" does
# (the registry of the machine).
image_has_registry() {
  case "$1" in
    */*)
      local first="${1%%/*}"
      case "$first" in
        *.*|*:*|localhost) return 0 ;;
      esac
      ;;
  esac
  return 1
}

# The image of a container: the plain name when it can be used, the image of the registry of the
# machine otherwise: resolve_image <image> <registry>
resolve_image() {
  local image="$1" registry="${2:-}" registry_image=""
  if ! image_has_registry "$image" && [ -n "$registry" ]; then
    registry_image="${registry%/}/$image"
  fi
  # The image that is already on the machine is used as it is: the pull is not needed then.
  if docker image inspect "$image" >/dev/null 2>&1; then
    echo "$image"
    return 0
  fi
  if [ -n "$registry_image" ] && docker image inspect "$registry_image" >/dev/null 2>&1; then
    echo "$registry_image"
    return 0
  fi
  # The image of the Docker Hub is pulled first (the CI has it), the registry of the machine is
  # the fallback (the Docker Hub is not reachable from every machine).
  if ! timeout 300 docker pull "$image" >/dev/null 2>&1; then
    if [ -z "$registry_image" ]; then
      return 1
    fi
    timeout 300 docker pull "$registry_image" >/dev/null 2>&1 || return 1
    echo "$registry_image"
    return 0
  fi
  echo "$image"
  return 0
}

# Starts the source of the run: start_mysql
#
# The server needs a moment before it accepts the connections: the first start writes the data
# directory.
start_mysql() {
  command -v docker >/dev/null 2>&1 || return 1
  local image
  image=$(resolve_image "$MYSQL_IMAGE" "$MYSQL_REGISTRY") || return 1
  docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$MYSQL_CONTAINER" \
    -p "$MYSQL_PORT:3306" \
    -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
    "$image" "${MYSQL_FLAGS[@]}" >/dev/null 2>&1 || return 1
  STARTED_MYSQL=1
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    mysql_root -e "SELECT 1" >/dev/null 2>&1 && return 0
    sleep 2
  done
  return 1
}

# Starts the ensemble of the run: start_zookeeper
start_zookeeper() {
  command -v docker >/dev/null 2>&1 || return 1
  local image
  image=$(resolve_image "$ZK_IMAGE" "$ZK_REGISTRY") || return 1
  docker rm -f "$ZK_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$ZK_CONTAINER" -p "$ZK_PORT:2181" "$image" >/dev/null 2>&1 || return 1
  STARTED_ZK=1
  wait_for_port 127.0.0.1 "$ZK_PORT" 120
}

# The CLI of the ensemble: it lives in the container of the ensemble.
zk_cli() {
  docker exec -i "$ZK_CONTAINER" zkCli.sh -server 127.0.0.1:2181 "$@" 2>/dev/null
}

# Removes a subtree of the ensemble: zk_delete <path>
zk_delete() {
  zk_cli deleteall "$1" >/dev/null 2>&1 || true
}

# Creates a node of the ensemble: zk_create <path> <payload>
#
# The payload must not hold a space: the CLI of ZooKeeper reads a fourth word as an ACL.
zk_create() {
  zk_cli create "$1" "$2" >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------------------
# the capture
# ---------------------------------------------------------------------------

# The arguments of the capture for an offset storage: capture_args <storage> <policy>
#
# The policy may be empty: the option is not given then, and the default of the capture applies.
CAPTURE_ARGS=()
capture_args() {
  local storage="$1" policy="$2"
  CAPTURE_ARGS=(
    --server.port="$PORT"
    --cdc.capture.mysql.host="$MYSQL_HOST"
    --cdc.capture.mysql.port="$MYSQL_PORT"
    --cdc.capture.mysql.username="$CDC_USER"
    --cdc.capture.mysql.password="$CDC_PASSWORD"
    --cdc.capture.mysql.server-id="$SERVER_ID"
    --cdc.capture.mysql.include-databases="$DB"
    --cdc.capture.stream-id="$STREAM_ID"
    --cdc.capture.mq.type=redis
    --cdc.capture.mq.env=PROD
    --cdc.capture.mq.options.host="$REDIS_HOST"
    --cdc.capture.mq.options.port="$REDIS_PORT"
    --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX"
    --cdc.capture.offset-store="$storage"
  )
  case "$storage" in
    jdbc)
      CAPTURE_ARGS+=(
        "--cdc.capture.offset-options.url=$MYSQL_URL"
        --cdc.capture.offset-options.schema=cdc
        "--cdc.capture.offset-options.table=$OFFSET_TABLE"
        --cdc.capture.offset-options.auto-create=false
      )
      ;;
    redis)
      CAPTURE_ARGS+=(
        "--cdc.capture.offset-options.host=$REDIS_HOST"
        "--cdc.capture.offset-options.port=$REDIS_PORT"
        "--cdc.capture.offset-options.key-prefix=$REDIS_PREFIX"
      )
      ;;
    zookeeper)
      CAPTURE_ARGS+=(
        "--cdc.capture.offset-options.connect=$ZK_CONNECT"
        "--cdc.capture.offset-options.path=$ZK_OFFSET_PATH"
      )
      ;;
    file)
      CAPTURE_ARGS+=("--cdc.capture.offset-options.path=$OFFSET_FILE")
      ;;
  esac
  if [ -n "$policy" ]; then
    CAPTURE_ARGS+=("--cdc.capture.offset-corrupt-policy=$policy")
  fi
}

# Runs the capture in the foreground and waits for it: run_capture <log> <args...>
#
# The exit status of the capture comes out. It is 124 when the capture did not stop by itself.
run_capture() {
  local logfile="$1"
  shift
  local status=0
  set +e
  timeout "$CAPTURE_TIMEOUT" env CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB" "$CAPTURE_LAUNCHER" "$@" \
    > "$logfile" 2>&1
  status=$?
  set -e
  return "$status"
}

# Starts the capture in the background: start_capture <log> <args...>
start_capture() {
  local logfile="$1"
  shift
  CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB" "$CAPTURE_LAUNCHER" "$@" > "$logfile" 2>&1 &
  CAPTURE_PID=$!
  PIDS+=("$CAPTURE_PID")
}

# Stops the capture that runs in the background: stop_capture
stop_capture() {
  [ -n "${CAPTURE_PID:-}" ] || return 0
  kill "$CAPTURE_PID" 2>/dev/null || true
  wait "$CAPTURE_PID" 2>/dev/null || true
  CAPTURE_PID=""
}

# Kills the capture that runs in the background: kill_capture
#
# The signal is a KILL: the process has no chance to clean up, the way a crash of the machine does
# not give it any chance either.
kill_capture() {
  [ -n "${CAPTURE_PID:-}" ] || return 0
  kill -9 "$CAPTURE_PID" 2>/dev/null || true
  wait "$CAPTURE_PID" 2>/dev/null || true
  CAPTURE_PID=""
}

# Starts the capture in the background, under strace: start_capture_traced <log> <trace> <args...>
#
# The syscalls that write the offset to the disk are traced: the trace shows that the content of
# the temporary file is written to the disk before the file is renamed, and that the directory is
# written to the disk after the rename. The capture is killed with the trace: the option -k makes
# the kernel kill the tracee when the tracer dies, so the capture does not survive the kill of the
# trace and the trace is complete when the run ends.
start_capture_traced() {
  local logfile="$1" trace="$2"
  shift 2
  strace -f -k -y -e trace=fsync,fdatasync,rename,renameat,renameat2 -o "$trace" \
    env CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB" "$CAPTURE_LAUNCHER" "$@" > "$logfile" 2>&1 &
  CAPTURE_PID=$!
  PIDS+=("$CAPTURE_PID")
  disown "$CAPTURE_PID" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# the fixture
# ---------------------------------------------------------------------------

# The name of the binlog file of the source: current_binlog
current_binlog() {
  mysql_root -N -B -e "SHOW MASTER STATUS;" 2>/dev/null | head -1 | awk '{print $1}'
}

# The tables of the offset of the jdbc storage: prepare_offset_table
#
# The capture does not create them (the option "auto-create" is off): the account of the capture
# may not have the right to create a table.
prepare_offset_table() {
  mysql_root <<SQL
DROP TABLE IF EXISTS cdc.$OFFSET_TABLE;
CREATE TABLE cdc.$OFFSET_TABLE (
  source_id       VARCHAR(191) NOT NULL,
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS cdc.${OFFSET_TABLE}_term;
CREATE TABLE cdc.${OFFSET_TABLE}_term (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
}

# The rows of the test: the ones that are written before the start of the capture
insert_the_rows_before_the_start() {
  mysql_root "$DB" -e "
    INSERT INTO $TABLE(v) VALUES ('$BEFORE_VALUE'), ('$BEFORE_VALUE'), ('$BEFORE_VALUE');"
}

# The row of the test that is written after the start of the capture
insert_the_row_after_the_start() {
  mysql_root "$DB" -e "INSERT INTO $TABLE(v) VALUES ('$AFTER_VALUE');"
}

# Empties the stream of the table of the test: reset_the_stream
reset_the_stream() {
  redis_cmd del --key "$TOPIC_KEY" --key "$REGISTRY_KEY" >/dev/null 2>&1 || true
}

# The row that is delivered before the crash: insert_the_row_before_the_crash
insert_the_row_before_the_crash() {
  mysql_root "$DB" -e "INSERT INTO $TABLE(v) VALUES ('$CRASH_VALUE');"
}

# The row that is written while the capture is down: insert_the_row_after_the_crash
insert_the_row_after_the_crash() {
  mysql_root "$DB" -e "INSERT INTO $TABLE(v) VALUES ('$AFTER_CRASH_VALUE');"
}

# The number of the messages of the stream that hold a value: count_messages <value>
count_messages() {
  local count
  count=$(stream_bodies | grep -cF "$1" || true)
  echo "${count:-0}"
}

# The offset that the file of the offset holds: read_offset_file
#
# The result is "<file>:<position>" when the file holds a valid offset, "missing" when there is no
# file, and "broken" when the file is there but cannot be read (it is empty, or it is not a JSON
# that holds an offset).
read_offset_file() {
  if [ ! -f "$OFFSET_FILE" ]; then
    echo "missing"
    return 0
  fi
  python3 - "$OFFSET_FILE" <<'PY' 2>/dev/null || echo "broken"
import json, sys
try:
    with open(sys.argv[1], "rb") as handle:
        raw = handle.read()
    node = json.loads(raw.decode("utf-8"))
except Exception:
    sys.exit(1)
if not isinstance(node, dict):
    sys.exit(1)
name = node.get("file")
position = node.get("position")
if not isinstance(name, str) or not name.strip():
    sys.exit(1)
if isinstance(position, bool) or not isinstance(position, int) or position <= 0:
    sys.exit(1)
print("%s:%d" % (name, position))
PY
}

# ---------------------------------------------------------------------------
# the corrupted offsets
# ---------------------------------------------------------------------------

# The three kinds of a corrupted offset: illegal-position, unparsable-value, empty-value.
#
# Every storage has its own shape: the jdbc storage holds the columns of a row, the redis storage
# the fields of a hash, the zookeeper storage a JSON payload and the file storage a JSON file.
KIND_ILLEGAL="illegal-position"
KIND_UNPARSABLE="unparsable-value"
KIND_EMPTY="empty-value"

# The name of a kind of a corrupted offset in the report: kind_label <kind>
kind_label() {
  case "$1" in
    "$KIND_ILLEGAL")    echo "an illegal position" ;;
    "$KIND_UNPARSABLE") echo "a value that cannot be parsed" ;;
    "$KIND_EMPTY")      echo "an empty value" ;;
    *) echo "$1" ;;
  esac
}

# Writes the corrupted offset of the jdbc storage: corrupt_jdbc <kind> <binlog file>
corrupt_jdbc() {
  local kind="$1" file="$2"
  prepare_offset_table
  case "$kind" in
    "$KIND_ILLEGAL")
      # a position that is not one
      mysql_root -e "INSERT INTO cdc.$OFFSET_TABLE
        (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)
        VALUES ('$STREAM_ID', '$file', -1, '', 0, 1, 0);"
      ;;
    "$KIND_UNPARSABLE")
      # a position that is not a number: the column of the position holds a text
      mysql_root -e "ALTER TABLE cdc.$OFFSET_TABLE MODIFY binlog_position VARCHAR(64) NOT NULL DEFAULT '';"
      mysql_root -e "INSERT INTO cdc.$OFFSET_TABLE
        (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)
        VALUES ('$STREAM_ID', '$file', 'not-a-number', '', 0, 1, 0);"
      ;;
    "$KIND_EMPTY")
      # a row without a binlog file
      mysql_root -e "INSERT INTO cdc.$OFFSET_TABLE
        (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)
        VALUES ('$STREAM_ID', '', 4711, '', 0, 1, 0);"
      ;;
    *)
      return 1
      ;;
  esac
}

# Writes the corrupted offset of the redis storage: corrupt_redis <kind> <binlog file>
corrupt_redis() {
  local kind="$1" file="$2"
  redis_cmd del --key "$REDIS_OFFSET_KEY" --key "$REDIS_TERM_KEY" >/dev/null 2>&1 || true
  case "$kind" in
    "$KIND_ILLEGAL")
      redis_hset "$REDIS_OFFSET_KEY" file "$file" position 0 gtid "" eventTs 0 epoch 1
      ;;
    "$KIND_UNPARSABLE")
      redis_hset "$REDIS_OFFSET_KEY" file "$file" position "not-a-number" gtid "" eventTs 0 epoch 1
      ;;
    "$KIND_EMPTY")
      redis_hset "$REDIS_OFFSET_KEY" file "" position 4711 gtid "" eventTs 0 epoch 1
      ;;
    *)
      return 1
      ;;
  esac
}

# Writes the corrupted offset of the zookeeper storage: corrupt_zookeeper <kind> <binlog file>
corrupt_zookeeper() {
  local kind="$1" file="$2" payload
  zk_delete "$ZK_ROOT"
  case "$kind" in
    "$KIND_ILLEGAL")
      payload='{"epoch":1,"file":"'"$file"'","position":0,"gtid":"","eventTs":0}'
      ;;
    "$KIND_UNPARSABLE")
      payload='not-a-json-payload'
      ;;
    "$KIND_EMPTY")
      payload='{"epoch":1,"file":"","position":4711,"gtid":"","eventTs":0}'
      ;;
    *)
      return 1
      ;;
  esac
  zk_create "$ZK_ROOT" ""
  zk_create "$ZK_ROOT/$STREAM_ID" ""
  zk_create "$ZK_OFFSET_PATH" "$payload"
}

# Writes the corrupted offset of the file storage: corrupt_file <kind>
corrupt_file() {
  local kind="$1"
  mkdir -p "$(dirname "$OFFSET_FILE")"
  case "$kind" in
    "$KIND_ILLEGAL")
      # a position that is not one
      printf '{"file":"%s","position":0,"gtid":"","eventTs":0}' "$CURRENT_BINLOG" > "$OFFSET_FILE"
      ;;
    "$KIND_UNPARSABLE")
      # a JSON that cannot be parsed
      printf '{ this is not json' > "$OFFSET_FILE"
      ;;
    "$KIND_EMPTY")
      # an empty file
      : > "$OFFSET_FILE"
      ;;
    *)
      return 1
      ;;
  esac
}

# The line of the log that a corrupted offset has to produce, and the name of the check of it:
# expected_marker <storage> <kind>
#
# The storages of the group say that the offset storage of the group is corrupted, the file
# storage says that the offset storage is corrupted.
MARKER_TEXT=""
MARKER_NAME=""
expected_marker() {
  case "$1" in
    file)
      MARKER_TEXT="$CORRUPTED_FILE"
      MARKER_NAME="the log says that the offset storage is corrupted"
      ;;
    *)
      MARKER_TEXT="$CORRUPTED_GROUP"
      MARKER_NAME="the log says that the offset storage of the group is corrupted"
      ;;
  esac
}

# ---------------------------------------------------------------------------
# the checks
# ---------------------------------------------------------------------------

# The check of a capture that refuses to start: check_refuses <name> <log> <status>
#
# The check records its result and never stops the run: the other checks of the same case have to
# be made as well.
check_refuses() {
  local name="$1" logfile="$2" status="$3"
  if [ "$status" = "124" ]; then
    fail "$name" "the capture did not stop by itself (it was killed after ${CAPTURE_TIMEOUT}s)"
  elif [ "$status" = "0" ]; then
    fail "$name" "the capture exited with the status 0: it started with a corrupted offset"
  else
    pass "$name" "the capture exited with the status $status"
  fi
  return 0
}

# The check of the line of the log: check_says <name> <log> <marker>
#
# The check records its result and never stops the run: the other checks of the same case have to
# be made as well.
check_says() {
  local name="$1" logfile="$2" marker="$3"
  if grep -qF "$marker" "$logfile" 2>/dev/null; then
    pass "$name" "the log holds the line: $(grep -m1 -F "$marker" "$logfile" | cut -c1-160)"
  else
    fail "$name" "the log does not hold the line '$marker' (the log is $logfile)"
  fi
  return 0
}

# The check that the capture did not fall back to the current position of the source:
# check_no_fallback <name> <log>
check_no_fallback() {
  local name="$1" logfile="$2"
  if grep -qF "$AT_CURRENT_POSITION" "$logfile" 2>/dev/null; then
    fail "$name" "the log holds the line of a capture that starts at the current position of the source"
  elif grep -qF "$NO_OFFSET" "$logfile" 2>/dev/null; then
    fail "$name" "the log says that the storage holds no offset for the stream"
  else
    pass "$name" "the log does not hold the line of a capture that starts at the current position of the source"
  fi
  return 0
}

# The check that nothing was published: check_nothing_published <name>
check_nothing_published() {
  local name="$1" published
  published=$(stream_length)
  if [ "$published" = "0" ]; then
    pass "$name" "the stream of the table of the test is empty"
  else
    fail "$name" "the stream of the table of the test holds $published messages"
  fi
  return 0
}

# The case of a storage that refuses to start: run_refuse_case <storage> <kind> <policy>
run_refuse_case() {
  local storage="$1" kind="$2" policy="$3"
  local policy_label="${policy:-the default policy}"
  local kind_name
  kind_name="$(kind_label "$kind")"
  local label="the $storage storage ($kind_name, the policy is $policy_label)"
  local logfile="$LOGS/$storage-$kind-${policy:-default}.log"
  local status=0

  log "$label"
  reset_the_stream
  case "$storage" in
    jdbc)      corrupt_jdbc "$kind" "$CURRENT_BINLOG" ;;
    redis)     corrupt_redis "$kind" "$CURRENT_BINLOG" ;;
    zookeeper) corrupt_zookeeper "$kind" "$CURRENT_BINLOG" ;;
    file)      corrupt_file "$kind" ;;
  esac

  capture_args "$storage" "$policy"
  run_capture "$logfile" "${CAPTURE_ARGS[@]}" || status=$?

  check_refuses "$label: the capture refuses to start" "$logfile" "$status"
  expected_marker "$storage" "$kind"
  check_says "$label: $MARKER_NAME" "$logfile" "$MARKER_TEXT"
  check_no_fallback "$label: the capture does not start at the current position of the source" "$logfile"
  check_nothing_published "$label: nothing is published for the rows of the window"
}

# The case of the file storage that starts: run_file_start_case <kind> <policy> <marker>
#
# The policy 'earliest' starts at the oldest binlog file of the source (the rows of the window are
# replayed), the policy 'latest' starts at the current position of the source (the rows of the
# window are lost).
run_file_start_case() {
  local kind="$1" policy="$2" marker="$3"
  local kind_name
  kind_name="$(kind_label "$kind")"
  local label="the file storage ($kind_name, the policy is $policy)"
  local logfile="$LOGS/file-$kind-$policy.log"

  log "$label"
  reset_the_stream
  corrupt_file "$kind"

  capture_args file "$policy"
  start_capture "$logfile" "${CAPTURE_ARGS[@]}"
  if ! wait_for_ready "$PORT" "$CAPTURE_TIMEOUT"; then
    fail "$label: the capture starts" "the capture is not ready after ${CAPTURE_TIMEOUT}s (the log is $logfile)"
    stop_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the capture starts" "the capture is ready on the port $PORT"
  check_says "$label: the log says where the capture starts" "$logfile" "$marker"

  if [ "$policy" = "earliest" ]; then
    # everything is replayed: the rows that were written before the start are published
    if wait_for_message "$BEFORE_VALUE" "$PUBLISH_TIMEOUT"; then
      pass "$label: the capture replays the rows that were written before the start" \
           "the stream holds the rows of the window"
    else
      fail "$label: the capture replays the rows that were written before the start" \
           "the stream does not hold the rows of the window after ${PUBLISH_TIMEOUT}s"
    fi
  else
    # the window is lost: the rows that were written before the start are not published, but the
    # capture is alive and publishes the rows that are written after the start
    sleep 3
    if stream_bodies | grep -qF "$BEFORE_VALUE"; then
      fail "$label: the capture does not publish the rows that were written before the start" \
           "the stream holds the rows of the window"
    else
      pass "$label: the capture does not publish the rows that were written before the start" \
           "the stream does not hold the rows of the window"
    fi
    insert_the_row_after_the_start
    if wait_for_message "$AFTER_VALUE" "$PUBLISH_TIMEOUT"; then
      pass "$label: the capture publishes the rows that are written after the start" \
           "the capture is alive"
    else
      fail "$label: the capture publishes the rows that are written after the start" \
           "the stream does not hold the row of the capture after ${PUBLISH_TIMEOUT}s"
    fi
  fi
  stop_capture
  wait_for_port_free 127.0.0.1 "$PORT" 30 || true
}

# The case of a crash of the capture that writes its offset in a file:
# run_crash_case <name> <wait for the offset: yes|no>
#
# The capture is killed while it runs, it is started again with the same file of the offset, and
# the increments that were written in the meantime have to be captured: the offset was not lost.
# The batch that was delivered before the crash must not be delivered again: the offset did not go
# back.
#
# The second argument says whether the case waits for the offset of the delivered batch to be on
# the disk before the crash. The case that does not wait kills the capture while the offset may
# still be written: the offset of the batch is then missing, and the capture starts at the current
# position of the source (the policy of a missing offset), and the increments of the window are
# lost - that is the documented behaviour, and the case checks it.
run_crash_case() {
  local name="$1" wait_for_the_offset="$2"
  local label="the crash of the capture with the file storage ($name)"
  local first_log="$LOGS/file-crash-$name-first.log"
  local second_log="$LOGS/file-crash-$name-second.log"
  local saved="" after_crash="" count

  log "$label"
  # the file of the offset of the previous cases is gone: the capture starts at the current
  # position of the source, like a capture that runs for the first time
  rm -f "$OFFSET_FILE" "$OFFSET_FILE.tmp"
  reset_the_stream

  capture_args file ""
  start_capture "$first_log" "${CAPTURE_ARGS[@]}"
  if ! wait_for_ready "$PORT" "$CAPTURE_TIMEOUT"; then
    fail "$label: the capture starts" \
         "the capture is not ready after ${CAPTURE_TIMEOUT}s (the log is $first_log)"
    stop_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the capture starts" "the capture is ready on the port $PORT"

  # The row that is delivered before the crash.
  insert_the_row_before_the_crash
  if ! wait_for_message "$CRASH_VALUE" "$PUBLISH_TIMEOUT"; then
    fail "$label: the row that is written before the crash is published" \
         "the stream does not hold the row after ${PUBLISH_TIMEOUT}s"
    stop_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the row that is written before the crash is published" "the stream holds the row"

  # The offset of the batch that was delivered is on the disk: the crash must not land between
  # the delivery of the batch and the write of its offset, or the batch is delivered again.
  if [ "$wait_for_the_offset" = "yes" ]; then
    local deadline=$(( $(date +%s) + 60 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
      saved=$(read_offset_file)
      case "$saved" in
        *:*) break ;;
      esac
      sleep 1
    done
    case "$saved" in
      *:*) pass "$label: the offset of the delivered batch is on the disk" "$saved" ;;
      *) fail "$label: the offset of the delivered batch is on the disk" \
               "the file of the offset holds '$saved'" ;;
    esac
    # the write of the offset settles before the crash
    sleep 3
  fi

  # The crash: the process is killed, it does not clean up.
  kill_capture
  wait_for_port_free 127.0.0.1 "$PORT" 30 || true
  info "the capture is killed"

  # The file of the offset is never broken by the crash: it holds the old offset or the new one,
  # and never a file that holds nothing.
  after_crash=$(read_offset_file)
  case "$after_crash" in
    *:*) pass "$label: the crash does not break the file of the offset" "it holds $after_crash" ;;
    missing)
      if [ "$wait_for_the_offset" = "yes" ]; then
        fail "$label: the crash does not break the file of the offset" "the file of the offset is gone"
      else
        pass "$label: the crash does not break the file of the offset" \
             "the file of the offset is not there: the batch was not committed yet"
      fi
      ;;
    *) fail "$label: the crash breaks the file of the offset" \
             "the file of the offset holds '$after_crash'" ;;
  esac

  # The offset did not go back: the file of the offset holds the offset of the batch that was
  # delivered, and not an older one.
  case "$saved" in
    *:*) case "$after_crash" in
           *:*) if [ "${after_crash##*:}" -ge "${saved##*:}" ]; then
                   pass "$label: the offset did not go back" \
                        "the file of the offset holds $after_crash, it held $saved"
                 else
                   fail "$label: the offset went back" \
                        "the file of the offset holds $after_crash, it held $saved"
                 fi ;;
         esac ;;
  esac

  # The row that is written while the capture is down: the capture has to capture it when it
  # starts again, or the offset was lost.
  insert_the_row_after_the_crash

  # The capture starts again with the same file of the offset. The server id is another one: the
  # server of the source still holds the client of the capture that was killed.
  SERVER_ID=$((SERVER_ID + 1))
  capture_args file ""
  start_capture "$second_log" "${CAPTURE_ARGS[@]}"
  if ! wait_for_ready "$PORT" "$CAPTURE_TIMEOUT"; then
    fail "$label: the capture starts again" \
         "the capture is not ready after ${CAPTURE_TIMEOUT}s (the log is $second_log)"
    stop_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the capture starts again" "the capture is ready on the port $PORT"

  if [ "$after_crash" = "missing" ]; then
    # The offset of the batch was not on the disk when the capture was killed: the capture starts
    # at the current position of the source (the policy of a missing offset), and the increments
    # of the window are lost. That is the documented behaviour, and the case checks it.
    if grep -qF "$AT_CURRENT_POSITION" "$second_log" 2>/dev/null; then
      pass "$label: the capture starts at the current position of the source" \
           "the offset of the batch was not on the disk: the window is lost, as it is documented"
    else
      fail "$label: the capture starts at the current position of the source" \
           "the log of the second run does not hold the line '$AT_CURRENT_POSITION'"
    fi
    stop_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 0
  fi

  # The capture resumes from the offset that is on the disk: the log says where it found it.
  if grep -qF "$OFFSET_FOUND" "$second_log" 2>/dev/null; then
    pass "$label: the capture resumes from the offset that is on the disk" \
         "$(grep -m1 -F "$OFFSET_FOUND" "$second_log" | cut -c1-160)"
  else
    fail "$label: the capture resumes from the offset that is on the disk" \
         "the log of the second run does not hold the line '$OFFSET_FOUND' (the log is $second_log)"
  fi

  # The capture does not start at the current position of the source: the offset was not lost.
  if grep -qF "$AT_CURRENT_POSITION" "$second_log" 2>/dev/null \
     || grep -qF "$NO_OFFSET" "$second_log" 2>/dev/null; then
    fail "$label: the capture does not start at the current position of the source" \
         "the log of the second run holds the line of a capture that starts at the current position"
  else
    pass "$label: the capture does not start at the current position of the source" \
         "the log of the second run does not hold it"
  fi

  # The row that was written while the capture was down is captured: the offset was not lost.
  if wait_for_message "$AFTER_CRASH_VALUE" "$PUBLISH_TIMEOUT"; then
    pass "$label: the row that was written while the capture was down is captured" \
         "the capture resumed from the offset that was on the disk"
  else
    fail "$label: the row that was written while the capture was down is captured" \
         "the stream does not hold the row after ${PUBLISH_TIMEOUT}s: the increments of the window are lost"
  fi

  # The batch that was delivered before the crash is not delivered again: the offset did not go
  # back.
  count=$(count_messages "$CRASH_VALUE")
  if [ "$count" = "1" ]; then
    pass "$label: the batch that was delivered before the crash is not delivered again" \
         "the stream holds the row once"
  else
    fail "$label: the batch that was delivered before the crash is delivered again" \
         "the stream holds the row $count times"
  fi

  stop_capture
  wait_for_port_free 127.0.0.1 "$PORT" 30 || true
}

# The case of the durability of the write of the offset: run_durability_case
#
# The capture runs under strace, and the trace has to show that the content of the temporary file
# is written to the disk before the file is renamed, and that the directory is written to the disk
# after the rename. A kill does not lose the page cache of the machine, so the crash of the
# capture cannot show that the content was written to the disk.
run_durability_case() {
  local label="the durability of the write of the offset"
  local logfile="$LOGS/file-durable.log"
  local trace="$LOGS/file-durable.trace"
  local name dir sync_tmp sync_rename sync_dir

  # The name of the file of the offset and the name of its directory: the trace holds the paths
  name=$(basename "$OFFSET_FILE")
  dir=$(dirname "$OFFSET_FILE")

  rm -f "$OFFSET_FILE" "$OFFSET_FILE.tmp" "$trace"
  reset_the_stream

  capture_args file ""
  start_capture_traced "$logfile" "$trace" "${CAPTURE_ARGS[@]}"
  if ! wait_for_ready "$PORT" "$CAPTURE_TIMEOUT"; then
    fail "$label: the capture starts under the trace" \
         "the capture is not ready after ${CAPTURE_TIMEOUT}s (the log is $logfile)"
    kill_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the capture starts under the trace" "the capture is ready on the port $PORT"

  # The row that is delivered: the offset of its batch is written to the disk.
  insert_the_row_before_the_crash
  if ! wait_for_message "$CRASH_VALUE" "$PUBLISH_TIMEOUT"; then
    fail "$label: the row that is written under the trace is published" \
         "the stream does not hold the row after ${PUBLISH_TIMEOUT}s"
    kill_capture
    wait_for_port_free 127.0.0.1 "$PORT" 30 || true
    return 1
  fi
  pass "$label: the row that is written under the trace is published" "the stream holds the row"

  # The capture is killed: the trace is complete when it is.
  kill_capture
  wait_for_port_free 127.0.0.1 "$PORT" 30 || true

  # The syscalls of the write of the offset: the content of the temporary file is written to the
  # disk (the line of the fsync of the temporary file), the file is renamed (the line of the
  # rename), and the directory is written to the disk (the line of the fsync of the directory).
  sync_tmp=$(grep -n -F "$name.tmp>" "$trace" 2>/dev/null | head -1 | cut -d: -f1)
  sync_rename=$(grep -n -F "$name.tmp" "$trace" 2>/dev/null | grep -F "rename" \
                | grep -F "$name" | head -1 | cut -d: -f1)
  # the fsync of the directory that comes after the rename
  if [ -n "$sync_rename" ]; then
    sync_dir=$(grep -n -F "$dir>" "$trace" 2>/dev/null | cut -d: -f1 \
               | awk -v r="$sync_rename" '$1 > r {print $1; exit}')
  else
    sync_dir=""
  fi

  if [ -z "$sync_tmp" ]; then
    fail "$label: the content of the temporary file is written to the disk" \
         "the trace does not hold the fsync of $name.tmp (the trace is $trace)"
  elif [ -z "$sync_rename" ]; then
    fail "$label: the content of the temporary file is written to the disk" \
         "the trace does not hold the rename of $name.tmp (the trace is $trace)"
  elif [ "$sync_tmp" -lt "$sync_rename" ]; then
    pass "$label: the content of the temporary file is written to the disk before the rename" \
         "the fsync of $name.tmp is at the line $sync_tmp, the rename at the line $sync_rename"
  else
    fail "$label: the file is renamed before its content is written to the disk" \
         "the fsync of $name.tmp is at the line $sync_tmp, the rename at the line $sync_rename"
  fi

  if [ -z "$sync_dir" ]; then
    fail "$label: the rename is written to the disk of the directory" \
         "the trace does not hold the fsync of $dir (the trace is $trace)"
  elif [ -z "$sync_rename" ]; then
    fail "$label: the rename is written to the disk of the directory" \
         "the trace does not hold the rename of $name.tmp (the trace is $trace)"
  elif [ "$sync_dir" -gt "$sync_rename" ]; then
    pass "$label: the rename is written to the disk of the directory" \
         "the fsync of $dir is at the line $sync_dir, the rename at the line $sync_rename"
  else
    fail "$label: the rename is not written to the disk of the directory" \
         "the fsync of $dir is at the line $sync_dir, the rename at the line $sync_rename"
  fi
}

# ---------------------------------------------------------------------------
# the cleanup
# ---------------------------------------------------------------------------

cleanup() {
  set +e
  stop_capture
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
  done
  mysql_root -e "DROP TABLE IF EXISTS cdc.$OFFSET_TABLE; DROP TABLE IF EXISTS cdc.${OFFSET_TABLE}_term;" >/dev/null 2>&1 || true
  mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  if [ "$STARTED_ZK" = "1" ]; then
    docker rm -f "$ZK_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [ "$STARTED_MYSQL" = "1" ]; then
    docker rm -f "$MYSQL_CONTAINER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------

rm -rf "$WORK"
mkdir -p "$LIB" "$LOGS"
: > "$CHECKS"

# The file of the offset of the file storage
OFFSET_FILE="$WORK/offset.json"
# The ports of the run: they are free ports of the machine when the environment does not name them
# (the ports of the machine are taken, and another run may be using them).
[ -n "$PORT" ] || PORT=$(free_port)
[ -n "$ZK_PORT" ] || ZK_PORT=$(free_port)
[ -n "$MYSQL_PORT" ] || MYSQL_PORT=$(free_port)
# The JDBC URL of the source (the table of the offset of the jdbc storage lives in it)
MYSQL_URL="jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8"
# The connection string of the ensemble of the run
ZK_CONNECT="127.0.0.1:$ZK_PORT"
# The server id of the capture: it has to differ from the ones of the other captures of the source
SERVER_ID=$(( 30000 + ($$ % 20000) ))

[ -f "$CAPTURE_JAR" ] || { fail "the capture jar is there" "the capture jar is missing: $CAPTURE_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$MQ_JAR" ] || { fail "the message queue jar is there" "the jar is missing: $MQ_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$HA_JDBC_JAR" ] || { fail "the jdbc storage jar is there" "the jar is missing: $HA_JDBC_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$HA_REDIS_JAR" ] || { fail "the redis storage jar is there" "the jar is missing: $HA_REDIS_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$HA_ZK_JAR" ] || { fail "the zookeeper storage jar is there" "the jar is missing: $HA_ZK_JAR, run './mvnw clean package' first"; exit 1; }
command -v mysql >/dev/null || { fail "the mysql client is there" "the mysql client is missing"; exit 1; }
command -v curl >/dev/null || { fail "curl is there" "curl is missing"; exit 1; }
command -v python3 >/dev/null || { fail "python3 is there" "python3 is missing"; exit 1; }
command -v docker >/dev/null || { fail "docker is there" "docker is missing: the source and the ZooKeeper ensemble of the run cannot be started"; exit 1; }
port_open "$REDIS_HOST" "$REDIS_PORT" || { fail "the Redis is reachable" "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }
pass "the preconditions are met" "the Redis is reachable and the jars are built"

# The add-on jars: the storages of the offset and the implementation of the message queue are
# dropped into the lib/ directory of the run.
cp "$MQ_JAR" "$HA_JDBC_JAR" "$HA_REDIS_JAR" "$HA_ZK_JAR" "$LIB/"
info "the add-on jars are in $LIB"

# ---------------------------------------------------------------------------
# 1. the fixture
# ---------------------------------------------------------------------------

log "starting the source of the run (the image $MYSQL_IMAGE)"
if ! start_mysql; then
  fail "the source of the run is started" \
       "the MySQL did not start on the port $MYSQL_PORT (the image is $MYSQL_IMAGE, the registry is $MYSQL_REGISTRY)"
  exit 1
fi
pass "the source of the run is started" "the MySQL listens on $MYSQL_HOST:$MYSQL_PORT"

log "preparing the source database"
mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
CREATE DATABASE IF NOT EXISTS cdc;
DROP TABLE IF EXISTS $DB.$TABLE;
CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  v  VARCHAR(64) NOT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
GRANT SELECT, INSERT, UPDATE ON cdc.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
# The source has to send the whole row: the capture does not start otherwise
enable_row_metadata || true
enable_row_image || true
# The rows that are written before the start of the capture: they must not be published when the
# capture starts at the current position of the source
insert_the_rows_before_the_start
CURRENT_BINLOG=$(current_binlog)
info "the table is $DB.$TABLE, the binlog file of the source is ${CURRENT_BINLOG:-unknown}"

# The ensemble of the run: the one of the machine has the digest authentication turned on, and the
# capture does not know how to authenticate.
log "starting the ZooKeeper ensemble of the run"
if ! start_zookeeper; then
  fail "the ZooKeeper ensemble of the run is started" \
       "the ensemble did not start on the port $ZK_PORT (the image is $ZK_IMAGE, the registry is $ZK_REGISTRY)"
  exit 1
fi
pass "the ZooKeeper ensemble of the run is started" "the ensemble listens on $ZK_CONNECT"

# ---------------------------------------------------------------------------
# 2. the shared storages
# ---------------------------------------------------------------------------
#
# The policy of a corrupted offset applies to the file storage only: a shared storage holds the
# offset of the whole group of replicas, and no replica of the group may decide on its own to
# replay everything or to skip the window. The three storages are covered with the three kinds of
# a corrupted offset.

log "the shared storages: a corrupted offset stops the capture"
for storage in jdbc redis zookeeper; do
  for kind in "$KIND_ILLEGAL" "$KIND_UNPARSABLE" "$KIND_EMPTY"; do
    run_refuse_case "$storage" "$kind" "fail"
  done
done

# The policy does not change anything for a shared storage: the capture refuses to start with
# 'earliest' and with 'latest' as well.
log "the shared storages: the policy of a corrupted offset does not apply to them"
for storage in jdbc redis zookeeper; do
  for policy in earliest latest; do
    run_refuse_case "$storage" "$KIND_UNPARSABLE" "$policy"
  done
done

# ---------------------------------------------------------------------------
# 3. the file storage
# ---------------------------------------------------------------------------

log "the file storage: the policy of a corrupted offset decides"
for kind in "$KIND_ILLEGAL" "$KIND_UNPARSABLE" "$KIND_EMPTY"; do
  run_refuse_case "file" "$kind" "fail"
done
run_file_start_case "$KIND_ILLEGAL" "earliest" "$AT_OLDEST_BINLOG"
run_file_start_case "$KIND_ILLEGAL" "latest" "$AT_CURRENT_POSITION"

# ---------------------------------------------------------------------------
# 4. the default of the policy
# ---------------------------------------------------------------------------

log "the default of the policy of a corrupted offset"
# The policy is not given: the default of the capture applies, and it has to be 'fail' (the
# capture does not start on a storage it cannot read).
run_refuse_case "file" "$KIND_ILLEGAL" ""

# ---------------------------------------------------------------------------
# 5. the crash of the capture with the file storage
# ---------------------------------------------------------------------------
#
# The file of the offset is written atomically: a crash leaves the old offset or the new one on
# the disk, and never a file that holds nothing. The capture that is started again resumes from
# the offset that is on the disk: the increments that were written while it was down are captured,
# and the batch that was delivered before the crash is not delivered again.
#
# The first case waits for the offset of the delivered batch to be on the disk before the crash:
# the crash lands after the batch was committed. The second case kills the capture while the
# offset may still be written: the offset of the batch is then missing, and the capture starts at
# the current position of the source (the policy of a missing offset), and the increments of the
# window are lost - that is the documented behaviour of a missing offset.

log "the crash of the capture with the file storage"
run_crash_case "committed" "yes"
run_crash_case "any-moment" "no"

# ---------------------------------------------------------------------------
# 6. the durability of the write of the offset
# ---------------------------------------------------------------------------
#
# The offset of the file storage is written to the disk before the file is renamed: an atomic
# rename is not enough. The content of the temporary file has to be on the disk (or the file that
# the rename leaves behind holds nothing after a crash), and the rename has to be on the disk of
# the directory too (or the old name comes back after a power loss).
#
# A kill does not lose the page cache of the machine, so the crash of the capture cannot show
# that the content was written to the disk: the syscalls of the capture are traced instead, and the
# trace has to show that the content of the temporary file is written to the disk before the file
# is renamed, and that the directory is written to the disk after the rename. A capture that
# renames the file without writing its content to the disk loses the offset when the machine loses
# the power, and nothing says so.
#
# The case is skipped when strace is not on the machine.

log "the durability of the write of the offset"
if ! command -v strace >/dev/null 2>&1; then
  info "strace is not on the machine: the syscalls of the write of the offset are not checked"
else
  run_durability_case
fi

# ---------------------------------------------------------------------------
# 7. the summary
# ---------------------------------------------------------------------------

TOTAL=$(wc -l < "$CHECKS" 2>/dev/null | head -1 || echo 0)
# The count of grep is a line: the "|| true" keeps the counter empty when nothing matches (the
# count of a pattern that is not there is a "0" and a status of 1).
OK=$(grep -c '^ok' "$CHECKS" 2>/dev/null || true)
KO=$(grep -c '^failed' "$CHECKS" 2>/dev/null || true)
OK=${OK:-0}
KO=${KO:-0}
log "the summary: $OK of $TOTAL checks passed"
if [ "$FAILED" != "0" ] || [ "$KO" != "0" ]; then
  info "$KO checks failed, the logs are in $LOGS"
  exit 1
fi
info "the logs are in $LOGS"
exit 0
