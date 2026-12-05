#!/usr/bin/env bash
#
# The adapter of the HA mode of the matrix.
#
# The HA mode is the leader election of the replicas of the capture: the winner captures the
# stream, the others wait in standby and take over when it dies. The shared offset storage and
# the election are add-on jars (they are not built into the capture), and every backend has its
# own options.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   CELL_PREFIX       the prefix of the keys of the cell (the Redis backend)
#   OFFSET_TABLE      the name of the table of the offset (the jdbc backend)
#   LOCK_NAME         the name of the lock of the election (the jdbc backend)
#   ZK_CONNECT        the connection string of the ensemble (the zookeeper backend)
#   ZK_OFFSET_PATH    the path of the znode of the offset (the zookeeper backend)
#   ZK_ELECTION_PATH  the path of the znode of the election (the zookeeper backend)

# The options of the HA mode, filled by ha_capture_args.
HA_ARGS=()

# The jar of the backend of the HA mode: ha_jar <ha>
ha_jar() {
  case "$1" in
    jdbc)       echo "$ROOT/cdc-ha-jdbc/target/cdc-ha-jdbc.jar" ;;
    zookeeper)  echo "$ROOT/cdc-ha-zookeeper/target/cdc-ha-zookeeper.jar" ;;
    redis)      echo "$ROOT/cdc-ha-redis/target/cdc-ha-redis.jar" ;;
    *)          echo "" ;;
  esac
}

# The JDBC URL of the source of the cell: the named lock of the election and the shared table of
# the offset of the jdbc backend live there.
#
# It is read when the options are built, not when the file is sourced: the driver sets the source
# of the cell after it sourced this file.
source_jdbc_url() {
  echo "jdbc:mysql://${MYSQL_HOST:-127.0.0.1}:${MYSQL_PORT:-3306}/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8"
}

# The identity of the stream of the cell: the capture uses the address it talks to as the source
# id, and that address is the proxy of the cell when the cell is faulted. The shared offset is
# stored under that id, so the test has to look it up under the same one.
#
# It is read when it is needed, not when the file is sourced: the driver sets the address of the
# capture after it sourced this file.
capture_source_id() {
  echo "${CAPTURE_SOURCE_ID:-${MYSQL_HOST:-127.0.0.1}:${MYSQL_PORT:-3306}}"
}

# The key of the hash that holds the shared offset (the redis backend).
redis_offset_key() {
  echo "${CELL_PREFIX}cdc:offset:$(capture_source_id)"
}

# The key of the fencing token of the cell: it lives in a key of its own, so that the restore of
# the offset does not move it.
redis_term_key() {
  echo "${CELL_PREFIX}cdc:term:$(capture_source_id)"
}

# The options of the capture for the HA mode of the cell: ha_capture_args <ha>
# (the result is in HA_ARGS).
ha_capture_args() {
  HA_ARGS=()
  case "$1" in
    none)
      # no election: the capture of the cell is alone, the offset lives in a file of its own
      HA_ARGS=(
        --cdc.capture.offset-store=file
        "--cdc.capture.offset-options.path=$CELL_DIR/offset.json"
      )
      ;;
    jdbc)
      # the named lock of MySQL and the shared table of the offset
      HA_ARGS=(
        --cdc.capture.ha.elector=jdbc
        --cdc.capture.offset-store=jdbc
        --cdc.capture.offset-options.schema=cdc
        "--cdc.capture.offset-options.table=$OFFSET_TABLE"
        # the table of the shared offset is created by the test, not by the capture
        --cdc.capture.offset-options.auto-create=false
        "--cdc.capture.ha.lock-name=$LOCK_NAME"
        # The election and the shared offset live in the source MySQL. A faulted cell reads the
        # binlog through a proxy, and the fault would cut the coordination with it: the
        # leadership would change in the middle of the fault, and the checks of the cell would
        # be about the takeover instead of the fault. The coordination points at the source
        # itself, so that the fault of the stream does not move the election.
        "--cdc.capture.offset-options.url=$(source_jdbc_url)"
        "--cdc.capture.ha.options.url=$(source_jdbc_url)"
      )
      ;;
    zookeeper)
      # the ephemeral nodes of the ensemble
      HA_ARGS=(
        --cdc.capture.ha.elector=zookeeper
        --cdc.capture.offset-store=zookeeper
        "--cdc.capture.offset-options.connect=$ZK_CONNECT"
        "--cdc.capture.offset-options.path=$ZK_OFFSET_PATH"
        "--cdc.capture.ha.options.connect=$ZK_CONNECT"
        "--cdc.capture.ha.lock-name=$ZK_ELECTION_PATH"
      )
      ;;
    redis)
      # the hash of the offset and the lease of the election
      HA_ARGS=(
        --cdc.capture.ha.elector=redis
        --cdc.capture.offset-store=redis
        "--cdc.capture.offset-options.host=$REDIS_HOST"
        "--cdc.capture.offset-options.port=$REDIS_PORT"
        "--cdc.capture.offset-options.key-prefix=$CELL_PREFIX"
        "--cdc.capture.ha.options.host=$REDIS_HOST"
        "--cdc.capture.ha.options.port=$REDIS_PORT"
        "--cdc.capture.ha.options.key-prefix=$CELL_PREFIX"
        # the name of the lock: it is the tail of the key of the lock of the election
        "--cdc.capture.ha.lock-name=$LOCK_NAME"
        # a short lease: the failover of the election is bounded by it
        --cdc.capture.ha.options.lease-ms=5000
      )
      ;;
    *)
      echo "unknown HA backend: $1" >&2
      return 1
      ;;
  esac
}

# ---------------------------------------------------------------------------
# the shared offset
# ---------------------------------------------------------------------------

# The CLI of ZooKeeper: it is either given explicitly, or it is on the PATH, or it is inside the
# container of the ensemble.
#
# The "-i" of docker exec keeps the standard input of the container open: the CLI reads the
# commands of the session from it.
ZK_CLI_CMD=()
zk_cli() {
  if [ "${#ZK_CLI_CMD[@]}" -eq 0 ]; then
    if [ -n "${ZK_CLI:-}" ]; then
      ZK_CLI_CMD=("$ZK_CLI")
    elif command -v zkCli.sh >/dev/null 2>&1; then
      ZK_CLI_CMD=(zkCli.sh)
    else
      ZK_CLI_CMD=(docker exec -i "${ZK_CONTAINER:-locks-zookeeper}" zkCli.sh)
    fi
  fi
  "${ZK_CLI_CMD[@]}" -server "$ZK_CONNECT" "$@" 2>/dev/null
}

# The payload of a znode (the JSON of the offset), empty when the node does not exist.
zk_get() {
  zk_cli get "$1" | grep -E '^\{.*\}$' | head -1
}

# Removes a subtree of ZooKeeper.
zk_delete() {
  zk_cli deleteall "$1" >/dev/null 2>&1 || true
}

# The client of Redis: the helper speaks RESP itself, so neither redis-cli nor redis-py has to
# be installed on the machine that runs the test.
redis_cmd() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --username "$REDIS_USERNAME" --password "$REDIS_AUTH" --database "$REDIS_DB" "$@"
}

# The value of a field of the hash that holds the offset, empty when the hash is gone.
redis_hget() {
  redis_cmd hget --key "$1" --field "$2" 2>/dev/null || true
}

# The position (file:position) of the shared offset: ha_shared_position <ha>
ha_shared_position() {
  case "$1" in
    none)
      # The single instance deployment: the offset lives in a file of the process. A file that is
      # missing or broken has no position: the capture starts from the current offset of the
      # server then.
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
' "$CELL_DIR/offset.json" 2>/dev/null || true
      ;;
    jdbc)
      mysql_root -N -B -e "SELECT CONCAT(binlog_file,':',binlog_position)
                           FROM cdc.$OFFSET_TABLE WHERE source_id = '$(capture_source_id)'" 2>/dev/null
      ;;
    zookeeper)
      zk_get "$ZK_OFFSET_PATH" \
        | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["file"]+":"+str(d["position"]))' 2>/dev/null
      ;;
    redis)
      local file position
      file=$(redis_hget "$(redis_offset_key)" file)
      position=$(redis_hget "$(redis_offset_key)" position)
      if [ -n "$file" ]; then
        echo "$file:$position"
      fi
      ;;
  esac
}

# The fencing token of the shared offset: ha_shared_epoch <ha>
ha_shared_epoch() {
  case "$1" in
    jdbc)
      mysql_root -N -B -e "SELECT epoch FROM cdc.$OFFSET_TABLE WHERE source_id = '$(capture_source_id)'" 2>/dev/null
      ;;
    zookeeper)
      zk_get "$ZK_OFFSET_PATH" | python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])' 2>/dev/null
      ;;
    redis)
      redis_hget "$(redis_offset_key)" epoch
      ;;
  esac
}

# The set of the transactions of the shared offset: ha_shared_gtid <ha>
#
# It is the position of the capture in the GTID mode: the set of the storage is merged into the
# set of the configuration on every start.
ha_shared_gtid() {
  case "$1" in
    none)
      # The single instance deployment: the offset lives in a file of the process.
      python3 -c '
import json, sys
try:
    with open(sys.argv[1]) as f:
        offset = json.load(f)
except Exception:
    sys.exit(0)
print(offset.get("gtid") or "")
' "$CELL_DIR/offset.json" 2>/dev/null || true
      ;;
    jdbc)
      mysql_root -N -B -e "SELECT gtid FROM cdc.$OFFSET_TABLE WHERE source_id = '$(capture_source_id)'" 2>/dev/null
      ;;
    zookeeper)
      zk_get "$ZK_OFFSET_PATH" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("gtid") or "")' 2>/dev/null
      ;;
    redis)
      redis_hget "$(redis_offset_key)" gtid
      ;;
  esac
}

# The role of a replica of the capture: leader / standby / unreachable.
ha_role() {
  local role
  role=$(json_get "localhost:$1/status" ha.role)
  [ -n "$role" ] || role="unreachable"
  echo "$role"
}

# ---------------------------------------------------------------------------
# the preparation of the shared storage
# ---------------------------------------------------------------------------

# Makes the shared storage of the cell empty: ha_prepare <ha>
#
# A run that was interrupted leaves an offset and a lock behind, and the next run of the same
# cell would resume from them.
ha_prepare() {
  case "$1" in
    none)
      rm -f "$CELL_DIR/offset.json"
      ;;
    jdbc)
      mysql_root -e "DROP TABLE IF EXISTS cdc.$OFFSET_TABLE;" 2>/dev/null || true
      # The table of the terms goes as well: a token that is left behind would make the cell look
      # like a storage that has been reset.
      mysql_root -e "DROP TABLE IF EXISTS cdc.$OFFSET_TERM_TABLE;" 2>/dev/null || true
      ;;
    zookeeper)
      zk_delete "$ZK_OFFSET_PATH"
      zk_delete "$ZK_TERM_PATH"
      ;;
    redis)
      redis_cmd del --key "$(redis_offset_key)" --key "$(redis_term_key)" --key "$REDIS_LOCK_KEY" >/dev/null 2>&1 || true
      ;;
  esac
}
