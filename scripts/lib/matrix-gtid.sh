#!/usr/bin/env bash
#
# The adapter of the position mode of the matrix.
#
# The capture reads the binlog of MySQL in one of two modes:
#
#   the file/pos mode  the position is the name of the binlog file and the position in it;
#   the GTID mode      the position is the set of the transactions that the server has executed.
#
# The mode is a property of the capture, not of the topology: a cell of the matrix runs in one
# mode or in the other, and the last component of the name of the cell says which one
# (mq/ha/sink/gtid).
#
# The GTID mode needs a source that has the GTID mode of MySQL turned on (gtid_mode=ON and
# enforce_gtid_consistency=ON). The source of the other cells does not need it, so the cells of
# the GTID mode read a MySQL of their own: the driver starts it with docker and stops it at the
# end of the run. The source of a cell of the GTID mode is also the destination of its landing
# and the storage of the shared offset of its HA mode: everything of the cell lives on that
# server.
#
# The image of that server is the image of the source of the run (MATRIX_MYSQL_IMAGE), so that the
# cells of the GTID mode read the same version of MySQL as the other cells of the run.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   GTID_HOST, GTID_PORT     the source of the cells of the GTID mode (default 127.0.0.1:3307)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   MATRIX_MYSQL_IMAGE       the image of the source of the run (default: mysql:8.0.46)

# The server of the cells of the GTID mode: it is not the source of the other cells.
GTID_HOST=${GTID_HOST:-127.0.0.1}
GTID_PORT=${GTID_PORT:-3307}

# The broker that the run started.
STARTED_GTID=0

# The cells of the GTID mode: the leader is killed and the standby takes over in the GTID mode,
# and the capture is killed and started again in the GTID mode. The two of them prove that the
# capture reads the offset storage back in the GTID mode: the set of the storage is merged into
# the set of the configuration, and the capture resumes where the previous one stopped.
#
# The backends of the shared offset are all there: the JDBC one, the ZooKeeper one and the Redis
# one. A backend that stores the set of the transactions in its own way (the JSON of a znode, the
# fields of a hash) has to give it back the same way, and the cells of the GTID mode are what
# proves it.
GTID_CELLS="redis/jdbc/jdbc/gtid redis/none/jdbc/gtid redis/zookeeper/jdbc/gtid redis/redis/jdbc/gtid"

# ---------------------------------------------------------------------------
# the server of the cells of the GTID mode
# ---------------------------------------------------------------------------

# The MySQL of the cells of the GTID mode: a single node with the GTID mode turned on.
start_gtid_server() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local image="${MATRIX_MYSQL_IMAGE:-mysql:8.0.46}"
  local name="${MATRIX_MYSQL_GTID_CONTAINER:-cdc-matrix-mysql-gtid}"
  log "starting the MySQL of the GTID mode (the image $image)"
  docker rm -f "$name" >/dev/null 2>&1 || true

  # The flags of the server: the GTID mode of MySQL, the binary log in the row format with the
  # whole image of the row, and the metadata of the rows of the binlog.
  local -a flags=(
    --gtid-mode=ON
    --enforce-gtid-consistency=ON
    --server-id=1
    --binlog-format=ROW
    --binlog-row-image=FULL
    --log-bin=binlog
  )
  if source_image_is_legacy "$image"; then
    # MySQL 5.7 does not know the metadata of the rows of the binlog: the server does not start
    # with the flag. The capture rebuilds the schema of a table out of the JDBC metadata then.
    info "the image $image does not know the metadata of the rows of the binlog"
  else
    flags+=(--binlog-row-metadata=FULL)
  fi

  docker run -d --name "$name" \
    -p "$GTID_PORT:3306" \
    -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
    "$image" "${flags[@]}" \
    >/dev/null || {
    echo "the MySQL of the GTID mode did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  STARTED_GTID=1

  # The server needs a moment before it accepts the connections: the first start writes the
  # data directory.
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if mysql_at "$GTID_HOST" "$GTID_PORT" -e "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "the MySQL of the GTID mode did not become ready on $GTID_HOST:$GTID_PORT" >&2
  return 1
}

stop_gtid_server() {
  [ "${STARTED_GTID:-0}" = "1" ] || return 0
  docker rm -f "${MATRIX_MYSQL_GTID_CONTAINER:-cdc-matrix-mysql-gtid}" >/dev/null 2>&1 || true
  STARTED_GTID=0
}

# Whether the server of the cells of the GTID mode has the GTID mode of MySQL turned on:
# gtid_mode_on
gtid_mode_on() {
  local mode consistency
  mode=$(mysql_at "$GTID_HOST" "$GTID_PORT" -N -B -e "SELECT @@GLOBAL.gtid_mode" 2>/dev/null)
  consistency=$(mysql_at "$GTID_HOST" "$GTID_PORT" -N -B \
    -e "SELECT @@GLOBAL.enforce_gtid_consistency" 2>/dev/null)
  [ "$mode" = "ON" ] && [ "$consistency" = "ON" ]
}

# Makes sure that the source of the cells of the GTID mode is there: gtid_prepare
#
# The server that is already running is used as it is when it has the GTID mode on, unless the
# run says otherwise (MATRIX_GTID_MANAGE: auto = use it when it can be used, 1 = always start
# one, 0 = never).
gtid_prepare() {
  case "${MATRIX_GTID_MANAGE:-auto}" in
    0)
      # the server of the machine is used as it is: it is checked below
      ;;
    1)
      start_gtid_server || return 1
      ;;
    *)
      if gtid_mode_on; then
        return 0
      fi
      # The server that is there cannot be used: the run starts one of its own, on another port
      # when the port of the run is taken.
      if port_open "$GTID_HOST" "$GTID_PORT"; then
        GTID_PORT=$(free_ports 1)
      fi
      start_gtid_server || return 1
      ;;
  esac

  # The GTID mode of MySQL has to be on: the capture reads the binlog in the GTID mode, and the
  # server sends the transactions that are not in the set of the position.
  if ! gtid_mode_on; then
    echo "the MySQL on $GTID_HOST:$GTID_PORT does not have the GTID mode of MySQL turned on" >&2
    echo "  (gtid_mode=OFF and enforce_gtid_consistency=OFF have to be turned on)" >&2
    return 1
  fi
  return 0
}

# ---------------------------------------------------------------------------
# the sets of the transactions
# ---------------------------------------------------------------------------

# The set of the transactions that the source has executed: gtid_executed
#
# It is the position of the first start of the capture in the GTID mode: the server sends the
# transactions that are not in it.
gtid_executed() {
  mysql_root -N -B -e "SELECT @@GLOBAL.gtid_executed"
}

# Whether the set of the transactions covers the other one: gtid_covers <subset> <set>
#
# The server itself knows whether a set of transactions covers another one.
gtid_covers() {
  local subset="$1" set="$2"
  [ -n "$subset" ] || return 0
  [ -n "$set" ] || return 1
  local covered
  covered=$(mysql_root -N -B -e "SELECT GTID_SUBSET('$subset', '$set')" 2>/dev/null)
  [ "$covered" = "1" ]
}

# The checks of the resume in the GTID mode: gtid_resume_check <port> <ha> <who>
#
# The capture has to start in the GTID mode, and the set of the position has to cover the set of
# the offset storage: the offset storage is read back in the GTID mode (the set of the storage is
# merged into the set of the configuration), and the capture resumes where the previous one
# stopped. The rows that were published before are not published again, and the rows that come
# after are not lost.
gtid_resume_check() {
  local port="$1" ha="$2" who="$3"
  local start_offset stored merged

  start_offset=$(json_get "localhost:$port/status" startOffset)
  case "$start_offset" in
    "GTID "*)
      pass "$who starts in the GTID mode"
      ;;
    *)
      fail "$who does not start in the GTID mode" "the start offset is $start_offset"
      return 0
      ;;
  esac

  # The set of the position is between "GTID " and " (resume)": the marker of the resume is
  # there when the set of the offset storage has moved the position forward.
  merged="${start_offset#GTID }"
  case "$merged" in
    *" (resume)")
      merged="${merged% (resume)}"
      pass "$who resumes from the offset storage"
      ;;
    *)
      fail "$who does not resume from the offset storage" \
           "the start offset is $start_offset: the set of the offset storage is not in it"
      return 0
      ;;
  esac

  stored=$(ha_shared_gtid "$ha")
  if [ -z "$stored" ]; then
    fail "the offset storage holds no set of transactions" \
         "the set of the offset storage is empty"
    return 0
  fi
  if gtid_covers "$stored" "$merged"; then
    pass "$who resumes after the transactions of the offset storage"
  else
    fail "$who does not resume after the transactions of the offset storage" \
         "the set of the offset storage is $stored, the set of the position is $merged"
  fi
}
