#!/usr/bin/env bash
#
# The source of the run of the matrix.
#
# The version of MySQL is a property of the whole run and not of a cell: every cell of the run
# reads the same source, so the version is not an axis of the matrix (the number of the cells
# would explode). The image of the source is chosen with MATRIX_MYSQL_IMAGE, and the driver
# starts a MySQL of that image when the image is given.
#
# The driver starts the source itself (and not the CI) because the flags of the server depend on
# its version:
#
#   MySQL 5.7  the binary log is turned off by default, and the server does not know the metadata
#               of the rows of the binlog (binlog_row_metadata): the capture rebuilds the schema
#               of a table out of the JDBC metadata instead, and it blocks on the rows of the
#               window of a DDL that ran while it was not reading;
#   MySQL 8.4  the statement that tells the current binlog position was renamed (the capture asks
#               for both names);
#   MySQL 9.x  the GTID mode of MySQL is on by default: the transactions carry a GTID even when the
#               capture reads the binlog in the file/pos mode.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   MYSQL_HOST, MYSQL_PORT     the source of the cells
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   MATRIX_MYSQL_IMAGE         the image of the source (default: empty, the source that is already
#                              there is used)
#   MATRIX_MYSQL_MANAGE        auto (start a source when an image is given), 1 (always start one),
#                              0 (never start one)
#   MATRIX_MYSQL_CONTAINER     the name of the container of the source

# The source that the run started.
STARTED_SOURCE=0

# The major version of the tag of an image: the tag of "mysql:5.7.44" is 5, the one of
# "mysql:8.4.13" is 8. An image whose tag does not start with a number has no version that the
# driver can read (an empty string).
source_image_major() {
  local tag="${1##*:}"
  tag="${tag%%.*}"
  case "$tag" in
    '' | *[!0-9]*) echo "" ;;
    *) echo "$tag" ;;
  esac
}

# Whether the image is a MySQL before 8.0: the binary log is off by default there, and the server
# does not know the metadata of the rows of the binlog.
#
# The version is read out of the tag of the image: the tags of the images of the run are pinned
# (mysql:8.0.46, mysql:8.4.13, mysql:9.7.4, mysql:5.7.44).
source_image_is_legacy() {
  local major
  major=$(source_image_major "$1")
  [ -n "$major" ] || return 1
  [ "$major" -lt 8 ]
}

# The flags of the server of the source: the binary log is on, in the row format, with the whole
# image of the row, and the server has an id of its own.
#
# The name of the binary log is the same on every version ("binlog"), so that the files of the
# offset storage of a cell have the same shape whatever the version of the source is.
source_server_flags() {
  printf '%s\n' \
    --server-id=1 \
    --binlog-format=ROW \
    --binlog-row-image=FULL \
    --log-bin=binlog
}

# The MySQL of the source of the run: start_source_server <image>
#
# The container is published on the port of the run, so that the cells of the run (and the
# landing in MySQL) reach it like any other source.
start_source_server() {
  local image="$1"
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local name="${MATRIX_MYSQL_CONTAINER:-cdc-matrix-mysql}"
  log "starting the source of the run (the image $image)"
  docker rm -f "$name" >/dev/null 2>&1 || true

  local -a flags=()
  local flag
  while IFS= read -r flag; do
    flags+=("$flag")
  done < <(source_server_flags "$image")

  docker run -d --name "$name" \
    -p "$MYSQL_PORT:3306" \
    -e "MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD" \
    "$image" "${flags[@]}" >/dev/null || {
    echo "the source of the run did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  STARTED_SOURCE=1

  # The server needs a moment before it accepts the connections: the first start writes the
  # data directory.
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if mysql_at "$MYSQL_HOST" "$MYSQL_PORT" -e "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "the source of the run did not become ready on $MYSQL_HOST:$MYSQL_PORT" >&2
  return 1
}

stop_source_server() {
  [ "${STARTED_SOURCE:-0}" = "1" ] || return 0
  docker rm -f "${MATRIX_MYSQL_CONTAINER:-cdc-matrix-mysql}" >/dev/null 2>&1 || true
  STARTED_SOURCE=0
}

# Makes sure that the source of the run is there: source_prepare
#
# The source that is already running is used as it is, unless the run says which image it wants
# (MATRIX_MYSQL_IMAGE): the driver then starts a MySQL of that image and the cells of the run read
# it. The version of MySQL is a property of the whole run, and this is where it is chosen.
source_prepare() {
  local image="${MATRIX_MYSQL_IMAGE:-}"
  case "${MATRIX_MYSQL_MANAGE:-auto}" in
    0)
      # the source that is there is used as it is
      return 0
      ;;
  esac
  if [ -z "$image" ]; then
    return 0
  fi
  # The port of the source: the one of the run when it is free, another one otherwise (a MySQL of
  # the machine holds it most of the time).
  if port_open "$MYSQL_HOST" "$MYSQL_PORT"; then
    MYSQL_PORT=$(free_ports 1)
    info "the port of the source of the run is $MYSQL_PORT"
  fi
  start_source_server "$image" || return 1
}

# The version of the source of the run: source_version
#
# It is in the report of the run: the reader of the report has to know which version of MySQL the
# rows were read from.
source_version() {
  mysql_root -N -B -e "SELECT VERSION();" 2>/dev/null | head -1 | tr -d '\r'
}
