#!/usr/bin/env bash
#
# The adapter of the landing of the sink of the matrix.
#
# The landing of the sink is the destination the messages are written to: the log of the sink
# (the only one that is built in) or one of the add-on jars (a JDBC database, a PostgreSQL, an
# Elasticsearch). Every landing has its own options and its own way of reading its rows back,
# and every one of them is read the same way: the rows of the destination have to be the rows of
# the source, field by field.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   DEST              the destination of the cell: a database of MySQL, a schema of PostgreSQL
#                     or the index of Elasticsearch
#   TABLE             the name of the table of the destination (the same as the source)
#   MATRIX_ES_URL     the URL of the cluster of Elasticsearch

# The options of the landing, filled by sink_args.
SINK_ARGS=()

# The jar of the landing: sink_jar <sink>
# (the log landing is built into the sink, it has no jar).
sink_jar() {
  case "$1" in
    log)        echo "" ;;
    jdbc)       echo "$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar" ;;
    postgresql) echo "$ROOT/cdc-sink-postgresql/target/cdc-sink-postgresql.jar" ;;
    es)         echo "$ROOT/cdc-sink-es/target/cdc-sink-es.jar" ;;
    *)          echo "" ;;
  esac
}

# The options of the sink for the landing of the cell: sink_args <sink>
# (the result is in SINK_ARGS).
sink_args() {
  SINK_ARGS=()
  case "$1" in
    log)
      SINK_ARGS=(
        --cdc.sink.sink.type=log
      )
      ;;
    jdbc)
      SINK_ARGS=(
        --cdc.sink.sink.type=jdbc
        "--cdc.sink.sink.options.url=$MYSQL_DEST_URL"
        "--cdc.sink.sink.options.username=$MYSQL_ROOT_USER"
        "--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD"
        "--cdc.sink.sink.options.schema=$DEST"
        # the DDL of the source is applied to the destination: the schema of the destination has
        # to follow the schema of the source
        --cdc.sink.sink.options.apply-ddl=true
      )
      ;;
    postgresql)
      SINK_ARGS=(
        --cdc.sink.sink.type=postgresql
        "--cdc.sink.sink.options.url=$PG_DEST_URL"
        "--cdc.sink.sink.options.username=$PG_USER"
        "--cdc.sink.sink.options.password=$PG_PASSWORD"
        "--cdc.sink.sink.options.schema=$DEST"
        # the DDL of the source is applied to the destination: the schema of the destination has
        # to follow the schema of the source
        --cdc.sink.sink.options.apply-ddl=true
      )
      ;;
    es)
      SINK_ARGS=(
        --cdc.sink.sink.type=es
        "--cdc.sink.sink.options.hosts=$MATRIX_ES_URL"
        "--cdc.sink.sink.options.index-pattern=$DEST"
      )
      ;;
    *)
      echo "unknown landing: $1" >&2
      return 1
      ;;
  esac
}

# The rows of the destination, in the format of the report: sink_dest_rows <sink>
#
# The shape of the rows is the shape of the rows of the source: the key of the message first,
# then the columns. The two are compared byte by byte, so the values have to be rendered the
# same way on both sides.
sink_dest_rows() {
  # the first column of a row is the identity of the row, written the way the capture writes the
  # key of a message (the rows of the source are written the same way)
  sink_dest_rows_raw "$1" | cdc_key_column
}

# The rows of the destination, with the values of the columns as they are: sink_dest_rows_raw <sink>
sink_dest_rows_raw() {
  case "$1" in
    log)
      # the log landing has no destination: its rows are in the log of the sink
      ;;
    jdbc)
      # the client speaks UTF-8 whatever the version of the source is (see mysql_at): the text of
      # a row is compared byte by byte with the text of the source
      mysql_root -N -B "$DEST" -e "
        SELECT id, id, order_no, amount, qty, COALESCE(note,'NULL')
        FROM $TABLE ORDER BY id;"
      ;;
    postgresql)
      # the field separator of psql is a bar by default: it is a tab here
      psql_root -t -A -F $'\t' -c "
        SELECT id, id, order_no, amount, qty, COALESCE(note,'NULL')
        FROM \"$DEST\".\"$TABLE\" ORDER BY id;"
      ;;
    es)
      # the output is UTF-8 whatever the locale of the host is: the text of a row is compared byte
      # by byte with the text of the source
      PYTHONIOENCODING=utf-8 python3 - "$MATRIX_ES_URL" "$DEST" "$MATRIX_COLUMNS" <<'PY'
import json, sys, urllib.error, urllib.request

url, index, columns = sys.argv[1], sys.argv[2], sys.argv[3].split(",")
body = json.dumps({"size": 1000, "sort": [{"id": {"order": "asc"}}]}).encode("utf-8")
request = urllib.request.Request("%s/%s/_search" % (url, index), data=body,
                                 headers={"Content-Type": "application/json"})
try:
    with urllib.request.urlopen(request, timeout=30) as response:
        data = json.load(response)
except urllib.error.HTTPError as e:
    if e.code == 404:
        # the index is not there: no row landed
        sys.exit(0)
    sys.stderr.write("the query of the index %s failed: %s\n" % (index, e))
    sys.exit(1)
except Exception as e:
    sys.stderr.write("the cluster of Elasticsearch is not reachable: %s\n" % e)
    sys.exit(1)


def render(value):
    """Renders a value of the document the way the source renders it."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        # a decimal of the source is a double here: it is rendered with the scale of the source
        return "%.4f" % value
    return str(value)


for hit in data.get("hits", {}).get("hits", []):
    source = hit.get("_source", {})
    row = [render(source.get("id"))]
    row += [render(source.get(column)) for column in columns]
    print("\t".join(row))
PY
      ;;
    *)
      echo "unknown landing: $1" >&2
      return 1
      ;;
  esac
}

# Empties the destination of the cell: sink_prepare <sink>
#
# A destination that is not empty would make the comparison of the rows fail for a row that the
# source does not have.
sink_prepare() {
  case "$1" in
    log)
      ;;
    jdbc)
      mysql_root -e "DROP DATABASE IF EXISTS $DEST;" 2>/dev/null || true
      ;;
    postgresql)
      psql_root -c "DROP SCHEMA IF EXISTS \"$DEST\" CASCADE;" >/dev/null 2>&1 || true
      ;;
    es)
      curl -s -X DELETE --max-time 30 "$MATRIX_ES_URL/$DEST" >/dev/null 2>&1 || true
      ;;
  esac
}

# ---------------------------------------------------------------------------
# the schema of the destination
# ---------------------------------------------------------------------------

# Whether the landing has a destination whose schema can be compared with the schema of the
# source: sink_has_destination <sink>
#
# The log landing has no destination at all: it writes the changes to the log.
sink_has_destination() {
  case "$1" in
    log) return 1 ;;
    *) return 0 ;;
  esac
}

# Whether the landing applies the DDL of the source to the destination: sink_applies_ddl <sink>
#
# The log landing has no destination at all, and an index of Elasticsearch has no table to alter:
# both of them only log the DDL of the source.
sink_applies_ddl() {
  case "$1" in
    jdbc|postgresql) return 0 ;;
    *) return 1 ;;
  esac
}

# The columns of the destination: sink_dest_columns <sink>
#
# The names are one per line, in the order of the table. The landing that has no destination (the
# log) has no columns either.
sink_dest_columns() {
  case "$1" in
    log)
      ;;
    jdbc)
      mysql_root -N -B -e "
        SELECT COLUMN_NAME FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA='$DEST' AND TABLE_NAME='$TABLE' ORDER BY ORDINAL_POSITION;"
      ;;
    postgresql)
      psql_root -t -A -c "
        SELECT column_name FROM information_schema.columns
        WHERE table_schema='$DEST' AND table_name='$TABLE' ORDER BY ordinal_position;"
      ;;
    es)
      python3 - "$MATRIX_ES_URL" "$DEST" <<'PY'
import json, sys, urllib.error, urllib.request

url, index = sys.argv[1], sys.argv[2]
try:
    with urllib.request.urlopen("%s/%s/_mapping" % (url, index), timeout=30) as response:
        data = json.load(response)
except urllib.error.HTTPError as e:
    if e.code == 404:
        # the index is not there: no column landed
        sys.exit(0)
    sys.stderr.write("the mapping of the index %s failed: %s\n" % (index, e))
    sys.exit(1)
except Exception as e:
    sys.stderr.write("the cluster of Elasticsearch is not reachable: %s\n" % e)
    sys.exit(1)

for body in data.values():
    properties = body.get("mappings", {}).get("properties", {})
    for field in properties:
        # the metadata of the change is not a column of the source
        if field == "__cdc":
            continue
        print(field)
PY
      ;;
    *)
      echo "unknown landing: $1" >&2
      return 1
      ;;
  esac
}

# The indexes of the destination: sink_dest_indexes <sink>
#
# The names are one per line. The primary key of the table has an index of its own in every
# database, and its name is not the same in all of them, so the indexes of the destination are
# not compared with the ones of the source: the ones of the evolution of the schema are looked up
# by their name.
sink_dest_indexes() {
  case "$1" in
    log)
      ;;
    jdbc)
      mysql_root -N -B -e "
        SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA='$DEST' AND TABLE_NAME='$TABLE' ORDER BY INDEX_NAME;"
      ;;
    postgresql)
      psql_root -t -A -c "
        SELECT indexname FROM pg_indexes WHERE schemaname='$DEST' AND tablename='$TABLE'
        ORDER BY indexname;"
      ;;
    es)
      # an index of Elasticsearch has no index of its own
      ;;
    *)
      echo "unknown landing: $1" >&2
      return 1
      ;;
  esac
}

# Whether the destination has the column: sink_has_column <sink> <name>
sink_has_column() {
  local columns
  columns=$(sink_dest_columns "$1")
  printf '%s\n' "$columns" | grep -qx "$2"
}

# Whether the destination has the index: sink_has_index <sink> <name>
sink_has_index() {
  local indexes
  indexes=$(sink_dest_indexes "$1")
  printf '%s\n' "$indexes" | grep -qx "$2"
}

# Waits until the destination has the column (or does not have it any more):
# sink_wait_for_column <sink> <name> <present|absent> <timeout>
sink_wait_for_column() {
  local deadline=$(( $(date +%s) + $4 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if sink_has_column "$1" "$2"; then
      if [ "$3" = "present" ]; then
        return 0
      fi
    elif [ "$3" = "absent" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until the destination has the index (or does not have it any more):
# sink_wait_for_index <sink> <name> <present|absent> <timeout>
sink_wait_for_index() {
  local deadline=$(( $(date +%s) + $4 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if sink_has_index "$1" "$2"; then
      if [ "$3" = "present" ]; then
        return 0
      fi
    elif [ "$3" = "absent" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# ---------------------------------------------------------------------------
# the cluster of Elasticsearch
# ---------------------------------------------------------------------------
#
# The driver starts the cluster when there is none and stops the one it started.

# The cluster of Elasticsearch of the run: a single node without the security.
start_es() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local image="${MATRIX_ES_IMAGE:-library/elasticsearch:8.15.5}"
  local name="${MATRIX_ES_CONTAINER:-cdc-matrix-es}"
  local port="${MATRIX_ES_PORT:-9200}"
  # Elasticsearch needs a map count that is bigger than the default of Linux (it refuses to
  # start otherwise). The change is a best effort: it needs the rights of the administrator.
  local map_count
  map_count=$(cat /proc/sys/vm/max_map_count 2>/dev/null || echo 0)
  if [ "$map_count" -lt 262144 ] 2>/dev/null; then
    sudo sysctl -w vm.max_map_count=262144 >/dev/null 2>&1 || true
  fi
  log "starting the Elasticsearch (the image $image)"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" \
    -p "$port:9200" \
    -e "discovery.type=single-node" \
    -e "xpack.security.enabled=false" \
    -e "xpack.security.http.ssl.enabled=false" \
    -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
    -e "cluster.name=cdc-matrix" \
    "$image" >/dev/null || return 1
  STARTED_ES=1
  wait_for_port 127.0.0.1 "$port" 180
}

stop_es() {
  [ "${STARTED_ES:-0}" = "1" ] || return 0
  docker rm -f "${MATRIX_ES_CONTAINER:-cdc-matrix-es}" >/dev/null 2>&1 || true
  STARTED_ES=0
}

# Makes sure that the cluster of Elasticsearch is there: es_prepare
#
# The cluster that is already running is used as it is, unless the run says otherwise
# (MATRIX_ES_MANAGE: auto = start one when there is none, 1 = always start one, 0 = never).
es_prepare() {
  case "${MATRIX_ES_MANAGE:-auto}" in
    0)
      # the cluster of the run is used as it is: it is waited for below
      ;;
    1)
      start_es || return 1
      ;;
    *)
      if ! curl -s --max-time 5 "$MATRIX_ES_URL" >/dev/null 2>&1; then
        start_es || return 1
      fi
      ;;
  esac

  # The cluster answers the requests before it is ready to serve them.
  local deadline=$(( $(date +%s) + 180 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if curl -s --max-time 10 "$MATRIX_ES_URL/_cluster/health?wait_for_status=yellow&timeout=10s" 2>/dev/null \
       | grep -q '"status"'; then
      return 0
    fi
    sleep 2
  done
  echo "the Elasticsearch did not become ready on $MATRIX_ES_URL" >&2
  return 1
}
