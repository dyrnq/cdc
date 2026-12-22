#!/usr/bin/env bash
#
# The end-to-end verification of the types of a row: the JSON, the ENUM, the SET, the BLOB and
# the BIT.
#
#   ./scripts/types-e2e.sh
#
# A column of a row is not a text: an ENUM holds the index of its candidate in the binlog, a SET
# holds a bit mask, a BLOB holds bytes and a JSON column holds the binary JSON of MySQL. The
# capture has to turn them back into the values of the source, and the landings have to keep them:
# a label that loses its space, a byte that is mangled or a document that is truncated is a value
# that nobody can trust any more.
#
# What it verifies:
#   1. the capture publishes the document of a JSON column: the value of the message is the base64
#      of the binary JSON of MySQL, and the document it carries is the document of the source;
#   2. the schema of the message (the header cdc.schema) carries the family of every column: the
#      JSON, the ENUM, the SET, the BLOB and the BIT;
#   3. a partial update of a JSON column (the source runs with binlog_row_value_options=PARTIAL_JSON)
#      is published as the whole document: the difference of the source is applied to the image
#      before the change, and the row is published with the document of the source;
#   4. an ENUM and a SET keep their labels, the spaces of the labels included;
#   5. a BLOB and a BIT are published byte for byte;
#   6. the landing of MySQL keeps the types of the source and holds its document: the JSON is a
#      JSON column that holds the document of the source, the ENUM and the SET are texts, the BLOB
#      and the BIT are binary columns;
#   7. the landing of Elasticsearch keeps them too: the JSON is an object that holds the document
#      of the source, the ENUM and the SET are keywords, the BLOB and the BIT are binary fields;
#   8. the two landings hold no poison and no dead letter.
#
# The document of a JSON column is published as the base64 of the **binary JSON** of MySQL (the
# contract of the capture, see docs/wire-format.md), and the destinations decode it: the landing
# of MySQL writes the document of the source in its JSON column, and the index of Elasticsearch
# holds it as an object. The two landings consume every message that the capture published - the three
# inserts of the rows and the two partial updates of the document - so the document that lands is
# the document of the source after the updates.
#
# The values of the test:
#   the ENUM is `ENUM('new','in progress ','done')` and the SET is `SET('a',' b ','c')`: MySQL
#   deletes the **trailing** space of a candidate when the type is created and keeps the leading
#   one, so the source holds `in progress` and `a, b` (the members `a` and ` b`). The checks
#   compare the values of the source with the values that are published and that land, so they
#   hold whatever the server keeps.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture and sink jars, the built cdc-sink-jdbc, cdc-sink-es and cdc-mq-redis jars, the
# mysql client, curl and python3. Docker is needed when there is no cluster of Elasticsearch to
# use.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source (default root/root)
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-types-e2e)
#   ES_URL                         the cluster of the landing (default http://127.0.0.1:9200)
#   ES_IMAGE                       the image of the cluster (default library/elasticsearch:8.15.5)
#   ES_REGISTRY                    the registry of the image (default: none - the CI has Docker
#                                 Hub; the machines without it use 192.168.6.130:5000/library)
#   ES_PORT                        the port of the cluster (default 9200)
#   ES_CONTAINER                   the container of the cluster (default cdc-types-es)
#   CAPTURE_PORT                   the port of the capture (default 8150)
#   SINK_JDBC_PORT                 the port of the JDBC landing (default 8151)
#   SINK_ES_PORT                   the port of the Elasticsearch landing (default 8152)
#   SERVER_ID                      the server id of the capture in the binlog (default 4510)
#   DB                             the database of the source (default typesdemo)
#   TABLE                          the table of the source (default t_types)
#   DEST                           the database of the JDBC landing (default typesdest)
#   INDEX                          the index of the Elasticsearch landing (default typesdemo.t_types)
#   WORK                           the directory of the run (default /tmp/cdc-types-e2e)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
ES_JAR="$ROOT/cdc-sink-es/target/cdc-sink-es.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-types-e2e}
# The add-on jars: one directory per landing, so that the classpath of a sink holds one landing
# only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_JDBC="$WORK/lib-jdbc"
LIB_ES="$WORK/lib-es"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-types-e2e}

# The cluster of the landing of Elasticsearch: the one that is there is used, and one is started
# when there is none.
ES_URL=${ES_URL:-http://127.0.0.1:9200}
ES_IMAGE=${ES_IMAGE:-library/elasticsearch:8.15.5}
ES_REGISTRY=${ES_REGISTRY:-}
ES_PORT=${ES_PORT:-9200}
ES_CONTAINER=${ES_CONTAINER:-cdc-types-es}
STARTED_ES=0

CAPTURE_PORT=${CAPTURE_PORT:-8150}
SINK_JDBC_PORT=${SINK_JDBC_PORT:-8151}
SINK_ES_PORT=${SINK_ES_PORT:-8152}
SERVER_ID=${SERVER_ID:-4510}

# The database and the table of the source, the database of the JDBC landing and the index of the
# Elasticsearch landing.
DB=${DB:-typesdemo}
TABLE=${TABLE:-t_types}
DEST=${DEST:-typesdest}
INDEX=${INDEX:-$DB.$TABLE}

FAILED=0
PIDS=()
# The file of the checks: the report is rendered out of it.
CHECKS="$WORK/checks.tsv"
# The value of binlog_row_value_options of the source before the run: it is put back at the end.
ROW_VALUE_OPTIONS=""
ROW_VALUE_OPTIONS_WAS_SET=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, the report is rendered out of it.
# The detail is optional.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; record failed "$1" "${2:-}"; FAILED=1; }

# The last lines of a log: the paths of this machine are not printed.
show_log() {
  tail -20 "$1" 2>/dev/null | sed "s|$ROOT|.|g" || true
}

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
    # The status of the process is waited for, so that the shell does not tell that it was
    # killed when it reaps it.
    wait "$pid" 2>/dev/null || true
  done
  # The cluster of the landing, when this run started it
  [ "${STARTED_ES:-0}" = "1" ] && docker rm -f "$ES_CONTAINER" >/dev/null 2>&1 || true
  # The streams of the queue of this run
  python3 "$REDIS_SCRIPT" del --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" >/dev/null 2>&1 || true
  # The index of the landing, the table of the destination and the database of the source
  curl -s -X DELETE --max-time 10 "$ES_URL/$INDEX" >/dev/null 2>&1 || true
  mysql_root "$DEST" -e "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  mysql_root -e "DROP DATABASE IF EXISTS $DB; DROP DATABASE IF EXISTS $DEST;" >/dev/null 2>&1 || true
  # The setting of the source is put back the way it was
  if [ "${ROW_VALUE_OPTIONS_WAS_SET:-0}" = "1" ] && [ -n "$ROW_VALUE_OPTIONS" ]; then
    mysql_root -e "SET GLOBAL binlog_row_value_options = '$ROW_VALUE_OPTIONS';" >/dev/null 2>&1 || true
  fi
  return 0
}
trap cleanup EXIT

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, e.g. counters.handled; an empty string when the endpoint is unreachable).
json_get() {
  { curl -s --max-time 3 "$1" 2>/dev/null || true; } | python3 -c '
import json, sys
path = sys.argv[1].split(".")
try:
    value = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
for part in path:
    if isinstance(value, dict):
        value = value.get(part)
    else:
        value = None
    if value is None:
        break
if isinstance(value, (dict, list)):
    print(json.dumps(value))
elif value is None:
    print("")
else:
    print(value)
' "$2" 2>/dev/null || true
}

# Waits until a process is ready: wait_for_ready <port> <timeout>
wait_for_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "localhost:$1/ready" 2>/dev/null || echo 000)" = "200" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until the capture is connected to the source: wait_for_connected <port> <timeout>
wait_for_connected() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(json_get "localhost:$1/status" connected)" = "True" ] && return 0
    sleep 1
  done
  return 1
}

# The bodies of the messages of the table of the test.
stream_bodies() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" --field body stream 2>/dev/null || true
}

# The schemas of the messages: the header cdc.schema of every one of them.
stream_schemas() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" --field cdc.schema stream 2>/dev/null || true
}

# The number of the messages of the table of the test in the stream of the queue.
message_count() {
  python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX"flink."$DB"."$TABLE" xlen 2>/dev/null || echo 0
}

# Waits until the stream of the queue holds the number of the messages: wait_for_messages <count>
# <timeout>
wait_for_messages() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(message_count)" -ge "$1" ] 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

# The value of a message: message <row id> <op> <occurrence> <what> [the expected document]
#
#   the row id   the primary key of the row of the message;
#   the op       the operation of the message (0 insert, 2 update after, 3 delete), empty when the
#                operation does not matter;
#   the occurrence  the number of the message among the ones that match (1 is the first one);
#   the what     what is read out of the message:
#                  text:<column>   the value of the column, as it is in the message;
#                  hex:<column>    the bytes of a binary column, in hexadecimal;
#                  md5:<column>    the digest of the bytes of a binary column;
#                  doc:<column>    the document of a JSON column, decoded from the binary JSON of
#                                 MySQL and rendered as a JSON text whose keys are sorted;
#                  same:<column>   "yes" when the document of the column is the document that is
#                                 given as the last argument.
#
# The document of a JSON column is published as the base64 of the binary JSON of MySQL: the
# decoder below is the one of the capture (the format is described in docs/wire-format.md).
message() {
  python3 - "$WORK/messages.jsonl" "$1" "$2" "$3" "$4" "${5:-}" <<'PY' 2>/dev/null || true
import base64, hashlib, json, struct, sys

path, row_id, op, occurrence, what, expected = sys.argv[1:7]
mode, column = what.split(":", 1)


def read_length(data, pos):
    """The length of a string or of an opaque value: a variable length integer."""
    first = data[pos]
    pos += 1
    if first < 251:
        return first, pos
    if first == 252:
        return int.from_bytes(data[pos:pos + 2], "little"), pos + 2
    if first == 253:
        return int.from_bytes(data[pos:pos + 3], "little"), pos + 3
    return int.from_bytes(data[pos:pos + 8], "little"), pos + 8


def read_offset(data, pos, large):
    """An offset or a length of the binary JSON: two bytes, or four in a large container."""
    size = 4 if large else 2
    return int.from_bytes(data[pos:pos + size], "little"), pos + size


def is_inlined(marker, large):
    """Whether the value is held by the entry of its parent."""
    if marker in (0x04, 0x05, 0x06):
        return True
    return large and marker in (0x07, 0x08)


def read_inlined(data, entry, marker):
    """The value that the entry of the parent holds."""
    if marker == 0x04:
        code = data[entry + 1]
        return {0: None, 1: True, 2: False}[code]
    size = 2 if marker in (0x05, 0x06) else 4
    signed = marker in (0x05, 0x07)
    return int.from_bytes(data[entry + 1:entry + 1 + size], "little", signed=signed)


def read_value(data, marker, start, end):
    """The value of the binary JSON of MySQL whose type marker is known."""
    if marker in (0x00, 0x01):
        return read_container(data, start, end, marker == 0x01, True)
    if marker in (0x02, 0x03):
        return read_container(data, start, end, marker == 0x03, False)
    if marker == 0x04:
        return read_inlined(data, start - 1, marker)
    if marker == 0x05:
        return int.from_bytes(data[start:start + 2], "little", signed=True)
    if marker == 0x06:
        return int.from_bytes(data[start:start + 2], "little", signed=False)
    if marker == 0x07:
        return int.from_bytes(data[start:start + 4], "little", signed=True)
    if marker == 0x08:
        return int.from_bytes(data[start:start + 4], "little", signed=False)
    if marker == 0x09:
        return int.from_bytes(data[start:start + 8], "little", signed=True)
    if marker == 0x0A:
        return int.from_bytes(data[start:start + 8], "little", signed=False)
    if marker == 0x0B:
        return struct.unpack("<d", data[start:start + 8])[0]
    if marker == 0x0C:
        length, pos = read_length(data, start)
        return data[pos:pos + length].decode("utf-8")
    if marker == 0x0F:
        length, pos = read_length(data, start + 1)
        return data[pos:pos + length].hex()
    raise ValueError("the JSON type marker 0x%02X is unknown" % marker)


def read_container(data, start, end, large, is_object):
    """An object or an array of the binary JSON of MySQL."""
    pos = start
    count, pos = read_offset(data, pos, large)
    size, pos = read_offset(data, pos, large)
    content_end = start + size
    names = []
    if is_object:
        for _ in range(count):
            offset, pos = read_offset(data, pos, large)
            length, pos = read_offset(data, pos, large)
            names.append((offset, length))
    markers = []
    offsets = []
    entries = []
    for _ in range(count):
        entries.append(pos)
        markers.append(data[pos])
        pos += 1
        offset, pos = read_offset(data, pos, large)
        offsets.append(offset)
    values = []
    for index in range(count):
        if is_inlined(markers[index], large):
            values.append(read_inlined(data, entries[index], markers[index]))
        else:
            values.append(read_value(data, markers[index], start + offsets[index], content_end))
    if not is_object:
        return values
    document = {}
    for index, (offset, length) in enumerate(names):
        name = data[start + offset:start + offset + length].decode("utf-8")
        document[name] = values[index]
    return document


def document_of(value):
    """The document of a JSON column: the base64 of the binary JSON of MySQL."""
    raw = base64.b64decode(value)
    return read_value(raw, raw[0], 1, len(raw))


found = None
seen = 0
try:
    handle = open(path, encoding="utf-8")
except OSError:
    handle = None
if handle is not None:
    for line in handle:
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except Exception:
            continue
        row = message.get("row") or {}
        if str(row.get("id")) != row_id:
            continue
        if op and str(message.get("op")) != op:
            continue
        seen += 1
        if seen != int(occurrence):
            continue
        found = row.get(column)
        break

if mode == "same":
    try:
        print("yes" if document_of(found) == json.loads(expected) else "no")
    except Exception:
        print("no")
elif found is None:
    print("")
elif mode == "text":
    print(found)
elif mode == "hex":
    print(base64.b64decode(found).hex().upper())
elif mode == "md5":
    print(hashlib.md5(base64.b64decode(found)).hexdigest())
elif mode == "doc":
    print(json.dumps(document_of(found), sort_keys=True))
PY
}

# The families of the types of the columns of the schema of a message: the header cdc.schema
# carries the type of every column of the table.
schema_families() {
  python3 - "$WORK/schemas.jsonl" <<'PY' 2>/dev/null || true
import json, sys
try:
    handle = open(sys.argv[1], encoding="utf-8")
except OSError:
    handle = None
if handle is None:
    print("")
    sys.exit(0)
for line in handle:
    line = line.strip()
    if not line:
        continue
    try:
        schema = json.loads(line)
    except Exception:
        continue
    columns = schema.get("columns") or []
    print(" ".join("%s=%s" % (c.get("name", ""), c.get("type", "")) for c in columns))
    break
PY
}

# The version of the cluster of Elasticsearch: the number of the version it reports.
es_version() {
  curl -s --max-time 10 "$1" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("version", {}).get("number", ""))
except Exception:
    print("")
' 2>/dev/null || true
}

# Waits until a cluster answers: wait_for_es <url> <timeout>
wait_for_es() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ -n "$(es_version "$1")" ] && return 0
    sleep 2
  done
  return 1
}

# Starts a cluster when the url does not answer: start_es <url> <image> <container> <port>
# <name of the variable of the caller>
#
# The variable of the caller says whether the cluster was started here: a cluster that was there
# before is not stopped at the end of the run.
start_es() {
  local url="$1" image="$2" container="$3" port="$4" started="$5"
  printf -v "$started" '%s' 0
  if [ -n "$(es_version "$url")" ]; then
    info "the cluster $url is used as it is"
    return 0
  fi
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  # The cluster refuses to start when the default of Linux is left alone.
  local map_count
  map_count=$(cat /proc/sys/vm/max_map_count 2>/dev/null || echo 0)
  if [ "$map_count" -lt 262144 ] 2>/dev/null; then
    sudo sysctl -w vm.max_map_count=262144 >/dev/null 2>&1 || true
  fi
  docker rm -f "$container" >/dev/null 2>&1 || true
  docker run -d --name "$container" \
    -p "$port:9200" \
    -e "discovery.type=single-node" \
    -e "xpack.security.enabled=false" \
    -e "xpack.security.http.ssl.enabled=false" \
    -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
    -e "cluster.name=$container" \
    "$image" >/dev/null || return 1
  wait_for_es "$url" 180 || return 1
  printf -v "$started" '%s' 1
  return 0
}

# The type of the field of a column in the mapping of the index: es_field_type <column>
es_field_type() {
  curl -s --max-time 10 "$ES_URL/$INDEX/_mapping" 2>/dev/null | python3 -c '
import json, sys
try:
    mapping = json.load(sys.stdin)
except Exception:
    mapping = {}
for body in mapping.values():
    field = body.get("mappings", {}).get("properties", {}).get(sys.argv[1], {})
    if "type" in field:
        print(field.get("type", ""))
    elif "properties" in field:
        # the cluster does not repeat the type of an object that holds the properties of its
        # members: the field is an object all the same
        print("object")
    else:
        print("")
' "$1" 2>/dev/null || true
}

# The value of a column of the document of a row: es_document_value <row id> <column>
es_document_value() {
  curl -s --max-time 10 "$ES_URL/$INDEX/_search" -H 'Content-Type: application/json' \
    -d "{\"query\":{\"term\":{\"id\":$1}}}" 2>/dev/null | python3 -c '
import json, sys
try:
    hits = json.load(sys.stdin).get("hits", {}).get("hits", [])
except Exception:
    hits = []
value = ""
if hits:
    raw = hits[0].get("_source", {}).get(sys.argv[1])
    if raw is not None:
        value = raw if isinstance(raw, str) else json.dumps(raw, sort_keys=True)
print(value)
' "$2" 2>/dev/null || true
}

# The JSON text of a document whose keys are sorted: the way the helper es_document_value
# renders the value of a document of the index.
canonical_document() {
  python3 -c '
import json, sys
try:
    print(json.dumps(json.loads(sys.stdin.read()), sort_keys=True))
except Exception:
    print("")
' 2>/dev/null || true
}

# The digest of the bytes of a base64 value: base64_digest <value>
base64_digest() {
  printf '%s' "$1" | python3 -c '
import base64, hashlib, sys
try:
    print(hashlib.md5(base64.b64decode(sys.stdin.read().strip())).hexdigest())
except Exception:
    print("")
' 2>/dev/null || true
}

# The state of a column of the document of a row: es_document_state <row id> <column>
# ("null" when the value is null, "missing" when the column is not in the document at all)
es_document_state() {
  curl -s --max-time 10 "$ES_URL/$INDEX/_search" -H 'Content-Type: application/json' \
    -d "{\"query\":{\"term\":{\"id\":$1}}}" 2>/dev/null | python3 -c '
import json, sys
try:
    hits = json.load(sys.stdin).get("hits", {}).get("hits", [])
except Exception:
    hits = []
if not hits:
    print("missing")
else:
    source = hits[0].get("_source", {})
    if sys.argv[1] not in source:
        print("missing")
    elif source[sys.argv[1]] is None:
        print("null")
    else:
        print("value")
' "$2" 2>/dev/null || true
}

# The bytes of the payload of the test: the 256 bytes of the values 0x00 to 0xFF.
PAYLOAD_HEX=$(python3 -c 'print("".join("%02X" % b for b in range(256)))')

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_JDBC" "$LIB_ES"
: > "$CHECKS"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR" "$JDBC_JAR" "$ES_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: ${jar##*/}, run './mvnw clean install -DskipTests' first" >&2; exit 1; }
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }

# The source has to write the difference of the documents of the JSON columns and not the
# documents themselves: that is what makes the partial update a real one. The setting is put
# back at the end of the run.
ROW_VALUE_OPTIONS=$(mysql_root -N -B -e "SELECT @@binlog_row_value_options;" 2>/dev/null | tr -d '\r' || true)
case "$ROW_VALUE_OPTIONS" in
  *PARTIAL_JSON*)
    info "the source writes the difference of the documents (binlog_row_value_options=$ROW_VALUE_OPTIONS)"
    ;;
  *)
    mysql_root -e "SET GLOBAL binlog_row_value_options = 'PARTIAL_JSON';" >/dev/null 2>&1 || true
    if mysql_root -N -B -e "SELECT @@binlog_row_value_options;" 2>/dev/null | tr -d '\r' | grep -q PARTIAL_JSON; then
      ROW_VALUE_OPTIONS_WAS_SET=1
      info "the source writes the difference of the documents (binlog_row_value_options was set)"
    else
      info "the source does not write the difference of the documents (the check is weaker)"
    fi
    ;;
esac
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the source
# ---------------------------------------------------------------------------
log "the source"
mysql_root -e "
  DROP DATABASE IF EXISTS $DB;
  DROP DATABASE IF EXISTS $DEST;
  CREATE DATABASE $DB;
  CREATE DATABASE $DEST;
  CREATE TABLE $DB.$TABLE (
    id INT NOT NULL PRIMARY KEY,
    doc JSON NULL,
    state ENUM('new','in progress ','done') NOT NULL DEFAULT 'new',
    flags SET('a',' b ','c') NOT NULL DEFAULT 'a',
    payload BLOB NULL,
    marker BIT(8) NOT NULL DEFAULT b'0'
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE holds a JSON, an ENUM, a SET, a BLOB and a BIT"
info "the rows are written when the capture runs, so that the capture publishes them"

# ---------------------------------------------------------------------------
# 2. the cluster of Elasticsearch
# ---------------------------------------------------------------------------
log "the cluster of Elasticsearch"
# The registry of the image: it is empty when the machine has Docker Hub (the CI), and it is the
# internal one on the machines that do not have it. The name of the image that is given as it is
# (with its registry) is used as it is.
if [ -n "$ES_REGISTRY" ]; then
  if [ "${ES_IMAGE#library/}" != "$ES_IMAGE" ]; then
    ES_IMAGE="${ES_REGISTRY%/}/${ES_IMAGE#library/}"
  elif [ "${ES_IMAGE#*/}" = "$ES_IMAGE" ]; then
    ES_IMAGE="${ES_REGISTRY%/}/$ES_IMAGE"
  fi
fi
if start_es "$ES_URL" "$ES_IMAGE" "$ES_CONTAINER" "$ES_PORT" STARTED_ES; then
  info "the cluster $ES_URL is a $(es_version "$ES_URL")"
else
  echo "the cluster of Elasticsearch did not start: the image $ES_IMAGE could not be pulled or run" >&2
  exit 1
fi
# The index of the landing of a previous run is dropped: the count of the documents has to be the
# count of this run.
curl -s -X DELETE --max-time 10 "$ES_URL/$INDEX" >/dev/null 2>&1 || true

# ---------------------------------------------------------------------------
# 3. the capture
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$CAPTURE_PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
  --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.capture.mysql.server-id="$SERVER_ID" \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  show_log "$WORK/capture.log" >&2 || true
  exit 1
fi

if wait_for_connected "$CAPTURE_PORT" 60; then
  pass "the capture is connected to the source"
else
  fail "the capture is not connected to the source" "the log of the capture is in $WORK/capture.log"
  show_log "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 4. the messages of the rows
# ---------------------------------------------------------------------------
log "the messages of the rows"
# The rows of the test are written now: the capture starts at the position of the source of that
# moment, and a row that was written before is not a part of what it publishes. The first row
# holds every value, the second one holds the zero values and the third one holds an empty
# document.
mysql_root "$DB" -e "
  INSERT INTO $TABLE (id, doc, state, flags, payload, marker) VALUES
    (1, JSON_OBJECT('name','alice','age',30,'tags',JSON_ARRAY('a','b')), 'in progress ', 'a, b ',
     UNHEX('$PAYLOAD_HEX'), b'10100101'),
    (2, NULL, 'new', 'a', NULL, b'00000000'),
    (3, JSON_OBJECT(), 'done', 'c', NULL, b'00000000');"

# The values of the source: the checks compare them with the values that are published and that
# land.
SOURCE_ROWS=$(mysql_root -N -B "$DB" -e "SELECT COUNT(*) FROM $TABLE;" | tr -d '\r')
SOURCE_STATE=$(mysql_root -N -B "$DB" -e "SELECT HEX(state) FROM $TABLE WHERE id = 1;" | tr -d '\r')
SOURCE_FLAGS=$(mysql_root -N -B "$DB" -e "SELECT HEX(flags) FROM $TABLE WHERE id = 1;" | tr -d '\r')
SOURCE_PAYLOAD=$(mysql_root -N -B "$DB" -e "SELECT MD5(payload) FROM $TABLE WHERE id = 1;" | tr -d '\r')
SOURCE_MARKER=$(mysql_root -N -B "$DB" -e "SELECT HEX(marker) FROM $TABLE WHERE id = 1;" | tr -d '\r')
SOURCE_DOC=$(mysql_root -N -B "$DB" -e "SELECT CAST(doc AS CHAR) FROM $TABLE WHERE id = 1;" | tr -d '\r')
info "the ENUM of the source is [$(mysql_root -N -B "$DB" -e "SELECT state FROM $TABLE WHERE id = 1;" | tr -d '\r')]"
info "the SET of the source is [$(mysql_root -N -B "$DB" -e "SELECT flags FROM $TABLE WHERE id = 1;" | tr -d '\r')]"

if wait_for_messages 3 60; then
  pass "the capture published the three rows of the source"
else
  fail "the capture did not publish the three rows of the source" \
       "the stream of the queue holds $(message_count) message(s)"
  show_log "$WORK/capture.log" >&2 || true
  exit 1
fi

stream_bodies > "$WORK/messages.jsonl"
stream_schemas > "$WORK/schemas.jsonl"

# The schema of the message carries the family of every column: the JSON, the ENUM, the SET, the
# BLOB and the BIT.
FAMILIES=$(schema_families)
case "$FAMILIES" in
  *"doc=JSON"*"state=ENUM"*"flags=SET"*"payload=BLOB"*"marker=BIT"*)
    pass "the schema of the message carries the family of every column ($FAMILIES)"
    ;;
  *)
    fail "the schema of the message does not carry the family of every column" \
         "the schema is [$FAMILIES]"
    ;;
esac

# The document of the row 1 is published as the document of the source: the value of the message
# is the base64 of the binary JSON of MySQL, and the script decodes it and compares the documents.
PUBLISHED_DOC=$(message 1 0 1 doc:doc)
if [ "$(message 1 0 1 same:doc "$SOURCE_DOC")" = "yes" ]; then
  pass "the capture publishes the document of the source ($PUBLISHED_DOC)"
else
  fail "the capture does not publish the document of the source" \
       "the source holds [$SOURCE_DOC], the message holds [$PUBLISHED_DOC]"
fi

# The ENUM of the row 1 keeps its label, the spaces of the label included.
PUBLISHED_STATE=$(message 1 0 1 text:state)
if [ -n "$PUBLISHED_STATE" ] \
   && [ "$(printf '%s' "$PUBLISHED_STATE" | od -An -tx1 | tr -d ' \n' | tr 'a-f' 'A-F')" = "$SOURCE_STATE" ]; then
  pass "the capture publishes the label of the ENUM as it is [$PUBLISHED_STATE]"
else
  fail "the capture does not publish the label of the ENUM" \
       "the source holds [$SOURCE_STATE], the message holds [$PUBLISHED_STATE]"
fi

# The SET of the row 1 keeps its labels, the spaces of the labels included.
PUBLISHED_FLAGS=$(message 1 0 1 text:flags)
if [ -n "$PUBLISHED_FLAGS" ] \
   && [ "$(printf '%s' "$PUBLISHED_FLAGS" | od -An -tx1 | tr -d ' \n' | tr 'a-f' 'A-F')" = "$SOURCE_FLAGS" ]; then
  pass "the capture publishes the labels of the SET as they are [$PUBLISHED_FLAGS]"
else
  fail "the capture does not publish the labels of the SET" \
       "the source holds [$SOURCE_FLAGS], the message holds [$PUBLISHED_FLAGS]"
fi

# The BLOB of the row 1 is published byte for byte.
PUBLISHED_PAYLOAD=$(message 1 0 1 md5:payload)
if [ -n "$PUBLISHED_PAYLOAD" ] && [ "$PUBLISHED_PAYLOAD" = "$SOURCE_PAYLOAD" ]; then
  pass "the capture publishes the bytes of the BLOB as they are (the digest is $PUBLISHED_PAYLOAD)"
else
  fail "the capture does not publish the bytes of the BLOB" \
       "the digest of the source is $SOURCE_PAYLOAD, the digest of the message is ${PUBLISHED_PAYLOAD:-nothing}"
fi

# The BIT of the row 1 is published byte for byte: the bytes are the ones of the source, in the
# big endian order.
PUBLISHED_MARKER=$(message 1 0 1 hex:marker)
if [ -n "$PUBLISHED_MARKER" ] && [ "$PUBLISHED_MARKER" = "$SOURCE_MARKER" ]; then
  pass "the capture publishes the bytes of the BIT as they are ($PUBLISHED_MARKER)"
else
  fail "the capture does not publish the bytes of the BIT" \
       "the source holds [$SOURCE_MARKER], the message holds [${PUBLISHED_MARKER:-nothing}]"
fi

# The zero values of the row 2: the document is null, the payload is null and the BIT is zero.
ZERO_DOC=$(message 2 0 1 text:doc)
ZERO_PAYLOAD=$(message 2 0 1 text:payload)
ZERO_MARKER=$(message 2 0 1 hex:marker)
if [ -z "$ZERO_DOC" ] && [ -z "$ZERO_PAYLOAD" ] && [ "$ZERO_MARKER" = "00" ]; then
  pass "the capture publishes the zero values of the row 2 (a null document, a null payload, a zero BIT)"
else
  fail "the capture does not publish the zero values of the row 2" \
       "the document is [$ZERO_DOC], the payload is [$ZERO_PAYLOAD], the BIT is [$ZERO_MARKER]"
fi

# The empty document of the row 3 is published as an empty document.
EMPTY_DOC=$(message 3 0 1 doc:doc)
if [ "$EMPTY_DOC" = "{}" ]; then
  pass "the capture publishes the empty document of the row 3"
else
  fail "the capture does not publish the empty document of the row 3" \
       "the message holds [${EMPTY_DOC:-nothing}]"
fi

# ---------------------------------------------------------------------------
# 5. the partial update of a document
# ---------------------------------------------------------------------------
log "the partial update of the document"
# The source runs with binlog_row_value_options=PARTIAL_JSON (MySQL 8.0.21 and newer): the
# server writes the difference between the documents and not the document itself. The capture
# applies the difference to the image before the change, so the row is published with the whole
# document of the source.
mysql_root "$DB" -e "UPDATE $TABLE SET doc = JSON_SET(doc, '\$.age', 31) WHERE id = 1;"

if wait_for_messages 4 60; then
  pass "the capture published the partial update of the document"
else
  fail "the capture did not publish the partial update of the document" \
       "the stream of the queue holds $(message_count) message(s)"
  show_log "$WORK/capture.log" >&2 || true
  exit 1
fi

stream_bodies > "$WORK/messages.jsonl"
SET_DOC=$(message 1 2 1 doc:doc)
SOURCE_SET_DOC=$(mysql_root -N -B "$DB" -e "SELECT CAST(doc AS CHAR) FROM $TABLE WHERE id = 1;" | tr -d '\r')
if [ "$(message 1 2 1 same:doc "$SOURCE_SET_DOC")" = "yes" ]; then
  pass "the partial update is published as the whole document ($SET_DOC)"
else
  fail "the partial update is not published as the whole document" \
       "the source holds [$SOURCE_SET_DOC], the message holds [$SET_DOC]"
fi

# The document of the message holds the member that did not change too: the name of the document
# is still there.
case "$SET_DOC" in
  *'"alice"'*)
    pass "the document of the partial update holds the members that did not change"
    ;;
  *)
    fail "the document of the partial update does not hold the members that did not change" \
         "the message holds [$SET_DOC]"
    ;;
esac

# The second partial update replaces a member: the document is published whole again.
mysql_root "$DB" -e "UPDATE $TABLE SET doc = JSON_REPLACE(doc, '\$.name', 'bob') WHERE id = 1;"

if wait_for_messages 5 60; then
  pass "the capture published the second partial update of the document"
else
  fail "the capture did not publish the second partial update of the document" \
       "the stream of the queue holds $(message_count) message(s)"
  show_log "$WORK/capture.log" >&2 || true
  exit 1
fi

stream_bodies > "$WORK/messages.jsonl"
REPLACE_DOC=$(message 1 2 2 doc:doc)
SOURCE_REPLACE_DOC=$(mysql_root -N -B "$DB" -e "SELECT CAST(doc AS CHAR) FROM $TABLE WHERE id = 1;" | tr -d '\r')
# The document of the source, as the index of Elasticsearch holds it: the JSON text whose keys
# are sorted.
SOURCE_DOCUMENT=$(printf '%s' "$SOURCE_REPLACE_DOC" | canonical_document)
if [ "$(message 1 2 2 same:doc "$SOURCE_REPLACE_DOC")" = "yes" ]; then
  pass "the second partial update is published as the whole document ($REPLACE_DOC)"
else
  fail "the second partial update is not published as the whole document" \
       "the source holds [$SOURCE_REPLACE_DOC], the message holds [$REPLACE_DOC]"
fi

# The document of the second update holds the member that was replaced, and the member that was
# replaced is gone.
case "$REPLACE_DOC" in
  *'"bob"'*)
    pass "the document of the second partial update holds the member that was replaced"
    ;;
  *)
    fail "the document of the second partial update does not hold the member that was replaced" \
         "the message holds [$REPLACE_DOC]"
    ;;
esac
case "$REPLACE_DOC" in
  *'"alice"'*)
    fail "the document of the second partial update still holds the member that was replaced" \
         "the message holds [$REPLACE_DOC]"
    ;;
  *)
    pass "the document of the second partial update holds no member that was replaced"
    ;;
esac

# ---------------------------------------------------------------------------
# 6. the landings
# ---------------------------------------------------------------------------
log "the landings"
# The two landings consume every message that the capture published: the three inserts of the
# rows and the two partial updates of the document. The document of a row therefore lands as
# the document of the source, after the updates.
info "the two landings consume the five messages that the capture published"

cp "$MQ_JAR" "$LIB_JDBC/"
cp "$JDBC_JAR" "$LIB_JDBC/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_JDBC" "$SINK_LAUNCHER" \
  --server.port="$SINK_JDBC_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.group-id=cdc-types-e2e-jdbc \
  --cdc.sink.mq.topic-pattern="^flink\\..*" \
  --cdc.sink.sink.type=jdbc \
  "--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC" \
  --cdc.sink.sink.options.username="$MYSQL_ROOT_USER" \
  --cdc.sink.sink.options.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.sink.sink.options.schema="$DEST" \
  --cdc.sink.sink.options.apply-ddl=true \
  > "$WORK/sink-jdbc.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$SINK_JDBC_PORT" 90; then
  pass "the JDBC landing is ready"
else
  fail "the JDBC landing is not ready" "the log of the landing is in $WORK/sink-jdbc.log"
  show_log "$WORK/sink-jdbc.log" >&2 || true
  exit 1
fi

cp "$MQ_JAR" "$LIB_ES/"
cp "$ES_JAR" "$LIB_ES/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_ES" "$SINK_LAUNCHER" \
  --server.port="$SINK_ES_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.group-id=cdc-types-e2e-es \
  --cdc.sink.mq.topic-pattern="^flink\\..*" \
  --cdc.sink.sink.type=es \
  --cdc.sink.sink.options.hosts="$ES_URL" \
  --cdc.sink.sink.options.index-pattern="{db}.{table}" \
  > "$WORK/sink-es.log" 2>&1 &
PIDS+=($!)

if wait_for_ready "$SINK_ES_PORT" 90; then
  pass "the Elasticsearch landing is ready"
else
  fail "the Elasticsearch landing is not ready" "the log of the landing is in $WORK/sink-es.log"
  show_log "$WORK/sink-es.log" >&2 || true
  exit 1
fi

# The row of the landing of MySQL is waited for: wait_for_mysql_row <timeout> <sql>
LAST_VALUE=""
wait_for_mysql_row() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    LAST_VALUE=$(mysql_root -N -B "$DEST" -e "$2" 2>/dev/null | tr -d '\r' || true)
    [ -n "$LAST_VALUE" ] && return 0
    sleep 1
  done
  return 1
}

# The number of the rows of the destination that hold the document of their row of the source:
# json_matching_documents
#
# The two databases are on the same server, so the comparison is a cross-database one, with the
# functions of MySQL itself: JSON_CONTAINS in both directions is the equality of two documents
# (the spaces that CAST(doc AS CHAR) adds are not a difference). A document that is null on one
# side and not on the other is not equal, a document that is null on both sides is.
json_matching_documents() {
  mysql_root -N -B -e "
    SELECT COUNT(*) FROM $DB.$TABLE s JOIN $DEST.$TABLE d ON d.id = s.id
     WHERE IF(s.doc IS NULL AND d.doc IS NULL, 1,
           IF(s.doc IS NULL OR d.doc IS NULL, 0,
              IF(JSON_CONTAINS(s.doc, d.doc) AND JSON_CONTAINS(d.doc, s.doc), 1, 0))) = 1;" 2>/dev/null | tr -d '\r' || true
}

# The documents of the rows of the destination: the detail of a check that failed.
dest_documents() {
  mysql_root -N -B "$DEST" -e "
    SELECT GROUP_CONCAT(CONCAT(id, '=', IF(doc IS NULL, 'null', CAST(doc AS CHAR)) ORDER BY id SEPARATOR ' ')
      FROM $TABLE;" 2>/dev/null | tr -d '\r' || true
}

# The documents of the rows of the destination are waited for: wait_for_documents <timeout> <the
# number of the rows of the source>
wait_for_documents() {
  local deadline=$(( $(date +%s) + $1 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ -n "$2" ] && [ "$(json_matching_documents)" = "$2" ] && return 0
    sleep 1
  done
  return 1
}

# The types of the columns of the destination are the ones of the source: a JSON column, two
# texts and two binary columns.
if wait_for_mysql_row 90 "SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = '$DEST' AND TABLE_NAME = '$TABLE';" \
   && [ "$LAST_VALUE" = "6" ]; then
  DEST_TYPES=$(mysql_root -N -B -e "
    SELECT GROUP_CONCAT(CONCAT(COLUMN_NAME, '=', DATA_TYPE) ORDER BY ORDINAL_POSITION SEPARATOR ' ')
      FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = '$DEST' AND TABLE_NAME = '$TABLE';" 2>/dev/null | tr -d '\r' || true)
  case "$DEST_TYPES" in
    *"doc=json"*"state=text"*"flags=text"*"payload=blob"*"marker=blob"*)
      pass "the columns of the destination keep the types of the source ($DEST_TYPES)"
      ;;
    *)
      fail "the columns of the destination do not keep the types of the source" \
           "the columns are [$DEST_TYPES]"
      ;;
  esac
else
  fail "the destination of MySQL does not hold the table of the test" \
       "the table holds ${LAST_VALUE:-nothing} column(s)"
fi

# The row 1 of the destination is waited for.
if wait_for_mysql_row 90 "SELECT id FROM $TABLE WHERE id = 1;"; then
  # The ENUM and the SET of the row 1 of the destination are the ones of the source.
  DEST_STATE=$(mysql_root -N -B "$DEST" -e "SELECT HEX(state) FROM $TABLE WHERE id = 1;" 2>/dev/null | tr -d '\r' || true)
  DEST_FLAGS=$(mysql_root -N -B "$DEST" -e "SELECT HEX(flags) FROM $TABLE WHERE id = 1;" 2>/dev/null | tr -d '\r' || true)
  if [ -n "$DEST_STATE" ] && [ "$DEST_STATE" = "$SOURCE_STATE" ]; then
    pass "the JDBC landing holds the label of the ENUM as it is"
  else
    fail "the JDBC landing does not hold the label of the ENUM" \
         "the source holds [$SOURCE_STATE], the destination holds [${DEST_STATE:-nothing}]"
  fi
  if [ -n "$DEST_FLAGS" ] && [ "$DEST_FLAGS" = "$SOURCE_FLAGS" ]; then
    pass "the JDBC landing holds the labels of the SET as they are"
  else
    fail "the JDBC landing does not hold the labels of the SET" \
         "the source holds [$SOURCE_FLAGS], the destination holds [${DEST_FLAGS:-nothing}]"
  fi
  # The document of every row of the destination is the document of the row of the source: the
  # comparison is a cross-database one, with the functions of MySQL itself (a document that is
  # missing or null is not a document).
  if wait_for_documents 90 "$SOURCE_ROWS"; then
    pass "the JDBC landing holds the document of the source (the $SOURCE_ROWS rows of the test)"
  else
    fail "the JDBC landing does not hold the document of the source" \
         "the destination holds [$(dest_documents)]"
  fi
  # The BLOB and the BIT of the row 1 of the destination are the ones of the source, byte for byte.
  DEST_PAYLOAD=$(mysql_root -N -B "$DEST" -e "SELECT MD5(payload) FROM $TABLE WHERE id = 1;" 2>/dev/null | tr -d '\r' || true)
  DEST_MARKER=$(mysql_root -N -B "$DEST" -e "SELECT HEX(marker) FROM $TABLE WHERE id = 1;" 2>/dev/null | tr -d '\r' || true)
  if [ -n "$DEST_PAYLOAD" ] && [ "$DEST_PAYLOAD" = "$SOURCE_PAYLOAD" ]; then
    pass "the JDBC landing holds the bytes of the BLOB as they are (the digest is $DEST_PAYLOAD)"
  else
    fail "the JDBC landing does not hold the bytes of the BLOB" \
         "the digest of the source is $SOURCE_PAYLOAD, the digest of the destination is ${DEST_PAYLOAD:-nothing}"
  fi
  if [ -n "$DEST_MARKER" ] && [ "$DEST_MARKER" = "$SOURCE_MARKER" ]; then
    pass "the JDBC landing holds the bytes of the BIT as they are ($DEST_MARKER)"
  else
    fail "the JDBC landing does not hold the bytes of the BIT" \
         "the source holds [$SOURCE_MARKER], the destination holds [${DEST_MARKER:-nothing}]"
  fi
  # The zero values of the row 2 of the destination.
  DEST_ZERO=$(mysql_root -N -B "$DEST" -e "
    SELECT CONCAT(IF(doc IS NULL, 'null', 'not null'), '/',
                  IF(payload IS NULL, 'null', 'not null'), '/', HEX(marker))
      FROM $TABLE WHERE id = 2;" 2>/dev/null | tr -d '\r' || true)
  if [ "$DEST_ZERO" = "null/null/00" ]; then
    pass "the JDBC landing holds the zero values of the row 2 (a null document, a null payload, a zero BIT)"
  else
    fail "the JDBC landing does not hold the zero values of the row 2" \
         "the destination holds [${DEST_ZERO:-nothing}]"
  fi
  # The document of the row 3 of the destination is the empty document.
  DEST_EMPTY_DOC=$(mysql_root -N -B "$DEST" -e \
    "SELECT IF(doc IS NULL, 'null', CAST(doc AS CHAR)) FROM $TABLE WHERE id = 3;" 2>/dev/null | tr -d '\r' || true)
  if [ "$DEST_EMPTY_DOC" = "{}" ]; then
    pass "the JDBC landing holds the empty document of the row 3"
  else
    fail "the JDBC landing does not hold the empty document of the row 3" \
         "the destination holds [${DEST_EMPTY_DOC:-nothing}]"
  fi
else
  fail "the JDBC landing does not hold the row 1 of the test" "the destination holds no row 1"
fi

# The mapping of the index keeps the types of the source: the JSON is an object, the ENUM and the
# SET are keywords and the BLOB and the BIT are binary fields.
ES_DOC_TYPE=""
ES_STATE_TYPE=""
ES_FLAGS_TYPE=""
ES_PAYLOAD_TYPE=""
ES_MARKER_TYPE=""
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  ES_DOC_TYPE=$(es_field_type doc)
  ES_STATE_TYPE=$(es_field_type state)
  ES_FLAGS_TYPE=$(es_field_type flags)
  ES_PAYLOAD_TYPE=$(es_field_type payload)
  ES_MARKER_TYPE=$(es_field_type marker)
  [ -n "$ES_DOC_TYPE" ] && break
  sleep 1
done
if [ "$ES_DOC_TYPE" = "object" ] && [ "$ES_STATE_TYPE" = "keyword" ] && [ "$ES_FLAGS_TYPE" = "keyword" ] \
   && [ "$ES_PAYLOAD_TYPE" = "binary" ] && [ "$ES_MARKER_TYPE" = "binary" ]; then
  pass "the mapping of the index keeps the types of the source (doc=object, state=keyword, flags=keyword, payload=binary, marker=binary)"
else
  fail "the mapping of the index does not keep the types of the source" \
       "the mapping is [doc=$ES_DOC_TYPE, state=$ES_STATE_TYPE, flags=$ES_FLAGS_TYPE, payload=$ES_PAYLOAD_TYPE, marker=$ES_MARKER_TYPE]"
fi

# The document of the row 1 holds the values of the source.
ES_STATE=""
ES_FLAGS=""
ES_PAYLOAD=""
ES_MARKER=""
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  ES_STATE=$(es_document_value 1 state)
  ES_FLAGS=$(es_document_value 1 flags)
  ES_PAYLOAD=$(es_document_value 1 payload)
  ES_MARKER=$(es_document_value 1 marker)
  [ -n "$ES_STATE" ] && [ -n "$ES_PAYLOAD" ] && break
  sleep 1
done
if [ -n "$ES_STATE" ] && [ "$(printf '%s' "$ES_STATE" | od -An -tx1 | tr -d ' \n' | tr 'a-f' 'A-F')" = "$SOURCE_STATE" ]; then
  pass "the Elasticsearch landing holds the label of the ENUM as it is [$ES_STATE]"
else
  fail "the Elasticsearch landing does not hold the label of the ENUM" \
       "the source holds [$SOURCE_STATE], the document holds [${ES_STATE:-nothing}]"
fi
if [ -n "$ES_FLAGS" ] && [ "$(printf '%s' "$ES_FLAGS" | od -An -tx1 | tr -d ' \n' | tr 'a-f' 'A-F')" = "$SOURCE_FLAGS" ]; then
  pass "the Elasticsearch landing holds the labels of the SET as they are [$ES_FLAGS]"
else
  fail "the Elasticsearch landing does not hold the labels of the SET" \
       "the source holds [$SOURCE_FLAGS], the document holds [${ES_FLAGS:-nothing}]"
fi
if [ -n "$ES_PAYLOAD" ] && [ "$(base64_digest "$ES_PAYLOAD")" = "$SOURCE_PAYLOAD" ]; then
  pass "the Elasticsearch landing holds the bytes of the BLOB as they are"
else
  fail "the Elasticsearch landing does not hold the bytes of the BLOB" \
       "the digest of the source is $SOURCE_PAYLOAD, the digest of the document is ${ES_PAYLOAD:-nothing}"
fi
# The document of the row 1 of the index is the document of the source, after the two partial
# updates: the value of the document is an object, not a text.
ES_DOC=""
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  ES_DOC=$(es_document_value 1 doc)
  [ "$ES_DOC" = "$SOURCE_DOCUMENT" ] && break
  sleep 1
done
if [ -n "$SOURCE_DOCUMENT" ] && [ "$ES_DOC" = "$SOURCE_DOCUMENT" ]; then
  pass "the Elasticsearch landing holds the document of the source ($ES_DOC)"
else
  fail "the Elasticsearch landing does not hold the document of the source" \
       "the source holds [$SOURCE_DOCUMENT], the document holds [${ES_DOC:-nothing}]"
fi
# The document of the row 2 of the index is null: the row has to land first.
ES_DOC_2=""
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  ES_DOC_2=$(es_document_state 2 doc)
  [ "$ES_DOC_2" = "null" ] && break
  sleep 1
done
if [ "$ES_DOC_2" = "null" ]; then
  pass "the Elasticsearch landing holds the null document of the row 2"
else
  fail "the Elasticsearch landing does not hold the null document of the row 2" \
       "the state of the document is [$ES_DOC_2]"
fi
# The document of the row 3 of the index is the empty document.
ES_DOC_3=""
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  ES_DOC_3=$(es_document_value 3 doc)
  [ "$ES_DOC_3" = "{}" ] && break
  sleep 1
done
if [ "$ES_DOC_3" = "{}" ]; then
  pass "the Elasticsearch landing holds the empty document of the row 3"
else
  fail "the Elasticsearch landing does not hold the empty document of the row 3" \
       "the document holds [${ES_DOC_3:-nothing}]"
fi
if [ -n "$ES_MARKER" ] && [ "$(printf '%s' "$ES_MARKER" | base64 -d 2>/dev/null | od -An -tx1 | tr -d ' \n' | tr 'a-f' 'A-F')" = "$SOURCE_MARKER" ]; then
  pass "the Elasticsearch landing holds the bytes of the BIT as they are"
else
  fail "the Elasticsearch landing does not hold the bytes of the BIT" \
       "the source holds [$SOURCE_MARKER], the document holds [${ES_MARKER:-nothing}]"
fi

# The two landings hold no poison and no dead letter.
for port in "$SINK_JDBC_PORT" "$SINK_ES_PORT"; do
  POISONED=$(json_get "localhost:$port/status" counters.poisoned)
  DEAD=$(json_get "localhost:$port/status" counters.deadLetterFailures)
  if [ "${POISONED:-0}" = "0" ] && [ "${DEAD:-0}" = "0" ]; then
    pass "the landing on the port $port holds no poison and no dead letter"
  else
    fail "the landing on the port $port holds a poison or a dead letter" \
         "the poisoned messages are ${POISONED:-unknown}, the dead letters are ${DEAD:-unknown}"
  fi
done

# ---------------------------------------------------------------------------
# 7. the report
# ---------------------------------------------------------------------------
log "the report"

# The state of the processes: it goes into the report. The marker of the log of the landing is
# removed from it: the parsers of the other scripts count it, and it is not a part of the state
# of a process.
save_status() {
  { curl -s --max-time 3 "localhost:$1/status" 2>/dev/null || true; } \
    | sed 's/\[SINK\] //g' | sed "s|$ROOT|.|g" > "$2"
}
save_status "$CAPTURE_PORT" "$WORK/capture-status.json"
save_status "$SINK_JDBC_PORT" "$WORK/sink-jdbc-status.json"
save_status "$SINK_ES_PORT" "$WORK/sink-es-status.json"

# The rows of the source and of the destination: they go into the report.
mysql_root -N -B "$DB" -e "
  SELECT CONCAT('source  ', id, ' ', IFNULL(CAST(doc AS CHAR), 'null'), ' ',
                IFNULL(HEX(state), 'null'), ' ', IFNULL(HEX(flags), 'null'),
                ' ', IFNULL(MD5(payload), 'null'), ' ', HEX(CAST(marker AS BINARY)))
    FROM $TABLE ORDER BY id;" > "$WORK/source.txt" 2>/dev/null || true
mysql_root -N -B "$DEST" -e "
  SELECT CONCAT('landing ', id, ' ', IFNULL(CAST(doc AS CHAR), 'null'), ' ',
                IFNULL(HEX(state), 'null'), ' ', IFNULL(HEX(flags), 'null'),
                ' ', IFNULL(MD5(payload), 'null'), ' ', IFNULL(HEX(marker), 'null'))
    FROM $TABLE ORDER BY id;" > "$WORK/landing.txt" 2>/dev/null || true

render_report() {
  local report="$WORK/report.md"
  {
    echo "# The types of a row: the JSON, the ENUM, the SET, the BLOB and the BIT"
    echo
    echo "The capture publishes the values of the columns as they are, and the two landings keep"
    echo "them: a label that loses its space, a byte that is mangled or a document that is"
    echo "truncated is a value that nobody can trust any more."
    echo
    echo "- the source: \`$MYSQL_HOST:$MYSQL_PORT\`, the database \`$DB\`, the table \`$TABLE\`"
    echo "- the queue: \`$REDIS_HOST:$REDIS_PORT\`, the prefix \`$REDIS_PREFIX\`"
    echo "- the landing of MySQL: the database \`$DEST\`, the table \`$TABLE\`"
    echo "- the landing of Elasticsearch: the index \`$INDEX\`"
    echo
    echo "## The checks"
    echo
    echo "| the check | the result | the detail |"
    echo "| --- | --- | --- |"
    local status message detail
    while IFS=$'\t' read -r status message detail || [ -n "$status" ]; do
      [ -n "$status" ] || continue
      detail=${detail//|/\\|}
      message=${message//|/\\|}
      echo "| $message | $status | $detail |"
    done < "$CHECKS"
    echo
    echo "## The values that the capture published"
    echo
    echo "| the value | the source | the message |"
    echo "| --- | --- | --- |"
    echo "| the document of the row 1 | $SOURCE_DOC | $PUBLISHED_DOC |"
    echo "| the ENUM of the row 1 | $SOURCE_STATE | $PUBLISHED_STATE |"
    echo "| the SET of the row 1 | $SOURCE_FLAGS | $PUBLISHED_FLAGS |"
    echo "| the BLOB of the row 1 (the digest) | $SOURCE_PAYLOAD | $PUBLISHED_PAYLOAD |"
    echo "| the BIT of the row 1 | $SOURCE_MARKER | $PUBLISHED_MARKER |"
    echo
    echo "## The document of the JSON column"
    echo
    echo "The capture publishes the base64 of the **binary JSON** of MySQL (the contract of the"
    echo "capture) and the destinations decode it: the landing of MySQL writes the document of the"
    echo "source in its JSON column, and the index of Elasticsearch holds it as an object. The two"
    echo "landings consume every message that the capture published, so the document that lands is"
    echo "the document of the source after the partial updates."
    echo
    echo "## The rows"
    echo
    echo '```'
    cat "$WORK/source.txt" "$WORK/landing.txt" 2>/dev/null || true
    echo '```'
    echo
    echo "## The state of the processes"
    echo
    echo "### The capture"
    echo
    echo '```json'
    cat "$WORK/capture-status.json" 2>/dev/null || true
    echo '```'
    echo
    echo "### The JDBC landing"
    echo
    echo '```json'
    cat "$WORK/sink-jdbc-status.json" 2>/dev/null || true
    echo '```'
    echo
    echo "### The Elasticsearch landing"
    echo
    echo '```json'
    cat "$WORK/sink-es-status.json" 2>/dev/null || true
    echo '```'
  } > "$report" 2>/dev/null || true
  # The paths of this machine are not printed.
  sed -i "s|$ROOT|.|g" "$report" 2>/dev/null || true
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    cat "$report" >> "$GITHUB_STEP_SUMMARY" 2>/dev/null || true
  fi
}
render_report
info "the report is in $WORK/report.md"

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the types passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the types FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
