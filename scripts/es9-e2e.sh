#!/usr/bin/env bash
#
# The end-to-end verification of the Elasticsearch landing against the version 9 of
# Elasticsearch.
#
#   ./scripts/es9-e2e.sh
#
# The landing of Elasticsearch speaks the protocol of the 8.19 of the client, and the clusters of
# the 9 are the ones that the deployments will use: the two have to behave the same way, and the
# differences between them have to be known, not discovered in a production.
#
# What it verifies:
#   1. the landing writes into a cluster of the 9: the client of the repository talks to it;
#   2. the identifier of a document is the same on the 8 and on the 9: the key of the message is
#      the identity of the row, and it does not depend on the version of the cluster;
#   3. the mapping of an index is the same on the 8 and on the 9: the type of every field and the
#      scaling factor of the decimals are the ones the landing derives from the schema of the
#      source;
#   4. the precision of the numbers is the same on the 8 and on the 9: a decimal is not rounded
#      and a big integer that is not signed keeps every one of its digits;
#   5. an update lands on the document of the row and not on a document of its own: the count of
#      the documents does not grow.
#
# The script starts the two clusters when there are none (the ones of the 8 and the ones of the
# 9), and it uses the ones that are there when they answer.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# built capture and sink jars, the built cdc-sink-es and cdc-mq-redis jars, the mysql client,
# curl and python3. Docker is needed when there is no cluster to use.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-es9-e2e)
#   ES8_URL, ES8_IMAGE, ES8_PORT, ES8_CONTAINER    the cluster of the 8
#                                   (default http://127.0.0.1:9200, library/elasticsearch:8.15.5)
#   ES9_URL, ES9_IMAGE, ES9_PORT, ES9_CONTAINER    the cluster of the 9
#                                   (default http://127.0.0.1:9201, library/elasticsearch:9.5.7)
#   CAPTURE_PORT                   the port of the capture (default 8140)
#   SINK8_PORT, SINK9_PORT         the ports of the two landings (default 8141 and 8142)
#   DB                             the database of the source (default esdemo)
#   TABLE                          the table of the source (default tes9)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
ES_JAR="$ROOT/cdc-sink-es/target/cdc-sink-es.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-es9-e2e}
# The add-on jars: one directory per landing, so that the classpath of a sink holds one landing
# only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_ES8="$WORK/lib-es8"
LIB_ES9="$WORK/lib-es9"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-es9-e2e}

# The two clusters: the one of the 8 and the one of the 9.
ES8_URL=${ES8_URL:-http://127.0.0.1:9200}
ES8_IMAGE=${ES8_IMAGE:-library/elasticsearch:8.15.5}
ES8_PORT=${ES8_PORT:-9200}
ES8_CONTAINER=${ES8_CONTAINER:-cdc-es9-es8}
ES9_URL=${ES9_URL:-http://127.0.0.1:9201}
ES9_IMAGE=${ES9_IMAGE:-library/elasticsearch:9.5.7}
ES9_PORT=${ES9_PORT:-9201}
ES9_CONTAINER=${ES9_CONTAINER:-cdc-es9-es9}
STARTED_ES8=0
STARTED_ES9=0

CAPTURE_PORT=${CAPTURE_PORT:-8140}
SINK8_PORT=${SINK8_PORT:-8141}
SINK9_PORT=${SINK9_PORT:-8142}

DB=${DB:-esdemo}
TABLE=${TABLE:-tes9}
# The index of the landing: the name of the database and of the table of the source.
INDEX=${INDEX:-$DB.$TABLE}

# The values of the test:
#   the decimal is a value that the scaled float of the landing carries without a loss: the
#   cluster multiplies it by the scaling factor of its scale and divides it back, and the number
#   that comes back is the number that was written;
#   the big integer is the biggest one that a 64 bit integer that is not signed carries.
DECIMAL_VALUE=${DECIMAL_VALUE:-1234.5678}
UNSIGNED_VALUE=${UNSIGNED_VALUE:-18446744073709551615}

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; FAILED=1; }

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  [ "${STARTED_ES8:-0}" = "1" ] && docker rm -f "$ES8_CONTAINER" >/dev/null 2>&1 || true
  [ "${STARTED_ES9:-0}" = "1" ] && docker rm -f "$ES9_CONTAINER" >/dev/null 2>&1 || true
  return 0
}
trap cleanup EXIT

mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# ---------------------------------------------------------------------------
# the helpers of the clusters
# ---------------------------------------------------------------------------

# The version of a cluster: the number of the version it reports.
es_version() {
  curl -s --max-time 10 "$1" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("version", {}).get("number", ""))
except Exception:
    print("")
'
}

# The mapping of an index, in a shape that does not depend on the order of the fields: the type
# of every field and the scaling factor of the decimals.
es_mapping() {
  curl -s --max-time 10 "$1/$INDEX/_mapping" 2>/dev/null | python3 -c '
import json, sys
try:
    mapping = json.load(sys.stdin)
except Exception:
    mapping = {}
properties = {}
for body in mapping.values():
    found = body.get("mappings", {}).get("properties", {})
    if found:
        properties = found
        break
out = []
for name in sorted(properties):
    field = properties[name]
    factor = field.get("scaling_factor")
    # The factor is a number: it is rendered as a float, so that the two clusters give the same
    # text whatever the way they write it (10000 and 10000.0 are the same number).
    rendered = "" if factor is None else repr(float(factor))
    out.append("%s=%s/%s" % (name, field.get("type", ""), rendered))
print(" ".join(out))
'
}

# The documents of an index: the identifier and the source of every one of them.
es_documents() {
  curl -s --max-time 10 "$1/$INDEX/_search?size=100" -H 'Content-Type: application/json' \
    -d '{"query":{"match_all":{}}}' 2>/dev/null | python3 -c '
import json, sys
try:
    hits = json.load(sys.stdin).get("hits", {}).get("hits", [])
except Exception:
    hits = []
for hit in hits:
    source = hit.get("_source", {})
    source.pop("__cdc", None)
    print("%s\t%s" % (hit.get("_id", ""), json.dumps(source, sort_keys=True)))
'
}

# The number of the documents of an index.
es_count() {
  curl -s --max-time 10 "$1/$INDEX/_count" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("count", 0))
except Exception:
    print(0)
'
}

# Waits until the answer of an endpoint of a process is 200: wait_for_ready <port> <timeout>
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

# Waits until a cluster answers: wait_for_es <url> <timeout>
wait_for_es() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ -n "$(es_version "$1")" ]; then
      return 0
    fi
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

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
log "the preconditions"
rm -rf "$WORK"
mkdir -p "$LIB_CAPTURE" "$LIB_ES8" "$LIB_ES9"
for jar in "$CAPTURE_JAR" "$SINK_JAR" "$MQ_JAR" "$ES_JAR"; do
  [ -f "$jar" ] || { echo "the jar is missing: $jar, run './mvnw clean install' first" >&2; exit 1; }
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null 2>&1 \
  || { echo "the source is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }
info "the preconditions are met"

# ---------------------------------------------------------------------------
# 1. the two clusters
# ---------------------------------------------------------------------------
log "the two clusters of Elasticsearch"
if start_es "$ES8_URL" "$ES8_IMAGE" "$ES8_CONTAINER" "$ES8_PORT" STARTED_ES8; then
  :
else
  echo "the cluster of the 8 did not start: the image $ES8_IMAGE could not be pulled or run" >&2
  exit 1
fi
if start_es "$ES9_URL" "$ES9_IMAGE" "$ES9_CONTAINER" "$ES9_PORT" STARTED_ES9; then
  :
else
  echo "the cluster of the 9 did not start: the image $ES9_IMAGE could not be pulled or run" >&2
  exit 1
fi

VERSION8=$(es_version "$ES8_URL")
VERSION9=$(es_version "$ES9_URL")
info "the cluster of the 8 is a $VERSION8, the cluster of the 9 is a $VERSION9"

case "$VERSION8" in
  8.*) pass "the cluster of the 8 answers (the version $VERSION8)" ;;
  *)   fail "the cluster of the 8 does not answer a version of the 8" \
             "the version is ${VERSION8:-unknown}" ;;
esac
case "$VERSION9" in
  9.*) pass "the cluster of the 9 answers (the version $VERSION9)" ;;
  *)   fail "the cluster of the 9 does not answer a version of the 9" \
             "the version is ${VERSION9:-unknown}" ;;
esac

# The index of the test is dropped: the count of the documents has to be the count of the run.
for url in "$ES8_URL" "$ES9_URL"; do
  curl -s -X DELETE --max-time 10 "$url/$INDEX" >/dev/null 2>&1 || true
done

# ---------------------------------------------------------------------------
# 2. the source
# ---------------------------------------------------------------------------
log "the source"
mysql_root -e "
  DROP DATABASE IF EXISTS $DB;
  CREATE DATABASE $DB;
  CREATE TABLE $DB.$TABLE (
    id INT NOT NULL PRIMARY KEY,
    amount DECIMAL(20,4) NOT NULL,
    big BIGINT UNSIGNED NOT NULL,
    label VARCHAR(32) NULL
  ) ENGINE=InnoDB;"
info "the table $DB.$TABLE holds a decimal and a big integer that is not signed"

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
  --cdc.capture.mysql.server-id=4445 \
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
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 4. the row
# ---------------------------------------------------------------------------
# The row is written after the capture is ready: the capture starts at the position of the source
# of that moment, and a row that was written before is not part of what it publishes.
log "the row of the test"
mysql_root -e "
  INSERT INTO $DB.$TABLE(id, amount, big, label) VALUES
    (1, $DECIMAL_VALUE, $UNSIGNED_VALUE, 'a');"
info "the row holds the decimal $DECIMAL_VALUE and the big integer $UNSIGNED_VALUE"

# ---------------------------------------------------------------------------
# 5. the two landings
# ---------------------------------------------------------------------------
# The two landings are two consumers of the same queue, in two different groups: every group gets
# every message, so the two clusters get the same rows.
start_sink() {
  local lib="$1" port="$2" group="$3" url="$4" log="$5"
  cp "$MQ_JAR" "$lib/"
  cp "$ES_JAR" "$lib/"
  CDC_JAR="$SINK_JAR" CDC_LIB="$lib" "$SINK_LAUNCHER" \
    --server.port="$port" \
    --cdc.sink.mq.type=redis \
    --cdc.sink.mq.options.host="$REDIS_HOST" \
    --cdc.sink.mq.options.port="$REDIS_PORT" \
    --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
    --cdc.sink.mq.group-id="$group" \
    --cdc.sink.mq.topic-pattern="^flink\\..*" \
    --cdc.sink.sink.type=es \
    --cdc.sink.sink.options.hosts="$url" \
    > "$log" 2>&1 &
  PIDS+=($!)
}

log "the landing against the cluster of the 8"
start_sink "$LIB_ES8" "$SINK8_PORT" "cdc-es9-e2e-es8" "$ES8_URL" "$WORK/sink-es8.log"
if wait_for_ready "$SINK8_PORT" 90; then
  pass "the landing against the cluster of the 8 is ready"
else
  fail "the landing against the cluster of the 8 is not ready" \
       "the log of the landing is in $WORK/sink-es8.log"
  tail -20 "$WORK/sink-es8.log" >&2 || true
  exit 1
fi

log "the landing against the cluster of the 9"
start_sink "$LIB_ES9" "$SINK9_PORT" "cdc-es9-e2e-es9" "$ES9_URL" "$WORK/sink-es9.log"
if wait_for_ready "$SINK9_PORT" 90; then
  pass "the landing against the cluster of the 9 is ready"
else
  fail "the landing against the cluster of the 9 is not ready" \
       "the log of the landing is in $WORK/sink-es9.log"
  tail -20 "$WORK/sink-es9.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 6. the documents
# ---------------------------------------------------------------------------
log "the documents of the two clusters"
deadline=$(( $(date +%s) + 120 ))
COUNT8=0
COUNT9=0
while [ "$(date +%s)" -lt "$deadline" ]; do
  COUNT8=$(es_count "$ES8_URL")
  COUNT9=$(es_count "$ES9_URL")
  [ "$COUNT8" -ge 1 ] 2>/dev/null && [ "$COUNT9" -ge 1 ] 2>/dev/null && break
  sleep 1
done

if [ "${COUNT8:-0}" -ge 1 ] 2>/dev/null && [ "${COUNT9:-0}" -ge 1 ] 2>/dev/null; then
  pass "the two clusters hold the row of the source ($COUNT8 document on the 8, $COUNT9 on the 9)"
else
  fail "the two clusters do not hold the row of the source" \
       "the cluster of the 8 holds ${COUNT8:-0} document, the cluster of the 9 holds ${COUNT9:-0}"
  tail -20 "$WORK/sink-es8.log" "$WORK/sink-es9.log" >&2 || true
  exit 1
fi

DOCS8=$(es_documents "$ES8_URL")
DOCS9=$(es_documents "$ES9_URL")

# The identifier of the document is the same on the two clusters: it is the key of the message,
# and it does not depend on the version of the cluster.
ID8=$(printf '%s\n' "$DOCS8" | head -1 | cut -f1)
ID9=$(printf '%s\n' "$DOCS9" | head -1 | cut -f1)
if [ -n "$ID8" ] && [ "$ID8" = "$ID9" ]; then
  pass "the identifier of the document is the same on the two clusters ($ID8)"
else
  fail "the identifier of the document is not the same on the two clusters" \
       "the cluster of the 8 holds $ID8, the cluster of the 9 holds $ID9"
fi

# The mapping of the index is the same on the two clusters: the type of every field and the
# scaling factor of the decimals.
MAPPING8=$(es_mapping "$ES8_URL")
MAPPING9=$(es_mapping "$ES9_URL")
if [ -n "$MAPPING8" ] && [ "$MAPPING8" = "$MAPPING9" ]; then
  pass "the mapping of the index is the same on the two clusters ($MAPPING8)"
else
  fail "the mapping of the index is not the same on the two clusters" \
       "the cluster of the 8 holds [$MAPPING8], the cluster of the 9 holds [$MAPPING9]"
fi

# The mapping of the decimal is the one the landing derives from the schema of the source: a
# scaled float whose scaling factor is the scale of the column.
case "$MAPPING8" in
  *"amount=scaled_float/"*)
    pass "the decimal of the source is a scaled float of the mapping"
    ;;
  *)
    fail "the decimal of the source is not a scaled float of the mapping" \
         "the mapping of the cluster of the 8 is [$MAPPING8]"
    ;;
esac

# The mapping of the big integer that is not signed is an unsigned long: a signed one could not
# carry the biggest value of the column.
case "$MAPPING8" in
  *"big=unsigned_long/"*)
    pass "the big integer of the source is an unsigned long of the mapping"
    ;;
  *)
    fail "the big integer of the source is not an unsigned long of the mapping" \
         "the mapping of the cluster of the 8 is [$MAPPING8]"
    ;;
esac

# The values are not rounded: the decimal and the big integer keep every one of their digits on
# the two clusters.
VALUE8=$(printf '%s\n' "$DOCS8" | head -1 | cut -f2 | python3 -c '
import json, sys
try:
    source = json.loads(sys.stdin.read())
except Exception:
    source = {}
print("%s|%s" % (source.get("amount", ""), source.get("big", "")))
')
VALUE9=$(printf '%s\n' "$DOCS9" | head -1 | cut -f2 | python3 -c '
import json, sys
try:
    source = json.loads(sys.stdin.read())
except Exception:
    source = {}
print("%s|%s" % (source.get("amount", ""), source.get("big", "")))
')

AMOUNT8=${VALUE8%%|*}
BIG8=${VALUE8##*|}
AMOUNT9=${VALUE9%%|*}
BIG9=${VALUE9##*|}

if [ "$AMOUNT8" = "$DECIMAL_VALUE" ] && [ "$AMOUNT9" = "$DECIMAL_VALUE" ]; then
  pass "the decimal is not rounded ($DECIMAL_VALUE on the two clusters)"
else
  fail "the decimal is rounded" \
       "the source holds $DECIMAL_VALUE, the cluster of the 8 holds ${AMOUNT8:-nothing}, the cluster of the 9 holds ${AMOUNT9:-nothing}"
fi

if [ "$BIG8" = "$UNSIGNED_VALUE" ] && [ "$BIG9" = "$UNSIGNED_VALUE" ]; then
  pass "the big integer that is not signed is not rounded ($UNSIGNED_VALUE on the two clusters)"
else
  fail "the big integer that is not signed is rounded" \
       "the source holds $UNSIGNED_VALUE, the cluster of the 8 holds ${BIG8:-nothing}, the cluster of the 9 holds ${BIG9:-nothing}"
fi

# ---------------------------------------------------------------------------
# 7. the update
# ---------------------------------------------------------------------------
log "the update of the row"
mysql_root "$DB" -e "UPDATE $TABLE SET label = 'b' WHERE id = 1;"

deadline=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  COUNT8=$(es_count "$ES8_URL")
  COUNT9=$(es_count "$ES9_URL")
  LABEL8=$(es_documents "$ES8_URL" | head -1 | cut -f2 | python3 -c '
import json, sys
try:
    print(json.loads(sys.stdin.read()).get("label", ""))
except Exception:
    print("")
')
  [ "$LABEL8" = "b" ] && break
  sleep 1
done

if [ "$LABEL8" = "b" ]; then
  pass "the update of the row lands on the document of the row"
else
  fail "the update of the row did not land" "the label of the document is ${LABEL8:-nothing}"
fi

if [ "${COUNT8:-0}" = "${COUNT9:-0}" ] && [ "${COUNT8:-0}" = "1" ]; then
  pass "the update does not add a document (the count is $COUNT8 on the two clusters)"
else
  fail "the update added a document" \
       "the cluster of the 8 holds ${COUNT8:-0} document, the cluster of the 9 holds ${COUNT9:-0}"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the Elasticsearch 9 passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the Elasticsearch 9 FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
