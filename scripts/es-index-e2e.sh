#!/usr/bin/env bash
#
# The end-to-end verification of the identifiers of the documents and of the mapping of the
# indices of the Elasticsearch landing.
#
#   ./scripts/es-index-e2e.sh
#
# What it verifies:
#   1. two rows of a table without a primary key are two documents: the identifier of a
#      document is the digest of the content of the row, and the content is encoded in a way
#      that tells two rows apart (the text of the columns of two rows can be the same);
#   2. two tables whose names are the same once the names of the indices are normalized are two
#      indices: the rows of one of them do not overwrite the rows of the other one;
#   3. the mapping of an index follows the source: a table that gains a column has that column
#      in the mapping of the index, and a value that the field of the index cannot carry is
#      refused instead of being written with a loss.
#
# The capture builds no key (key-strategy=NONE): the identifier of a document is then the
# digest of the content of the row, and that is the path that the first check walks.
#
# The tables of the second check differ by a character that the normalization of the names of
# the indices replaces by an underscore (a space and an underscore), and so do the databases of
# the last pair: the source has to be case sensitive and has to accept the names, which is the
# case of a MySQL of Linux.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379,
# the built capture and sink jars, the built cdc-sink-es and cdc-mq-redis jars, the mysql
# client, curl and python3. Docker is needed when there is no cluster of Elasticsearch to use.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-es-index-e2e)
#   ES_URL, ES_IMAGE, ES_PORT, ES_CONTAINER  the cluster of the landing
#                                   (default http://127.0.0.1:9200, library/elasticsearch:8.15.5)
#   ES_REGISTRY                    the registry of the image (default: none - the CI has Docker
#                                   Hub, the other machines have the internal one)
#   CAPTURE_PORT                   the port of the capture (default 8140)
#   SINK_PORT                      the port of the landing (default 8141)
#   DB                             the database of the source (default esidx)
#   DB_SPACED                      the database whose name holds a space (default "es idx")
#   DB_UNDERSCORE                  the database whose name holds an underscore (default es_idx)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
ES_JAR="$ROOT/cdc-sink-es/target/cdc-sink-es.jar"
# The implementation of the message queue is an add-on: the jar is dropped into the lib/
# directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

WORK=${WORK:-/tmp/cdc-es-index-e2e}
# The add-on jars: one directory per application, so that the classpath of the sink holds the
# landing of Elasticsearch and the classpath of the capture holds the queue only.
LIB_CAPTURE="$WORK/lib-capture"
LIB_SINK="$WORK/lib-sink"

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-es-index-e2e}

ES_URL=${ES_URL:-http://127.0.0.1:9200}
ES_IMAGE=${ES_IMAGE:-library/elasticsearch:8.15.5}
ES_PORT=${ES_PORT:-9200}
ES_CONTAINER=${ES_CONTAINER:-cdc-es-index-es}
ES_REGISTRY=${ES_REGISTRY:-}
STARTED_ES=0

CAPTURE_PORT=${CAPTURE_PORT:-8140}
SINK_PORT=${SINK_PORT:-8141}

# The databases of the source. The name of the first one is the name of the index of the tables
# that it holds, the two others are the ones whose names are the same once they are normalized.
DB=${DB:-esidx}
DB_SPACED=${DB_SPACED:-"es idx"}
DB_UNDERSCORE=${DB_UNDERSCORE:-es_idx}

# The index of the table of the first check (the name of the table survives the normalization,
# so the index has no suffix).
INDEX_NOPK="$DB.t_nopk"
# The index of the table of the third check.
INDEX_DECIMAL="$DB.t_decimal"
# The prefixes of the indices of the second check: the two tables of the same database and the
# two tables of two databases whose names are the same once they are normalized.
PREFIX_TABLES="es_idx.my_order"
PREFIX_DATABASES="es_idx.t_order"

# The decimal that the third check writes: it has more digits than a floating point number holds,
# so the cluster cannot carry it either.
DECIMAL_VALUE=${DECIMAL_VALUE:-12345678901234567890.1234567890}

FAILED=0
PIDS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; }
# The second argument is the detail of the failure: it says what the test saw.
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  [ -n "${2:-}" ] && printf '         %s\n' "$2"
  FAILED=1
}

cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  # The indices of the test are dropped: a cluster that is used by another test does not keep
  # the documents of this one.
  delete_indices
  [ "${STARTED_ES:-0}" = "1" ] && docker rm -f "$ES_CONTAINER" >/dev/null 2>&1 || true
  return 0
}
trap cleanup EXIT

mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" "$@"
}

# ---------------------------------------------------------------------------
# the helpers of the cluster
# ---------------------------------------------------------------------------

# The version of the cluster: the number of the version it reports.
es_version() {
  curl -s --max-time 10 "$1" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("version", {}).get("number", ""))
except Exception:
    print("")
'
}

# The number of the indices of the cluster whose name starts with a text, and the number of
# their documents: es_indices_state <prefix>
es_indices_state() {
  curl -s --max-time 10 "$ES_URL/_cat/indices?h=index,docs.count&format=json" 2>/dev/null | python3 -c '
import json, sys
try:
    entries = json.load(sys.stdin)
except Exception:
    entries = []
prefix = sys.argv[1]
count = 0
docs = 0
for entry in entries:
    name = entry.get("index", "")
    if not name.startswith(prefix):
        continue
    count += 1
    try:
        docs += int(entry.get("docs.count", 0))
    except (TypeError, ValueError):
        pass
print("%d %d" % (count, docs))
' "$1"
}

# The names of the indices of the cluster.
es_indices() {
  curl -s --max-time 10 "$ES_URL/_cat/indices?h=index" 2>/dev/null | sed '/^$/d'
}

# Drops the indices of the test: the cluster does not accept a wildcard in the name of an index
# that is deleted, so they are deleted one by one.
delete_indices() {
  local name
  for name in $(es_indices); do
    case "$name" in
      "$INDEX_NOPK"|"$INDEX_DECIMAL"|"$PREFIX_TABLES"*|"$PREFIX_DATABASES"*) ;;
      *) continue ;;
    esac
    curl -s -X DELETE --max-time 10 "$ES_URL/$name" >/dev/null 2>&1 || true
  done
}

# The number of the documents of an index.
es_count() {
  curl -s --max-time 10 "$ES_URL/$1/_count" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("count", 0))
except Exception:
    print(0)
'
}

# The mapping of an index, in a shape that does not depend on the order of the fields: the type
# of every field and the scaling factor of the decimals.
es_mapping() {
  curl -s --max-time 10 "$ES_URL/$1/_mapping" 2>/dev/null | python3 -c '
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
    # The factor is a number: it is rendered as a float, so that the two ways of writing it
    # give the same text (10000 and 10000.0 are the same number).
    rendered = "" if factor is None else repr(float(factor))
    out.append("%s=%s/%s" % (name, field.get("type", ""), rendered))
print(" ".join(out))
'
}

# Whether the documents of an index hold exactly the expected values of a field:
# es_has_values <index> <field> <value> [<value> ...]
es_has_values() {
  local index="$1" field="$2"
  shift 2
  curl -s --max-time 10 "$ES_URL/$index/_search?size=100" -H 'Content-Type: application/json' \
    -d '{"query":{"match_all":{}}}' 2>/dev/null | python3 -c '
import json, sys
try:
    hits = json.load(sys.stdin).get("hits", {}).get("hits", [])
except Exception:
    hits = []
field = sys.argv[1]
expected = sorted(sys.argv[2:])
found = []
for hit in hits:
    value = hit.get("_source", {}).get(field)
    found.append("" if value is None else str(value))
found = sorted(found)
print("OK" if found == expected else "the documents hold %s, the expectation was %s" % (found, expected))
' "$field" "$@"
}

# Waits until an index holds at least n documents: wait_for_count <index> <n> <timeout>
wait_for_count() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local count
    count=$(es_count "$1")
    [ "${count:-0}" -ge "$2" ] 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

# Waits until the cluster holds n indices whose name starts with a text, and until they hold m
# documents: wait_for_indices <prefix> <n> <m> <timeout>
wait_for_indices() {
  local deadline=$(( $(date +%s) + $4 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local state count docs
    state=$(es_indices_state "$1")
    count=${state%% *}
    docs=${state##* }
    [ "${count:-0}" -ge "$2" ] 2>/dev/null && [ "${docs:-0}" -ge "$3" ] 2>/dev/null && return 0
    sleep 1
  done
  return 1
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
mkdir -p "$LIB_CAPTURE" "$LIB_SINK"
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
# 1. the cluster of Elasticsearch
# ---------------------------------------------------------------------------
log "the cluster of Elasticsearch"
# The registry of the image: it is empty when the machine has Docker Hub (the CI), and it is
# the internal one on the machines that do not have it. The name of the image that is given as
# it is (with its registry) is used as it is.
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

# The indices of a previous run are dropped: the count of the documents has to be the count of
# this run.
delete_indices

# ---------------------------------------------------------------------------
# 2. the source
# ---------------------------------------------------------------------------
log "the source"
mysql_root -e "
  DROP DATABASE IF EXISTS \`$DB\`;
  DROP DATABASE IF EXISTS \`$DB_SPACED\`;
  DROP DATABASE IF EXISTS \`$DB_UNDERSCORE\`;
  CREATE DATABASE \`$DB\`;
  CREATE DATABASE \`$DB_SPACED\`;
  CREATE DATABASE \`$DB_UNDERSCORE\`;
  CREATE TABLE \`$DB\`.t_nopk (
    a VARCHAR(64) NULL,
    b VARCHAR(64) NULL
  ) ENGINE=InnoDB;
  CREATE TABLE \`$DB\`.t_decimal (
    id INT NOT NULL PRIMARY KEY,
    amount DECIMAL(20,4) NOT NULL
  ) ENGINE=InnoDB;
  CREATE TABLE \`$DB_SPACED\`.\`my order\` (
    id INT NOT NULL PRIMARY KEY,
    name VARCHAR(32) NOT NULL
  ) ENGINE=InnoDB;
  CREATE TABLE \`$DB_SPACED\`.my_order (
    id INT NOT NULL PRIMARY KEY,
    name VARCHAR(32) NOT NULL
  ) ENGINE=InnoDB;
  CREATE TABLE \`$DB_SPACED\`.t_order (
    id INT NOT NULL PRIMARY KEY,
    name VARCHAR(32) NOT NULL
  ) ENGINE=InnoDB;
  CREATE TABLE \`$DB_UNDERSCORE\`.t_order (
    id INT NOT NULL PRIMARY KEY,
    name VARCHAR(32) NOT NULL
  ) ENGINE=InnoDB;"
info "the tables of the test are ready"

# ---------------------------------------------------------------------------
# 3. the capture and the landing
# ---------------------------------------------------------------------------
log "the capture"
cp "$MQ_JAR" "$LIB_CAPTURE/"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$CAPTURE_PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$MYSQL_ROOT_USER" \
  --cdc.capture.mysql.password="$MYSQL_ROOT_PASSWORD" \
  --cdc.capture.mysql.server-id=4471 \
  --cdc.capture.mysql.include-databases="$DB,$DB_SPACED,$DB_UNDERSCORE" \
  --cdc.capture.mysql.key-strategy=NONE \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
CAPTURE_PID=$!
PIDS+=("$CAPTURE_PID")
# the job is disowned: the shell does not tell the death of the capture it killed at the end of
# the run
disown "$CAPTURE_PID" 2>/dev/null || true

if wait_for_ready "$CAPTURE_PORT" 90; then
  pass "the capture is ready"
else
  fail "the capture is not ready" "the log of the capture is in $WORK/capture.log"
  tail -20 "$WORK/capture.log" >&2 || true
  exit 1
fi

log "the landing"
cp "$MQ_JAR" "$LIB_SINK/"
cp "$ES_JAR" "$LIB_SINK/"
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_SINK" "$SINK_LAUNCHER" \
  --server.port="$SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.group-id="cdc-es-index-e2e" \
  --cdc.sink.mq.topic-pattern="^flink\\..*" \
  --cdc.sink.landing-policy=skip \
  --cdc.sink.dead-letter-dir="$WORK/dead-letter" \
  --cdc.sink.sink.type=es \
  --cdc.sink.sink.options.hosts="$ES_URL" \
  > "$WORK/sink.log" 2>&1 &
SINK_PID=$!
PIDS+=("$SINK_PID")
disown "$SINK_PID" 2>/dev/null || true

if wait_for_ready "$SINK_PORT" 90; then
  pass "the landing is ready"
else
  fail "the landing is not ready" "the log of the landing is in $WORK/sink.log"
  tail -20 "$WORK/sink.log" >&2 || true
  exit 1
fi

# ---------------------------------------------------------------------------
# 4. the rows without a key
# ---------------------------------------------------------------------------
# The two rows have the same text when the columns are joined with a "=" and a newline: the
# first one is "a=x\nb=1\nb=2\n" and the second one is "a=x\nb=1\nb=2\n" as well. The digest of
# the content of a row has to tell them apart, or the second row overwrites the first one.
log "the rows without a key"
mysql_root -e "
  INSERT INTO \`$DB\`.t_nopk(a, b) VALUES
    ('x', '1\nb=2'),
    ('x\nb=1', '2');"
info "the two rows of the table $DB.t_nopk have the same text"

if wait_for_count "$INDEX_NOPK" 2 90; then
  pass "the index $INDEX_NOPK holds the two rows (the digest tells them apart)"
else
  fail "the index $INDEX_NOPK does not hold the two rows" \
       "the index holds $(es_count "$INDEX_NOPK") document(s), the digest of the content of the rows is the same"
fi

VALUES=$(es_has_values "$INDEX_NOPK" a "x" "x
b=1")
case "$VALUES" in
  OK) pass "the two documents hold the two rows of the source" ;;
  *)  fail "the two documents do not hold the two rows of the source" "$VALUES" ;;
esac

# ---------------------------------------------------------------------------
# 5. the names of the indices
# ---------------------------------------------------------------------------
# The name of an index is put in lower case and the characters that the cluster does not accept
# are replaced by an underscore: the tables "my order" and "my_order" of the same database have
# the same name, and so do the tables "t_order" of the databases "es idx" and "es_idx".
log "the names of the indices"
mysql_root -e "
  INSERT INTO \`$DB_SPACED\`.\`my order\`(id, name) VALUES (1, 'a');
  INSERT INTO \`$DB_SPACED\`.my_order(id, name) VALUES (1, 'a');
  INSERT INTO \`$DB_SPACED\`.t_order(id, name) VALUES (1, 'a');
  INSERT INTO \`$DB_UNDERSCORE\`.t_order(id, name) VALUES (1, 'a');"
info "the four tables have the same name once it is normalized"

if wait_for_indices "$PREFIX_TABLES" 2 2 90; then
  pass "the two tables of the same database are two indices"
else
  fail "the two tables of the same database share an index" \
       "the indices that start with $PREFIX_TABLES are $(es_indices_state "$PREFIX_TABLES")"
fi

STATE=$(es_indices_state "$PREFIX_TABLES")
COUNT=${STATE%% *}
DOCS=${STATE##* }
if [ "${COUNT:-0}" = "2" ] && [ "${DOCS:-0}" = "2" ]; then
  pass "the two tables of the same database hold their row each (2 documents in 2 indices)"
else
  fail "the rows of the two tables of the same database are not in two indices" \
       "the indices that start with $PREFIX_TABLES are $STATE (the count and the documents)"
fi

if wait_for_indices "$PREFIX_DATABASES" 2 2 90; then
  pass "the two tables of two databases are two indices"
else
  fail "the two tables of two databases share an index" \
       "the indices that start with $PREFIX_DATABASES are $(es_indices_state "$PREFIX_DATABASES")"
fi

STATE=$(es_indices_state "$PREFIX_DATABASES")
COUNT=${STATE%% *}
DOCS=${STATE##* }
if [ "${COUNT:-0}" = "2" ] && [ "${DOCS:-0}" = "2" ]; then
  pass "the two tables of two databases hold their row each (2 documents in 2 indices)"
else
  fail "the rows of the two tables of two databases are not in two indices" \
       "the indices that start with $PREFIX_DATABASES are $STATE (the count and the documents)"
fi

# ---------------------------------------------------------------------------
# 6. the mapping of an index follows the source
# ---------------------------------------------------------------------------
log "the mapping of an index"
mysql_root -e "INSERT INTO \`$DB\`.t_decimal(id, amount) VALUES (1, 1234.5678);"
if wait_for_count "$INDEX_DECIMAL" 1 90; then
  pass "the index $INDEX_DECIMAL holds the first row"
else
  fail "the index $INDEX_DECIMAL does not hold the first row" \
       "the index holds $(es_count "$INDEX_DECIMAL") document(s)"
fi

MAPPING=$(es_mapping "$INDEX_DECIMAL")
case "$MAPPING" in
  *"amount=scaled_float/10000.0"*)
    pass "the mapping of the index holds the decimal of the source ($MAPPING)" ;;
  *)
    fail "the mapping of the index does not hold the decimal of the source" \
         "the mapping is $MAPPING" ;;
esac

# The table gains a column: the mapping of the index has to follow the source, and the value of
# the new column has to be checked against it.
mysql_root -e "ALTER TABLE \`$DB\`.t_decimal ADD COLUMN extra DECIMAL(30,10) NULL;"
info "the table $DB.t_decimal gained a column"
mysql_root -e "
  INSERT INTO \`$DB\`.t_decimal(id, amount, extra) VALUES (2, 1234.5678, $DECIMAL_VALUE);"

deadline=$(( $(date +%s) + 90 ))
MAPPING=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  MAPPING=$(es_mapping "$INDEX_DECIMAL")
  case "$MAPPING" in
    *"extra=scaled_float/10000000000.0"*) break ;;
  esac
  sleep 1
done
case "$MAPPING" in
  *"extra=scaled_float/10000000000.0"*)
    pass "the mapping of the index holds the column that the source gained ($MAPPING)" ;;
  *)
    fail "the mapping of the index does not hold the column that the source gained" \
         "the mapping is $MAPPING" ;;
esac

# The value of the new column has more digits than a floating point number holds: the field of
# the index cannot carry it, so the change is refused instead of being written with a loss.
deadline=$(( $(date +%s) + 90 ))
COUNT=0
while [ "$(date +%s)" -lt "$deadline" ]; do
  COUNT=$(es_count "$INDEX_DECIMAL")
  [ "${COUNT:-0}" -ge 2 ] 2>/dev/null && break
  if grep -q "cannot be carried by the field" "$WORK/sink.log" 2>/dev/null; then
    break
  fi
  sleep 1
done
COUNT=$(es_count "$INDEX_DECIMAL")
if [ "${COUNT:-0}" = "1" ]; then
  pass "the row whose value the field cannot carry did not land (the index holds $COUNT document)"
else
  fail "the row whose value the field cannot carry landed" \
       "the index holds $COUNT documents, the value was written with a loss"
fi

if grep -q "cannot be carried by the field" "$WORK/sink.log" 2>/dev/null; then
  pass "the landing refused the value that the field of the index cannot carry"
else
  fail "the landing did not refuse the value that the field of the index cannot carry" \
       "the log of the landing is in $WORK/sink.log"
fi

if [ -n "$(ls -A "$WORK/dead-letter" 2>/dev/null)" ]; then
  pass "the change that could not be landed is in the dead letter"
else
  fail "the change that could not be landed is not in the dead letter" \
       "the dead letter is in $WORK/dead-letter"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end verification of the indices of Elasticsearch passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end verification of the indices of Elasticsearch FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
