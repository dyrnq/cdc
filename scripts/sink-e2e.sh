#!/usr/bin/env bash
#
# The end-to-end verification of the landings of the sink.
#
#   ./scripts/sink-e2e.sh
#
# What it verifies:
#   1. a landing is an add-on: its jar is dropped into the lib/ directory of the sink, which
#      discovers it with the Java SPI (the sink itself is not rebuilt);
#   2. the rows of the source land in a MySQL (the generic JDBC landing);
#   3. the rows of the source land in a PostgreSQL (the specialized landing: the types of
#      PostgreSQL and the DDL of MySQL translated);
#   4. the table of the destination is built out of the schema of the source (the cdc.schema
#      header), so the types are the ones of the destination and not the ones of the source;
#   5. an update lands as an upsert: the row is overwritten, it is not duplicated;
#   6. an update that changes the primary key of its row replaces the row: the row of the old
#      primary key is gone, the row of the new one is there;
#   7. a delete removes the row;
#   8. a table of the source without a primary key lands in the technical key column
#      (__cdc_key), and an update of one of its rows replaces it: the identity of such a row is
#      the whole row, so the row of the old identity is gone;
#   9. a column that is added in the source is added in the destinations;
#  10. the sink commits its offsets;
#  11. a message that cannot be decoded (a poison message) does not block the partition: it is
#      skipped, counted, written to the dead letter, and the messages behind it land all the same.
#  12. a change that cannot be landed (a value that is too long for the column of the
#      destination) does not block the partition either: it goes to the dead letter, it is
#      counted, and the changes behind it land all the same.
#  13. a change whose value cannot be converted (a text in the numeric column of the
#      destination) does not block the partition either: it goes to the dead letter, it is
#      counted, and the changes behind it land all the same.
#  14. a DDL that cannot be translated (a view of MySQL, which the translation of the DDL does
#      not know) does not block the partition either: it is refused, it goes to the dead letter,
#      it is counted, and the changes behind it land all the same;
#  15. two sinks of the same consumer group share the work: every message of the group is handled
#      by exactly one of them;
#  16. a member of the group that dies does not stop the group: the other one goes on;
#  17. the messages that a dead member had read but not acknowledged are taken over by the
#      survivors: no row is lost;
#  18. the text of the Asian languages lands as it was written: the Chinese, the Japanese and the
#      Korean of a column of utf8mb4 land byte for byte, and the text of a column that is not
#      utf8mb4 (a gbk column, a latin1 column) is decoded with the charset of that column and
#      lands as UTF-8, without a character that is lost.
#
# A markdown summary of the run is rendered at the end: the checks, the state of the processes and
# the rows of the source and of the two destinations. It is written into
# $WORK/report.md, and it is appended to the summary of the job when the CI runs it (the variable
# GITHUB_STEP_SUMMARY).
#
# The landings are add-ons: the jars (cdc-sink-jdbc, cdc-sink-postgresql) are dropped into the
# lib/ directory of the sink, the same way the backends of the HA mode are. The implementation of
# the message queue is an add-on too (cdc-mq-redis): no implementation of the queue is built in.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running PostgreSQL on
# 127.0.0.1:5432 (postgres/postgres), a running Redis on 127.0.0.1:6379, the built capture and
# sink jars, the built cdc-sink-jdbc, cdc-sink-postgresql and cdc-mq-redis jars, the mysql and the
# psql clients, curl and python3.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source
#   PG_HOST, PG_PORT               the destination PostgreSQL (default 127.0.0.1:5432)
#   PG_USER, PG_PASSWORD, PG_DATABASE      the account of the destination
#   PG_CONTAINER                   the container of the PostgreSQL, used when the psql client is
#                                  not installed on the host
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   REDIS_PREFIX                   the prefix of the keys of the queue (default cdc-sink-e2e)
#   DB                             the database of the source (default demo)
#   TABLE                          the table of the source (default t_sink_<stamp>)
#   NOPK_TABLE                     the table of the source without a primary key
#   CJK_TABLE                      the table of the source whose columns hold the text of the
#                                  Asian languages (in utf8mb4, in gbk and in latin1)
#   DEST                           the database (MySQL) and the schema (PostgreSQL) of the
#                                  destination (default cdc_sink_dest)
#   ROWS                           the rows of the test (default 10)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
JDBC_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
PG_JAR="$ROOT/cdc-sink-postgresql/target/cdc-sink-postgresql.jar"
# The implementation of the message queue is an add-on as well: the jar is dropped into the
# lib/ directory of every application.
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
CAPTURE_LAUNCHER="$ROOT/cdc-capture/bin/cdc-capture"
SINK_LAUNCHER="$ROOT/cdc-sink/bin/cdc-sink"
REPORT="$ROOT/scripts/sink-e2e-report.py"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"
# shellcheck source=scripts/lib/cdc-key.sh
. "$ROOT/scripts/lib/cdc-key.sh"

WORK=${WORK:-/tmp/cdc-sink-e2e}
# The add-on jars: one directory per landing, so that the classpath of a sink holds one landing
# only (the jar of the PostgreSQL landing carries the generic one with it).
LIB_JDBC="$WORK/lib-jdbc"
LIB_PG="$WORK/lib-pg"
LIB_CAPTURE="$WORK/lib-capture"
# The file of the checks (the report is rendered out of it) and the file of the workload
CHECKS="$WORK/checks.tsv"
WORKLOAD="$WORK/workload.env"
# The dead letter of the sinks: the messages that cannot be decoded are written there
DEAD_LETTER="$WORK/dead-letter"
# What the sinks do with a message that cannot be decoded: skip (the default) or block. The test
# expects the default: with 'block' the partition waits for an operator, the messages behind the
# poison message do not land and the test fails (that is what it is there for).
POISON_POLICY=${POISON_POLICY:-skip}
# What the sinks do with a change that cannot be landed: skip (the change goes to the dead letter
# and the partition moves on) or block (the partition waits for an operator). The test uses 'skip':
# the change that cannot be landed is the one the test publishes, and the partition has to move on
# past it.
LANDING_POLICY=${LANDING_POLICY:-skip}

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

PG_HOST=${PG_HOST:-127.0.0.1}
PG_PORT=${PG_PORT:-5432}
PG_USER=${PG_USER:-postgres}
PG_PASSWORD=${PG_PASSWORD:-postgres}
PG_DATABASE=${PG_DATABASE:-postgres}
# The container of the PostgreSQL: it is used when the psql client is not installed on the host
PG_CONTAINER=${PG_CONTAINER:-locks-postgres}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
REDIS_PREFIX=${REDIS_PREFIX:-cdc-sink-e2e}

PORT=${PORT:-8090}
SINK_PORT=${SINK_PORT:-8095}
PG_SINK_PORT=${PG_SINK_PORT:-8096}
# The second sink of the MySQL landing: it is a member of the same consumer group, so the two of
# them share the work (the horizontal concurrency of the sink).
SINK2_PORT=${SINK2_PORT:-8097}
# The log of the sink that died while the test was waiting for it: it holds the reason of the
# death, which is the reason of the failure of the test.
SINK_DEAD_LOG="$WORK/sink-mysql.log"

# The database of the source
DB=${DB:-demo}
# The tables carry a stamp, so that every run has topics of its own: the messages of a previous
# run are still in the streams of the Redis.
STAMP=$(date +%s)
OWN_TABLE=0
if [ -z "${TABLE:-}" ]; then
  TABLE="t_sink_$STAMP"
  OWN_TABLE=1
fi
# The table without a primary key: it lands in the technical key column
NOPK_TABLE=${NOPK_TABLE:-"t_nopk_$STAMP"}
# The table whose columns hold the text of the Asian languages: one column is utf8mb4 (the
# Chinese, the Japanese and the Korean), one is gbk and one is latin1
CJK_TABLE=${CJK_TABLE:-"t_cjk_$STAMP"}
# The database (MySQL) and the schema (PostgreSQL) of the destination
DEST=${DEST:-cdc_sink_dest}
# Whether the destination is created by the test: it is dropped at the end when it is
OWN_DEST=0
# The rows of the test
ROWS=${ROWS:-10}
# The rows of the table without a primary key
NOPK_ROWS=${NOPK_ROWS:-3}
# The rows of the table of the text of the Asian languages: one row per language
CJK_ROWS=${CJK_ROWS:-4}

# The JDBC URLs of the destinations
MYSQL_URL=${MYSQL_URL:-"jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DB?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"}
PG_URL=${PG_URL:-"jdbc:postgresql://$PG_HOST:$PG_PORT/$PG_DATABASE"}

# The consumer groups: the two sinks read the same stream, but each of them has its own group,
# so both of them see every message.
GROUP_MYSQL=${GROUP_MYSQL:-cdc-sink-e2e-mysql}
GROUP_PG=${GROUP_PG:-cdc-sink-e2e-pg}
# The name of the consumer of the second sink of the MySQL landing inside its group: two members
# of a group need two names.
CONSUMER_MYSQL_2=${CONSUMER_MYSQL_2:-cdc-sink-e2e-mysql-2}
# The rows of the test of the group: they are published when the members of the group are at
# work (the first member of the group dies, then the second one dies, and then the entries of the
# dead member are taken over by the one that comes back).
GROUP_ROWS=${GROUP_ROWS:-3}
# The rows of the phases of the group: three rounds of them (the first member of the group dies,
# then the second one dies, then the entries of the dead member are taken over).
GROUP_ROWS_TOTAL=$(( 3 * GROUP_ROWS ))
# How long an entry of a consumer that died waits before another consumer claims it. It is short
# here, so that the test does not wait for the default of half a minute.
CLAIM_MIN_IDLE_MS=${CLAIM_MIN_IDLE_MS:-5000}
# The topics of this run only: the sinks of a previous run may have left messages that were not
# acknowledged (a run that was killed in the middle), and they would be delivered again and
# counted, so that the counters of the run would not be the counters of the run.
TOPIC_PATTERN="^flink\\.$DB\\.($TABLE|$NOPK_TABLE|$CJK_TABLE)$"
# The topic of the table of the test: the messages of the group of the MySQL landing are
# published in it
MAIN_TOPIC="flink.$DB.$TABLE"
# The messages that the test writes into the stream directly and that the sinks land: the
# counters of the handled messages are compared with the ones of the capture, and the capture
# does not publish these ones. The other messages that the test writes directly are skipped
# (a poison message, a change that cannot be landed), so they are not handled.
LANDED_DIRECT_MYSQL=0
LANDED_DIRECT_PG=0

FAILED=0
PIDS=()
# The counters of the members of the group of the MySQL landing: they are remembered when a
# member dies, so that the sum of the group does not fall. A member that comes back starts at
# zero, so the count it had before is kept aside and the count of the new process is added to it.
SINK1_HANDLED=0
SINK1_POISONED=0
SINK2_HANDLED=0
SINK2_POISONED=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check: it goes into the file of the checks, the report is rendered out of it.
# The detail is optional.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$1"; record failed "$1" "${2:-}"; FAILED=1; }

# The state of the three processes, before they are stopped: it goes into the report.
save_status() {
  { curl -s --max-time 3 "localhost:$PORT/status" 2>/dev/null || true; } > "$WORK/capture-status.json"
  { curl -s --max-time 3 "localhost:$SINK_PORT/status" 2>/dev/null || true; } > "$WORK/sink-status.json"
  { curl -s --max-time 3 "localhost:$SINK2_PORT/status" 2>/dev/null || true; } > "$WORK/sink2-status.json"
  { curl -s --max-time 3 "localhost:$PG_SINK_PORT/status" 2>/dev/null || true; } > "$WORK/pg-status.json"
}

# The summary of the run: it is rendered even when the test fails, and it is appended to the
# summary of the job of the CI when it runs there.
render_report() {
  [ -f "$REPORT" ] || return 0
  local args=(
    --checks "$CHECKS"
    --source "$WORK/source.txt"
    --mysql "$WORK/mysql.txt"
    --postgresql "$WORK/postgresql.txt"
    --workload "$WORKLOAD"
    --capture-status "$WORK/capture-status.json"
    --sink-status "$WORK/sink-status.json"
    --sink2-status "$WORK/sink2-status.json"
    --pg-status "$WORK/pg-status.json"
    --capture-log "$WORK/capture.log"
    --sink-log "$WORK/sink-mysql.log"
    --sink2-log "$WORK/sink-mysql-2.log"
    --pg-log "$WORK/sink-postgresql.log"
    --out "$WORK/report.md"
  )
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    args+=(--summary "$GITHUB_STEP_SUMMARY")
  fi
  python3 "$REPORT" "${args[@]}" >/dev/null 2>&1 || true
}

# The workload of the test: it goes into the report. It is written again when the state of the
# test changes, so that a run that fails half way still describes what it did.
write_workload() {
  local published source_rows
  published=$(json_get "localhost:$PORT/status" published)
  source_rows=0
  if [ -f "$WORK/source.txt" ]; then
    source_rows=$(grep -c . "$WORK/source.txt" || true)
  fi
  {
    echo "db=$DB"
    echo "table=$TABLE"
    echo "nopk_table=$NOPK_TABLE"
    echo "cjk_table=$CJK_TABLE"
    echo "dest=$DEST"
    echo "rows=$ROWS"
    echo "nopk_rows=$NOPK_ROWS"
    echo "cjk_rows=$CJK_ROWS"
    echo "expected=${EXPECTED:-0}"
    echo "handled=$(group_handled)"
    echo "poisoned=$(group_poisoned)"
    echo "published=${published:-0}"
    echo "source_rows=$source_rows"
    echo "group=$GROUP_MYSQL"
    echo "group_members=2"
    echo "group_rows=$GROUP_ROWS"
  } > "$WORKLOAD"
}

cleanup() {
  set +e
  save_status
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  if [ "$OWN_TABLE" = "1" ]; then
    mysql_root "$DB" -e "DROP TABLE IF EXISTS $TABLE; DROP TABLE IF EXISTS $NOPK_TABLE; DROP TABLE IF EXISTS $CJK_TABLE;" >/dev/null 2>&1 || true
  fi
  if [ "$OWN_DEST" = "1" ]; then
    mysql_root -e "DROP DATABASE IF EXISTS $DEST;" >/dev/null 2>&1 || true
    psql_root -c "DROP SCHEMA IF EXISTS \"$DEST\" CASCADE;" >/dev/null 2>&1 || true
  fi
  render_report
}
trap cleanup EXIT

# The working directory: it holds the logs, the snapshots of the rows, the file of the checks and
# the report. It is created before the preconditions, so that a run that fails right away still
# leaves a report behind.
rm -rf "$WORK"
mkdir -p "$LIB_JDBC" "$LIB_PG" "$LIB_CAPTURE"
: > "$CHECKS"

# The client of MySQL: the password is in the environment, so that the client does not warn
# about it on the command line.
#
# The client always speaks UTF-8, and it says it with a statement: the option
# --default-character-set=utf8mb4 is not enough, because the client of MySQL 8.0 asks for the
# collation of its own utf8mb4 (utf8mb4_0900_ai_ci), and a server of MySQL 5.7 does not know it
# - the client then stays in latin1, the default of that server, and the text of the rows is
# written twice encoded. The statement names the charset, so that the server resolves it to the
# collation it knows.
mysql_root() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The client of PostgreSQL: the binary of the host when it is installed, the one of the
# container otherwise (the image of PostgreSQL always carries it).
psql_root() {
  if command -v psql >/dev/null 2>&1; then
    PGPASSWORD="$PG_PASSWORD" psql -v ON_ERROR_STOP=1 -h "$PG_HOST" -p "$PG_PORT" \
      -U "$PG_USER" -d "$PG_DATABASE" "$@"
  else
    docker exec -i -e PGPASSWORD="$PG_PASSWORD" "$PG_CONTAINER" psql -v ON_ERROR_STOP=1 \
      -h 127.0.0.1 -p "$PG_PORT" -U "$PG_USER" -d "$PG_DATABASE" "$@"
  fi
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

# The status of the readiness of a process: ready_code <port>
#
# The liveness (/health) always answers 200: it only tells that the process is alive. The
# readiness (/ready) answers 200 when the process can do its work and 503 when it cannot.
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

# The number of the messages that a sink handled: handled_count <port>
handled_count() {
  local count
  count=$(json_get "localhost:$1/status" counters.handled)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Whether a process is still running: sink_alive <pid>
#
# The sink binds its port before it creates its landing: a sink that dies in between (the
# destination is not reachable) leaves the port open for a moment. The liveness of the process
# is what tells the two apart.
sink_alive() {
  [ -n "${1:-}" ] || return 1
  kill -0 "$1" 2>/dev/null
}

# The counter of a sink, empty when the sink is not reachable any more: sink_counter <port> <name>
sink_counter() {
  json_get "localhost:$1/status" "counters.$2"
}

# The number of the messages that the group of the MySQL landing handled: the counters of its
# members are added up, because a message of the group is handled by exactly one of them.
#
# The counter of a member that is gone is the one it had reached when it died: the sum of the
# group must not fall when a member is killed. A member that comes back starts at zero, so the
# count it had before is kept aside and the count of the new process is added to it.
group_handled() {
  local first second count
  count=$(sink_counter "$SINK_PORT" handled)
  first=$(( SINK1_HANDLED + ${count:-0} ))
  count=$(sink_counter "$SINK2_PORT" handled)
  second=$(( SINK2_HANDLED + ${count:-0} ))
  echo "$(( first + second ))"
}

# The number of the messages that the group of the MySQL landing could not decode: the counters
# of its members are added up (the message that cannot be decoded is delivered to one of them
# only, so the counter of the other one stays at zero).
group_poisoned() {
  local first second count
  count=$(sink_counter "$SINK_PORT" poisoned)
  first=$(( SINK1_POISONED + ${count:-0} ))
  count=$(sink_counter "$SINK2_PORT" poisoned)
  second=$(( SINK2_POISONED + ${count:-0} ))
  echo "$(( first + second ))"
}

# Remembers the counters of a member of the group of the MySQL landing before it is killed:
# remember_member <1|2> <port>
remember_member() {
  local which="$1" port="$2" handled poisoned
  handled=$(sink_counter "$port" handled)
  poisoned=$(sink_counter "$port" poisoned)
  if [ "$which" = "1" ]; then
    SINK1_HANDLED=$(( SINK1_HANDLED + ${handled:-0} ))
    SINK1_POISONED=$(( SINK1_POISONED + ${poisoned:-0} ))
  else
    SINK2_HANDLED=$(( SINK2_HANDLED + ${handled:-0} ))
    SINK2_POISONED=$(( SINK2_POISONED + ${poisoned:-0} ))
  fi
}

# The number of the messages that a sink could not decode: poisoned_count <port>
poisoned_count() {
  local count
  count=$(json_get "localhost:$1/status" counters.poisoned)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Waits until a sink counted at least <want> changes that it skipped (the changes that could not
# be landed): wait_for_skipped <port> <want> <timeout>
wait_for_skipped() {
  local port="$1" want="$2" timeout="$3"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local count
    count=$(sink_counter "$port" skipped)
    if [ -n "$count" ] && [ "$count" -ge "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until a sink counted more than <want> changes that it skipped (the changes that could
# not be landed): wait_for_skipped_over <port> <want> <timeout>
wait_for_skipped_over() {
  local port="$1" want="$2" timeout="$3"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local count
    count=$(sink_counter "$port" skipped)
    if [ -n "$count" ] && [ "$count" -gt "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until a sink handled more than <want> messages: wait_for_handled_over <port> <want>
# <timeout>
wait_for_handled_over() {
  local port="$1" want="$2" timeout="$3"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local count
    count=$(sink_counter "$port" handled)
    if [ -n "$count" ] && [ "$count" -gt "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The number of the messages that the capture wrote into the queue: published_count
published_count() {
  local count
  count=$(json_get "localhost:$PORT/status" published)
  [ -n "$count" ] || count=0
  echo "$count"
}

# Waits until the capture published at least <want> messages: wait_for_published <want> <timeout>
wait_for_published() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(published_count)" -ge "$want" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# The position that a sink committed for a topic: committed_position <port> <topic>
#
# The Redis Streams have no offset: the position of a stream is the id of the last entry that
# was acknowledged ("1700000000000-0"). What comes out is the millisecond part of it, so that
# it can be compared with the id of a message.
committed_position() {
  json_get "localhost:$1/offsets" positions | python3 -c '
import json, sys
topic = sys.argv[1]
try:
    data = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
value = data.get(topic) if isinstance(data, dict) else None
if not isinstance(value, str) or not value:
    print("")
    sys.exit(0)
first = value.split(",")[0]
if ":" in first:
    # "partition:offset" (Kafka) or "queueId:offset" (RocketMQ)
    first = first.split(":")[-1]
ms = first.split("-")[0]
print(ms if ms.isdigit() else "")
' "$2" 2>/dev/null || true
}

# Writes a message into a stream of the queue: redis_xadd <key> <body> [name=value ...]
# The id of the new entry comes out.
redis_xadd() {
  local key="$1" body="$2"
  shift 2
  local args=(xadd --host "$REDIS_HOST" --port "$REDIS_PORT" --key "$key" --body "$body")
  local header
  for header in "$@"; do
    args+=(--header "$header")
  done
  python3 "$REDIS_SCRIPT" "${args[@]}" 2>/dev/null || true
}

# Writes a message with a key into a stream of the queue:
# redis_xadd_keyed <key> <message-key> <body> [name=value ...]
# The id of the new entry comes out.
redis_xadd_keyed() {
  local key="$1" message_key="$2" body="$3"
  shift 3
  local args=(xadd --host "$REDIS_HOST" --port "$REDIS_PORT" --key "$key" --body "$body"
              --message-key "$message_key")
  local header
  for header in "$@"; do
    args+=(--header "$header")
  done
  python3 "$REDIS_SCRIPT" "${args[@]}" 2>/dev/null || true
}

# The value of a field of the newest entry of a stream that carries it:
# stream_field <key> <field>
# The value comes out, empty when no entry carries the field.
stream_field() {
  python3 "$REDIS_SCRIPT" stream --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$1" --field "$2" 2>/dev/null | tail -1
}

# Reads the entries of a stream as a member of a consumer group: the entries are delivered to the
# consumer and stay in the pending list of the group, they are not acknowledged.
#
# It stands for a consumer that read the entries and died before it could acknowledge them: the
# entries stay pending until another member of the group claims them.
#
# The ids of the entries that were read come out, one per line.
redis_xreadgroup() {
  local key="$1" group="$2" consumer="$3" count="$4"
  python3 "$REDIS_SCRIPT" xreadgroup --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$key" --group "$group" --consumer "$consumer" --count "$count" 2>/dev/null || true
}

# Inserts <count> rows of the source and waits until the capture published them:
# publish_rows <count> <tag>
#
# The rows are new ones: a row that two members of the group write would not have a defined
# order in the destination.
publish_rows() {
  local count="$1" tag="$2" i values=""
  local published
  published=$(published_count)
  for i in $(seq 1 "$count"); do
    [ -n "$values" ] && values="$values,"
    values="$values('$tag-$i',$i.0000,$i,NULL)"
  done
  mysql_root "$DB" -e "INSERT INTO $TABLE(order_no, amount, qty, note) VALUES $values;"
  wait_for_published $(( published + count )) 60
}

# Publishes <count> rows of the group and checks that the group handled exactly <count> messages
# more: publish_and_check <count> <tag> <before> <what>
#
# The group handles a message once and only once, so the sum of the counters of its members grows
# by the number of the messages that were published.
publish_and_check() {
  local count="$1" tag="$2" before="$3" what="$4" after
  publish_rows "$count" "$tag"
  if ! wait_for_group_handled $(( before + count )) 60; then
    fail "$what" "the group handled $(group_handled) messages instead of the $(( before + count )) of the workload"
    return 1
  fi
  after=$(group_handled)
  if [ "$after" = "$(( before + count ))" ]; then
    pass "$what" "the group handled $after messages"
    return 0
  fi
  fail "$what" "the group handled $after messages instead of the $(( before + count )) of the workload"
  return 1
}

# The topics that a sink committed the offsets of: the JSON of the offsets goes in, the names of
# the topics come out.
offset_topics() {
  python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
if isinstance(data, dict):
    print(", ".join(sorted(data.keys())))
'
}

# Waits until the two sinks handled at least <want> messages: wait_for_handled <want> <timeout>
#
# A sink that dies does not handle anything: waiting for it would wait for nothing, and the
# error of the wait would hide the reason of the death. The code 2 says that a sink died, and
# SINK_DEAD_LOG holds the log of the one that died.
wait_for_handled() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(group_handled)" -ge "$want" ] \
       && [ "$(handled_count "$PG_SINK_PORT")" -ge "$want" ]; then
      return 0
    fi
    if ! sink_alive "$SINK_PID"; then
      SINK_DEAD_LOG="$WORK/sink-mysql.log"
      return 2
    fi
    if ! sink_alive "$PG_SINK_PID"; then
      SINK_DEAD_LOG="$WORK/sink-postgresql.log"
      return 2
    fi
    sleep 1
  done
  return 1
}

# Waits until the group of the MySQL landing handled at least <want> messages and its counter
# does not move anymore: wait_for_group_handled <want> <timeout>
wait_for_group_handled() {
  local want="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout )) last=-1 stable=0 count
  while [ "$(date +%s)" -lt "$deadline" ]; do
    count=$(group_handled)
    if [ "$count" = "$last" ] && [ "$count" -ge "$want" ]; then
      stable=$(( stable + 1 ))
      [ "$stable" -ge 2 ] && return 0
    else
      stable=0
      last="$count"
    fi
    sleep 1
  done
  return 1
}

# The number of the entries of the group that have been delivered to one of its members and have
# not been acknowledged yet: the entries of a member that died wait there until another member
# claims them.
group_pending() {
  local count
  count=$(python3 "$REDIS_SCRIPT" xpending --host "$REDIS_HOST" --port "$REDIS_PORT" \
    --key "$REDIS_PREFIX$MAIN_TOPIC" --group "$GROUP_MYSQL" 2>/dev/null || true)
  case "$count" in
    ''|*[!0-9]*) echo 0 ;;
    *) echo "$count" ;;
  esac
}

# Waits until the group has no entry that waits for its acknowledgement:
# wait_for_group_pending <timeout>
wait_for_group_pending() {
  local timeout="$1"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(group_pending)" = "0" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Waits until the port does not take a connection any more:
# wait_for_port_free <port> <timeout>
wait_for_port_free() {
  local port="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if ! port_open 127.0.0.1 "$port"; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Starts the sink of the MySQL landing:
# start_sink_mysql <port> <log> <instance-id> [consumer]
#
# The name of the consumer inside the group is left out when it is not given: the sink then names
# itself after the group, the host and its process, so that every member of the group is a
# consumer of its own.
start_sink_mysql() {
  local port="$1" logfile="$2" instance="$3" consumer="${4:-}"
  local args=(
    --server.port="$port"
    --cdc.sink.mq.type=redis
    --cdc.sink.mq.options.host="$REDIS_HOST"
    --cdc.sink.mq.options.port="$REDIS_PORT"
    --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX"
    --cdc.sink.mq.env=PROD
    --cdc.sink.mq.group-id="$GROUP_MYSQL"
    --cdc.sink.mq.topic-pattern="$TOPIC_PATTERN"
    --cdc.sink.mq.options.claim-min-idle-ms="$CLAIM_MIN_IDLE_MS"
    --cdc.sink.sink.type=jdbc
    "--cdc.sink.sink.options.url=$MYSQL_URL"
    "--cdc.sink.sink.options.username=$MYSQL_ROOT_USER"
    "--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD"
    "--cdc.sink.sink.options.schema=$DEST"
    --cdc.sink.dead-letter-dir="$DEAD_LETTER"
    --cdc.sink.poison-policy="$POISON_POLICY"
    --cdc.sink.landing-policy="$LANDING_POLICY"
    --cdc.sink.instance-id="$instance"
  )
  if [ -n "$consumer" ]; then
    args+=(--cdc.sink.mq.options.consumer-name="$consumer")
  fi
  CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_JDBC" "$SINK_LAUNCHER" "${args[@]}" >> "$logfile" 2>&1 &
  SINK_STARTED_PID=$!
  # the sink is killed on purpose in the phases of the group: the shell must not report the
  # termination of the job, it is not a failure of the test
  disown "$SINK_STARTED_PID" 2>/dev/null || true
}

# The type of a column of the destination of MySQL: mysql_type <table> <column>
mysql_type() {
  mysql_root -N -B -e "SELECT COLUMN_TYPE FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA='$DEST' AND TABLE_NAME='$1' AND COLUMN_NAME='$2';"
}

# The type of a column of the destination of PostgreSQL: pg_type <table> <column>
pg_type() {
  psql_root -t -A -c "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '$DEST' AND c.relname = '$1' AND a.attname = '$2' AND a.attnum > 0;"
}

# ---------------------------------------------------------------------------
# 0. preconditions
# ---------------------------------------------------------------------------
# The workload of the test goes into the report, before the preconditions: a run that fails right
# away still describes what it was going to do.
write_workload

# A missing precondition is a check that failed: it goes into the file of the checks, so that the
# report of the run says what was missing.
[ -f "$CAPTURE_JAR" ] || { fail "the capture jar is there" "the capture jar is missing: $CAPTURE_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$SINK_JAR" ] || { fail "the sink jar is there" "the sink jar is missing: $SINK_JAR, run './mvnw clean package' first"; exit 1; }
[ -f "$JDBC_JAR" ] || { fail "the JDBC landing is there" "the landing is missing: $JDBC_JAR, run './mvnw clean install' first"; exit 1; }
[ -f "$PG_JAR" ] || { fail "the PostgreSQL landing is there" "the landing is missing: $PG_JAR, run './mvnw clean install' first"; exit 1; }
command -v mysql >/dev/null || { fail "the mysql client is there" "the mysql client is missing"; exit 1; }
command -v curl >/dev/null || { fail "curl is there" "curl is missing"; exit 1; }
command -v python3 >/dev/null || { fail "python3 is there" "python3 is missing"; exit 1; }
if ! command -v psql >/dev/null 2>&1; then
  # the client of PostgreSQL is not installed on the host: the one of the container is used
  command -v docker >/dev/null || { fail "the psql client is there" "the psql client is missing (and there is no docker to run it in a container)"; exit 1; }
  docker inspect "$PG_CONTAINER" >/dev/null 2>&1 \
    || { fail "the psql client is there" "the psql client is missing and the container $PG_CONTAINER is not there"; exit 1; }
fi
mysql_root -e "SELECT 1" >/dev/null || { fail "MySQL is reachable" "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT"; exit 1; }
psql_root -c "SELECT 1" >/dev/null || { fail "PostgreSQL is reachable" "PostgreSQL is not reachable on $PG_HOST:$PG_PORT"; exit 1; }
port_open "$REDIS_HOST" "$REDIS_PORT" || { fail "the Redis is reachable" "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT"; exit 1; }
pass "the preconditions are met" "MySQL, PostgreSQL and Redis are reachable"

# The destination is dropped at the end of the test when the test created it
if [ "$(mysql_root -N -B -e "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$DEST';")" = "0" ] \
   && [ "$(psql_root -t -A -c "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='$DEST';")" = "0" ]; then
  OWN_DEST=1
fi

# ---------------------------------------------------------------------------
# 1. the fixture
# ---------------------------------------------------------------------------
log "preparing the source database"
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
CREATE DATABASE IF NOT EXISTS $DB;

DROP TABLE IF EXISTS $DB.$TABLE;
CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note VARCHAR(64) NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS $DB.$NOPK_TABLE;
CREATE TABLE $DB.$NOPK_TABLE (
  tag VARCHAR(32) NOT NULL,
  payload VARCHAR(128) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS $DB.$CJK_TABLE;
CREATE TABLE $DB.$CJK_TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  lang VARCHAR(16) NOT NULL,
  txt VARCHAR(64) NOT NULL,
  gbk_txt VARCHAR(64) CHARACTER SET gbk NOT NULL,
  latin_txt VARCHAR(64) CHARACTER SET latin1 NOT NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 2. the add-ons of the landings and of the message queue
# ---------------------------------------------------------------------------
# The landings are not built into the sink, and the implementation of the message queue is not
# built into it either: the jars are dropped into the lib/ directory, the launcher puts that
# directory on the classpath.
log "installing the landings and the message queue"
cp "$JDBC_JAR" "$LIB_JDBC/"
cp "$PG_JAR" "$LIB_PG/"
cp "$MQ_JAR" "$LIB_JDBC/"
cp "$MQ_JAR" "$LIB_PG/"
cp "$MQ_JAR" "$LIB_CAPTURE/"
info "$(basename "$JDBC_JAR") -> $LIB_JDBC"
info "$(basename "$PG_JAR") -> $LIB_PG"
info "$(basename "$MQ_JAR") -> $LIB_JDBC, $LIB_PG, $LIB_CAPTURE"

# ---------------------------------------------------------------------------
# 3. the capture and the two sinks
# ---------------------------------------------------------------------------
log "starting the capture (mq=redis)"
CDC_JAR="$CAPTURE_JAR" CDC_LIB="$LIB_CAPTURE" "$CAPTURE_LAUNCHER" \
  --server.port="$PORT" \
  --cdc.capture.mysql.host="$MYSQL_HOST" \
  --cdc.capture.mysql.port="$MYSQL_PORT" \
  --cdc.capture.mysql.username="$CDC_USER" \
  --cdc.capture.mysql.password="$CDC_PASSWORD" \
  --cdc.capture.mysql.server-id=10001 \
  --cdc.capture.mysql.include-databases="$DB" \
  --cdc.capture.mq.type=redis \
  --cdc.capture.mq.env=PROD \
  --cdc.capture.mq.options.host="$REDIS_HOST" \
  --cdc.capture.mq.options.port="$REDIS_PORT" \
  --cdc.capture.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.capture.offset-options.path="$WORK/offset.json" \
  > "$WORK/capture.log" 2>&1 &
CAPTURE_PID=$!
PIDS+=("$CAPTURE_PID")

log "starting the sink of the MySQL landing (sink=jdbc)"
# The DDL of the source is not applied: the table of the destination is built out of the schema
# of the source (the cdc.schema header), the way the Debezium JDBC sink does it.
#
# The sink is started by a function, because the group of the MySQL landing starts it again and
# again: a member of the group that comes back has to be a member of the group too.
start_sink_mysql "$SINK_PORT" "$WORK/sink-mysql.log" "sink-e2e-mysql"
SINK_PID=$SINK_STARTED_PID
PIDS+=("$SINK_PID")

log "starting the sink of the PostgreSQL landing (sink=postgresql)"
# The DDL of the source is applied: the statement of MySQL is translated into the statement of
# PostgreSQL.
CDC_JAR="$SINK_JAR" CDC_LIB="$LIB_PG" "$SINK_LAUNCHER" \
  --server.port="$PG_SINK_PORT" \
  --cdc.sink.mq.type=redis \
  --cdc.sink.mq.options.host="$REDIS_HOST" \
  --cdc.sink.mq.options.port="$REDIS_PORT" \
  --cdc.sink.mq.options.key-prefix="$REDIS_PREFIX" \
  --cdc.sink.mq.env=PROD \
  --cdc.sink.mq.group-id="$GROUP_PG" \
  --cdc.sink.mq.topic-pattern="$TOPIC_PATTERN" \
  --cdc.sink.mq.options.claim-min-idle-ms="$CLAIM_MIN_IDLE_MS" \
  --cdc.sink.sink.type=postgresql \
  "--cdc.sink.sink.options.url=$PG_URL" \
  --cdc.sink.sink.options.username="$PG_USER" \
  --cdc.sink.sink.options.password="$PG_PASSWORD" \
  --cdc.sink.sink.options.schema="$DEST" \
  --cdc.sink.sink.options.apply-ddl=true \
  --cdc.sink.dead-letter-dir="$DEAD_LETTER" \
  --cdc.sink.poison-policy="$POISON_POLICY" \
  --cdc.sink.landing-policy="$LANDING_POLICY" \
  --cdc.sink.instance-id=sink-e2e-postgresql \
  > "$WORK/sink-postgresql.log" 2>&1 &
PG_SINK_PID=$!
PIDS+=("$PG_SINK_PID")

# the capture has to be connected and the sinks have to be running
DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  CONNECTED=$(json_get "localhost:$PORT/status" connected)
  RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
  PG_RUNNING=$(json_get "localhost:$PG_SINK_PORT/status" running)
  [ "$CONNECTED" = "True" ] && [ "$RUNNING" = "True" ] && [ "$PG_RUNNING" = "True" ] && break
  sleep 1
done
CONNECTED=$(json_get "localhost:$PORT/status" connected)
RUNNING=$(json_get "localhost:$SINK_PORT/status" running)
PG_RUNNING=$(json_get "localhost:$PG_SINK_PORT/status" running)
[ "$CONNECTED" = "True" ] || { fail "the capture did not connect to MySQL" "the capture is not connected to $MYSQL_HOST:$MYSQL_PORT"; tail -20 "$WORK/capture.log" >&2; exit 1; }
[ "$RUNNING" = "True" ] || { fail "the sink of MySQL did not start" "the sink of MySQL is not running"; tail -20 "$WORK/sink-mysql.log" >&2; exit 1; }
[ "$PG_RUNNING" = "True" ] || { fail "the sink of PostgreSQL did not start" "the sink of PostgreSQL is not running"; tail -20 "$WORK/sink-postgresql.log" >&2; exit 1; }
pass "the capture and the two sinks are running" "the capture is connected to $MYSQL_HOST:$MYSQL_PORT"

# the readiness of the processes: they answer 200 on /ready when they can do their work
if wait_for_ready "$PORT" 60; then
  pass "the capture is ready" "the capture answers 200 on /ready"
else
  fail "the capture is not ready" "$(json_get "localhost:$PORT/ready" reason)"
fi
if wait_for_ready "$SINK_PORT" 60; then
  pass "the sink of MySQL is ready" "the sink answers 200 on /ready"
else
  fail "the sink of MySQL is not ready" "$(json_get "localhost:$SINK_PORT/ready" reason)"
fi
if wait_for_ready "$PG_SINK_PORT" 60; then
  pass "the sink of PostgreSQL is ready" "the sink answers 200 on /ready"
else
  fail "the sink of PostgreSQL is not ready" "$(json_get "localhost:$PG_SINK_PORT/ready" reason)"
fi

# the type of the queue and the discovered implementations
MQ_TYPE=$(json_get "localhost:$PORT/status" mq.type)
SINK_TYPE=$(json_get "localhost:$SINK_PORT/status" sink.type)
PG_SINK_TYPE=$(json_get "localhost:$PG_SINK_PORT/status" sink.type)
[ "$MQ_TYPE" = "redis" ] && pass "the capture uses the Redis implementation" \
                       "the queue is $MQ_TYPE on $REDIS_HOST:$REDIS_PORT" \
                       || fail "the capture uses $MQ_TYPE" "the queue is $MQ_TYPE"
[ "$SINK_TYPE" = "jdbc" ] && pass "the sink of MySQL uses the JDBC landing" \
                         "the landing is $SINK_TYPE" \
                         || fail "the sink of MySQL uses $SINK_TYPE" "the landing is $SINK_TYPE"
[ "$PG_SINK_TYPE" = "postgresql" ] && pass "the sink of PostgreSQL uses the PostgreSQL landing" \
                                   "the landing is $PG_SINK_TYPE" \
                                   || fail "the sink of PostgreSQL uses $PG_SINK_TYPE" "the landing is $PG_SINK_TYPE"
SINKS=$(json_get "localhost:$SINK_PORT/status" spi.sinks)
case "$SINKS" in
  *jdbc*) pass "the JDBC landing is discovered by the SPI" "$SINKS" ;;
  *) fail "the JDBC landing was not discovered: $SINKS" "$SINKS" ;;
esac
PG_SINKS=$(json_get "localhost:$PG_SINK_PORT/status" spi.sinks)
case "$PG_SINKS" in
  *postgresql*) pass "the PostgreSQL landing is discovered by the SPI" "$PG_SINKS" ;;
  *) fail "the PostgreSQL landing was not discovered: $PG_SINKS" "$PG_SINKS" ;;
esac

# ---------------------------------------------------------------------------
# 4. the workload
# ---------------------------------------------------------------------------
log "inserting the rows"
VALUES=""
for i in $(seq -w 1 "$ROWS"); do
  [ -n "$VALUES" ] && VALUES="$VALUES,"
  if [ "$i" = "01" ]; then
    VALUES="$VALUES('SINK-$i',$i.0000,$i,NULL)"
  else
    VALUES="$VALUES('SINK-$i',$i.0000,$i,'note-$i')"
  fi
done
mysql_root "$DB" -e "INSERT INTO $TABLE(order_no, amount, qty, note) VALUES $VALUES;"

log "updating a row"
mysql_root "$DB" -e "UPDATE $TABLE SET amount=999.0000, note='updated' WHERE order_no='SINK-02';"

log "changing the primary key of a row"
# the row of the old primary key has to be removed by the landing: without the image before the
# change it would stay next to the row of the new primary key
OLD_PK=$(mysql_root -N -B "$DB" -e "SELECT id FROM $TABLE WHERE order_no='SINK-04';")
NEW_PK=$(( OLD_PK + 1000 ))
mysql_root "$DB" -e "UPDATE $TABLE SET id=$NEW_PK WHERE order_no='SINK-04';"

log "deleting a row"
mysql_root "$DB" -e "DELETE FROM $TABLE WHERE order_no='SINK-03';"

log "inserting the rows of the table without a primary key"
NOPK_VALUES=""
for i in $(seq 1 "$NOPK_ROWS"); do
  [ -n "$NOPK_VALUES" ] && NOPK_VALUES="$NOPK_VALUES,"
  if [ "$i" = "$NOPK_ROWS" ]; then
    NOPK_VALUES="$NOPK_VALUES('tag-$i',NULL)"
  else
    NOPK_VALUES="$NOPK_VALUES('tag-$i','payload-$i')"
  fi
done
mysql_root "$DB" -e "INSERT INTO $NOPK_TABLE(tag, payload) VALUES $NOPK_VALUES;"

log "updating a row of the table without a primary key"
# the identity of a row of that table is the whole row: the update changes it, so the row of the
# old identity has to be removed by the landing, the new one has to take its place
mysql_root "$DB" -e "UPDATE $NOPK_TABLE SET payload='payload-2-updated' WHERE tag='tag-2';"

log "inserting the rows of the text of the Asian languages"
# The text of the first column is utf8mb4 (the Chinese, the Japanese and the Korean, and the
# emoji that are outside the Basic Multilingual Plane), the text of the second one is gbk and
# the text of the third one is latin1: the bytes of those two columns are not valid UTF-8, so a
# capture that decodes every text as UTF-8 loses them (they land as U+FFFD).
#
# The client is told to speak utf8mb4 (see mysql_root), so that the literals of the statement are
# the text of the script: the server converts them into the charset of the column that receives
# them.
mysql_root "$DB" -e "
  INSERT INTO $CJK_TABLE(lang, txt, gbk_txt, latin_txt) VALUES
    ('zh','中文测试-订单-张三','中文订单','café'),
    ('ja','日本語テスト-注文-田中','日本订单','naïve'),
    ('ko','한국어테스트-주문-김','韩国订单','résumé'),
    ('emoji','emoji-😀-🚀-𝄞','表情符号','±');"

log "adding a column to the table of the source"
mysql_root "$DB" -e "ALTER TABLE $TABLE ADD COLUMN extra VARCHAR(32) NULL;"
mysql_root "$DB" -e "UPDATE $TABLE SET extra='extra-1' WHERE order_no='SINK-01';"

# the rows, the update, the update that changes the primary key, the delete, the rows of the table
# without a primary key, the update of one of them, the rows of the text of the Asian languages,
# the DDL and the update that follows it
EXPECTED=$(( ROWS + 1 + 1 + 1 + NOPK_ROWS + 1 + CJK_ROWS + 1 + 1 ))
info "the test waits for $EXPECTED messages"
write_workload

if wait_for_handled "$EXPECTED" 180; then
  pass "the two sinks handled the $EXPECTED messages" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $EXPECTED"
else
  rc=$?
  if [ "$rc" = "2" ]; then
    # the sink died: the reason is in its log, and it is the reason of the failure of the
    # test (not the number of the messages it handled)
    fail "a sink died" \
         "the sink died before it handled the messages: $(tail -5 "$SINK_DEAD_LOG" 2>/dev/null | tr '\n' ' ')"
  else
    fail "the sink of MySQL handled $(handled_count "$SINK_PORT") and the sink of PostgreSQL handled $(handled_count "$PG_SINK_PORT") of the $EXPECTED messages" \
         "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $EXPECTED"
  fi
  tail -30 "$WORK/sink-mysql.log" >&2
  tail -30 "$WORK/sink-postgresql.log" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# 5. a message that cannot be decoded (the poison message)
# ---------------------------------------------------------------------------
# The message is written into the stream of the table directly: its body is not a change of this
# protocol, so the sink cannot decode it. Such a message is broken for good, so retrying it never
# succeeds and it must not block the partition: the message that is published behind it has to
# land all the same.
log "publishing a message that cannot be decoded"
POISON_BODY="this is not a change of this protocol"

# the message before the poison message: it makes sure that the poison message is in the middle
# of the stream and not at its end
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='before-poison' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message before the poison message is published"
else
  fail "the capture published the message before the poison message" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

POISON_ID=$(redis_xadd "$REDIS_PREFIX$MAIN_TOPIC" "$POISON_BODY" "cdc.db=$DB" "cdc.table=$TABLE")
if [ -n "$POISON_ID" ]; then
  info "the message that cannot be decoded is $POISON_ID"
else
  fail "the message that cannot be decoded was published" \
       "the message could not be written into the stream of $MAIN_TOPIC"
fi
POISON_MS=${POISON_ID%%-*}

# the message behind the poison message: it lands only when the partition is not blocked
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='after-poison' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message behind the poison message is published"
else
  fail "the capture published the message behind the poison message" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

# the sinks have to handle the two messages: the one before the poison message and the one behind
# it (the poison message itself is skipped, it is not landed)
if wait_for_handled $(( EXPECTED + 2 )) 120; then
  pass "the sinks handled the messages around the message that cannot be decoded" \
       "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $(( EXPECTED + 2 ))"
else
  rc=$?
  if [ "$rc" = "2" ]; then
    fail "a sink died" \
         "the sink died before it handled the messages: $(tail -5 "$SINK_DEAD_LOG" 2>/dev/null | tr '\n' ' ')"
  else
    fail "the sinks did not handle the messages around the message that cannot be decoded" \
         "MySQL: $(handled_count "$SINK_PORT"), PostgreSQL: $(handled_count "$PG_SINK_PORT") of $(( EXPECTED + 2 )): the partition is blocked by the message that cannot be decoded"
  fi
fi

# the message that cannot be decoded is counted
MYSQL_POISONED=$(poisoned_count "$SINK_PORT")
PG_POISONED=$(poisoned_count "$PG_SINK_PORT")
[ "$MYSQL_POISONED" -ge 1 ] && pass "the sink of MySQL counted the message that could not be decoded" \
                            "$MYSQL_POISONED messages" \
                            || fail "the sink of MySQL counted no message that could not be decoded" \
                                    "$MYSQL_POISONED messages"
[ "$PG_POISONED" -ge 1 ] && pass "the sink of PostgreSQL counted the message that could not be decoded" \
                         "$PG_POISONED messages" \
                         || fail "the sink of PostgreSQL counted no message that could not be decoded" \
                                 "$PG_POISONED messages"

# the message that cannot be decoded is in the dead letter, so that it is not lost
DEAD_FILES=$(find "$DEAD_LETTER" -type f -name '*.json' 2>/dev/null | wc -l || true)
DEAD_CONTENT=$(cat "$DEAD_LETTER"/*.json 2>/dev/null || true)
if [ "$DEAD_FILES" -ge 1 ] && printf '%s' "$DEAD_CONTENT" | grep -q "$POISON_BODY"; then
  pass "the message that could not be decoded is in the dead letter" \
       "$DEAD_FILES files in $DEAD_LETTER"
else
  fail "the message that could not be decoded is not in the dead letter" \
       "$DEAD_FILES files in $DEAD_LETTER"
fi

# the position moved past the message that could not be decoded: the partition is not blocked
MYSQL_POSITION=$(committed_position "$SINK_PORT" "$MAIN_TOPIC")
PG_POSITION=$(committed_position "$PG_SINK_PORT" "$MAIN_TOPIC")
if [ -n "$MYSQL_POSITION" ] && [ -n "$POISON_MS" ] && [ "$MYSQL_POSITION" -ge "$POISON_MS" ]; then
  pass "the sink of MySQL committed its position past the message that could not be decoded" \
       "the position is $MYSQL_POSITION, the message was $POISON_ID"
else
  fail "the sink of MySQL did not commit its position past the message that could not be decoded" \
       "the position is $MYSQL_POSITION, the message was $POISON_ID"
fi
if [ -n "$PG_POSITION" ] && [ -n "$POISON_MS" ] && [ "$PG_POSITION" -ge "$POISON_MS" ]; then
  pass "the sink of PostgreSQL committed its position past the message that could not be decoded" \
       "the position is $PG_POSITION, the message was $POISON_ID"
else
  fail "the sink of PostgreSQL did not commit its position past the message that could not be decoded" \
       "the position is $PG_POSITION, the message was $POISON_ID"
fi

# the message behind the poison message landed: the note of the row is the one of the last update
MYSQL_NOTE=$(mysql_root -N -B "$DEST" -e "SELECT note FROM $TABLE WHERE order_no='SINK-01';")
PG_NOTE=$(psql_root -t -A -c "SELECT note FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-01';")
[ "$MYSQL_NOTE" = "after-poison" ] && pass "the message behind the message that could not be decoded landed in MySQL" \
                                        "the note is $MYSQL_NOTE" \
                                    || fail "the message behind the message that could not be decoded did not land in MySQL" \
                                            "the note is $MYSQL_NOTE"
[ "$PG_NOTE" = "after-poison" ] && pass "the message behind the message that could not be decoded landed in PostgreSQL" \
                                 "the note is $PG_NOTE" \
                                 || fail "the message behind the message that could not be decoded did not land in PostgreSQL" \
                                         "the note is $PG_NOTE"
write_workload

# ---------------------------------------------------------------------------
# 6. a change that cannot be landed
# ---------------------------------------------------------------------------
# The change is written into the stream of the table directly, the way the poison message is: it
# is a change of this protocol (the sink decodes it), but its value does not fit the column of
# the destination (the column of the source is a VARCHAR(64) and the value is longer), so it can
# never land. Such a change is broken for good, so retrying it never succeeds and it must not
# block the partition: the change that is published behind it has to land all the same.
#
# The sinks run with the policy 'skip' (cdc.sink.landing-policy): the change goes to the dead
# letter, the rest of the batch is landed and the offset is committed.
log "publishing a change that cannot be landed"

# the schema of the source: the change has to carry it, otherwise the sink does not know the
# type of the column of the destination (and it would build a column that fits the value)
SOURCE_SCHEMA=$(stream_field "$REDIS_PREFIX$MAIN_TOPIC" "cdc.schema")
if [ -n "$SOURCE_SCHEMA" ]; then
  info "the schema of the source was read"
else
  fail "the schema of the source was read" \
       "the stream $REDIS_PREFIX$MAIN_TOPIC carries no cdc.schema header"
fi

# a value that is longer than the column of the destination (VARCHAR(64))
LONG_VALUE=$(python3 -c "print('x' * 200)")
NOW_MS=$(date +%s)000
BAD_BODY="{\"op\":0,\"row\":{\"id\":900001,\"order_no\":\"SINK-BAD\",\"amount\":0,\"qty\":0,\"note\":\"$LONG_VALUE\",\"__cdc_f_ts\":$NOW_MS}}"
BAD_ID=$(redis_xadd_keyed "$REDIS_PREFIX$MAIN_TOPIC" "SINK-BAD-900001" "$BAD_BODY" \
  "cdc.db=$DB" "cdc.table=$TABLE" "cdc.ts=$NOW_MS" "cdc.schema=$SOURCE_SCHEMA")
if [ -n "$BAD_ID" ]; then
  info "the change that cannot be landed is $BAD_ID"
else
  fail "the change that cannot be landed was published" \
       "the change could not be written into the stream of $MAIN_TOPIC"
fi
BAD_MS=${BAD_ID%%-*}

# the sinks have to skip it: the counter of the skipped changes grows
if wait_for_skipped "$SINK_PORT" 1 120 && wait_for_skipped "$PG_SINK_PORT" 1 120; then
  pass "the sinks skipped the change that cannot be landed" \
       "MySQL: $(sink_counter "$SINK_PORT" skipped), PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
else
  fail "the sinks did not skip the change that cannot be landed" \
       "MySQL: $(sink_counter "$SINK_PORT" skipped), PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
fi

# the change is in the dead letter, so that it is not lost: the file holds the change itself, so
# that it can be replayed into the destination once the reason of the failure is gone
DEAD_RECORDS=$(cat "$DEAD_LETTER"/*.json 2>/dev/null | grep -c '"kind" : "record"' || true)
DEAD_BAD=$(cat "$DEAD_LETTER"/*.json 2>/dev/null | grep -c 'SINK-BAD' || true)
if [ "$DEAD_RECORDS" -ge 1 ] && [ "$DEAD_BAD" -ge 1 ]; then
  pass "the change that cannot be landed is in the dead letter" \
       "$DEAD_RECORDS changes in $DEAD_LETTER"
else
  fail "the change that cannot be landed is not in the dead letter" \
       "$DEAD_RECORDS changes in $DEAD_LETTER"
fi

# the position moved past the change that could not be landed: the partition is not blocked
MYSQL_POSITION=$(committed_position "$SINK_PORT" "$MAIN_TOPIC")
PG_POSITION=$(committed_position "$PG_SINK_PORT" "$MAIN_TOPIC")
if [ -n "$MYSQL_POSITION" ] && [ -n "$BAD_MS" ] && [ "$MYSQL_POSITION" -ge "$BAD_MS" ]; then
  pass "the sink of MySQL committed its position past the change that cannot be landed" \
       "the position is $MYSQL_POSITION, the change was $BAD_ID"
else
  fail "the sink of MySQL did not commit its position past the change that cannot be landed" \
       "the position is $MYSQL_POSITION, the change was $BAD_ID"
fi
if [ -n "$PG_POSITION" ] && [ -n "$BAD_MS" ] && [ "$PG_POSITION" -ge "$BAD_MS" ]; then
  pass "the sink of PostgreSQL committed its position past the change that cannot be landed" \
       "the position is $PG_POSITION, the change was $BAD_ID"
else
  fail "the sink of PostgreSQL did not commit its position past the change that cannot be landed" \
       "the position is $PG_POSITION, the change was $BAD_ID"
fi

# the change behind it lands: the note of the row is the one of the last update
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='after-unlandable' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message behind the change that cannot be landed is published"
else
  fail "the capture published the message behind the change that cannot be landed" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

DEADLINE=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  MYSQL_NOTE=$(mysql_root -N -B "$DEST" -e "SELECT note FROM $TABLE WHERE order_no='SINK-01';")
  PG_NOTE=$(psql_root -t -A -c "SELECT note FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-01';")
  [ "$MYSQL_NOTE" = "after-unlandable" ] && [ "$PG_NOTE" = "after-unlandable" ] && break
  sleep 1
done
[ "$MYSQL_NOTE" = "after-unlandable" ] \
  && pass "the message behind the change that cannot be landed landed in MySQL" \
       "the note is $MYSQL_NOTE" \
  || fail "the message behind the change that cannot be landed did not land in MySQL" \
          "the note is $MYSQL_NOTE"
[ "$PG_NOTE" = "after-unlandable" ] \
  && pass "the message behind the change that cannot be landed landed in PostgreSQL" \
       "the note is $PG_NOTE" \
  || fail "the message behind the change that cannot be landed did not land in PostgreSQL" \
          "the note is $PG_NOTE"

# the change that could not be landed is not in the destinations: it was skipped, not written
MYSQL_BAD=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE order_no='SINK-BAD';")
PG_BAD=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-BAD';")
[ "$MYSQL_BAD" = "0" ] && pass "the change that could not be landed is not in MySQL" \
                         "SINK-BAD is not there" \
                      || fail "the change that could not be landed landed in MySQL" \
                             "$MYSQL_BAD rows hold SINK-BAD"
[ "$PG_BAD" = "0" ] && pass "the change that could not be landed is not in PostgreSQL" \
                      "SINK-BAD is not there" \
                   || fail "the change that could not be landed landed in PostgreSQL" \
                          "$PG_BAD rows hold SINK-BAD"
write_workload

# ---------------------------------------------------------------------------
# 7. a change whose value cannot be converted
# ---------------------------------------------------------------------------
# The change is written into the stream of the table directly, the way the change that cannot be
# landed is: the column of the source is a DECIMAL and the value is a text, so the value cannot
# be converted to the type of the column of the destination. Such a change is broken for good:
# the conversion fails in the same way on every attempt, so it must not block the partition
# either: the change that is published behind it has to land all the same.
#
# The sinks run with the policy 'skip' (cdc.sink.landing-policy): the change goes to the dead
# letter, the rest of the batch is landed and the offset is committed.
log "publishing a change whose value cannot be converted"

NOW_MS=$(date +%s)000
CONVERT_BODY="{\"op\":0,\"row\":{\"id\":900002,\"order_no\":\"SINK-CONVERT\",\"amount\":\"not a number\",\"qty\":0,\"note\":\"converted\",\"__cdc_f_ts\":$NOW_MS}}"
CONVERT_ID=$(redis_xadd_keyed "$REDIS_PREFIX$MAIN_TOPIC" "SINK-CONVERT-900002" "$CONVERT_BODY" \
  "cdc.db=$DB" "cdc.table=$TABLE" "cdc.ts=$NOW_MS" "cdc.schema=$SOURCE_SCHEMA")
if [ -n "$CONVERT_ID" ]; then
  info "the change whose value cannot be converted is $CONVERT_ID"
else
  fail "the change whose value cannot be converted was published" \
       "the change could not be written into the stream of $MAIN_TOPIC"
fi
CONVERT_MS=${CONVERT_ID%%-*}

# the sinks have to skip it: the counter of the skipped changes grows
if wait_for_skipped "$SINK_PORT" 2 120 && wait_for_skipped "$PG_SINK_PORT" 2 120; then
  pass "the sinks skipped the change whose value cannot be converted" \
       "MySQL: $(sink_counter "$SINK_PORT" skipped), PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
else
  fail "the sinks did not skip the change whose value cannot be converted" \
       "MySQL: $(sink_counter "$SINK_PORT" skipped), PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
fi

# the change is in the dead letter, so that it is not lost: the file holds the change itself, so
# that it can be replayed into the destination once the reason of the failure is gone
DEAD_CONVERT=$(cat "$DEAD_LETTER"/*.json 2>/dev/null | grep -c 'SINK-CONVERT' || true)
if [ "$DEAD_CONVERT" -ge 1 ]; then
  pass "the change whose value cannot be converted is in the dead letter" \
       "$DEAD_CONVERT changes in $DEAD_LETTER"
else
  fail "the change whose value cannot be converted is not in the dead letter" \
       "$DEAD_CONVERT changes in $DEAD_LETTER"
fi

# the position moved past the change: the partition is not blocked
MYSQL_POSITION=$(committed_position "$SINK_PORT" "$MAIN_TOPIC")
PG_POSITION=$(committed_position "$PG_SINK_PORT" "$MAIN_TOPIC")
if [ -n "$MYSQL_POSITION" ] && [ -n "$CONVERT_MS" ] && [ "$MYSQL_POSITION" -ge "$CONVERT_MS" ]; then
  pass "the sink of MySQL committed its position past the change whose value cannot be converted" \
       "the position is $MYSQL_POSITION, the change was $CONVERT_ID"
else
  fail "the sink of MySQL did not commit its position past the change whose value cannot be converted" \
       "the position is $MYSQL_POSITION, the change was $CONVERT_ID"
fi
if [ -n "$PG_POSITION" ] && [ -n "$CONVERT_MS" ] && [ "$PG_POSITION" -ge "$CONVERT_MS" ]; then
  pass "the sink of PostgreSQL committed its position past the change whose value cannot be converted" \
       "the position is $PG_POSITION, the change was $CONVERT_ID"
else
  fail "the sink of PostgreSQL did not commit its position past the change whose value cannot be converted" \
       "the position is $PG_POSITION, the change was $CONVERT_ID"
fi

# the change behind it lands: the note of the row is the one of the last update
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='after-converted' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message behind the change whose value cannot be converted is published"
else
  fail "the capture published the message behind the change whose value cannot be converted" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

DEADLINE=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  MYSQL_NOTE=$(mysql_root -N -B "$DEST" -e "SELECT note FROM $TABLE WHERE order_no='SINK-01';")
  PG_NOTE=$(psql_root -t -A -c "SELECT note FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-01';")
  [ "$MYSQL_NOTE" = "after-converted" ] && [ "$PG_NOTE" = "after-converted" ] && break
  sleep 1
done
[ "$MYSQL_NOTE" = "after-converted" ] \
  && pass "the message behind the change whose value cannot be converted landed in MySQL" \
       "the note is $MYSQL_NOTE" \
  || fail "the message behind the change whose value cannot be converted did not land in MySQL" \
          "the note is $MYSQL_NOTE"
[ "$PG_NOTE" = "after-converted" ] \
  && pass "the message behind the change whose value cannot be converted landed in PostgreSQL" \
       "the note is $PG_NOTE" \
  || fail "the message behind the change whose value cannot be converted did not land in PostgreSQL" \
          "the note is $PG_NOTE"

# the change that could not be converted is not in the destinations: it was skipped, not written
MYSQL_CONVERT=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE order_no='SINK-CONVERT';")
PG_CONVERT=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-CONVERT';")
[ "$MYSQL_CONVERT" = "0" ] && pass "the change whose value cannot be converted is not in MySQL" \
                              "SINK-CONVERT is not there" \
                           || fail "the change whose value cannot be converted landed in MySQL" \
                                  "$MYSQL_CONVERT rows hold SINK-CONVERT"
[ "$PG_CONVERT" = "0" ] && pass "the change whose value cannot be converted is not in PostgreSQL" \
                           "SINK-CONVERT is not there" \
                        || fail "the change whose value cannot be converted landed in PostgreSQL" \
                               "$PG_CONVERT rows hold SINK-CONVERT"
write_workload

# ---------------------------------------------------------------------------
# 8. a DDL that cannot be translated
# ---------------------------------------------------------------------------
# The DDL is written into the stream of the table directly, the way the poison message is: it is
# a DDL of this protocol (the sink decodes it), but it is a statement that the landing does not
# know (a view of MySQL: the translation of the DDL knows the tables and the indexes, not the
# views). Such a DDL is broken for good: applying it again fails in the same way, so it must not
# block the partition either: the change that is published behind it has to land all the same.
#
# The sink of MySQL does not apply the DDL at all (apply-ddl is off), so it ignores it. The sink
# of PostgreSQL applies the DDL (apply-ddl is on) and refuses the one it cannot translate: the
# failure is permanent, so the policy of the landing applies (the policy is 'skip'): the DDL
# goes to the dead letter, it is counted, and the offset is committed.
log "publishing a DDL that cannot be translated"

MYSQL_SKIPPED_BEFORE=$(sink_counter "$SINK_PORT" skipped)
[ -n "$MYSQL_SKIPPED_BEFORE" ] || MYSQL_SKIPPED_BEFORE=0
PG_SKIPPED_BEFORE=$(sink_counter "$PG_SINK_PORT" skipped)
[ -n "$PG_SKIPPED_BEFORE" ] || PG_SKIPPED_BEFORE=0
MYSQL_HANDLED_BEFORE=$(sink_counter "$SINK_PORT" handled)
[ -n "$MYSQL_HANDLED_BEFORE" ] || MYSQL_HANDLED_BEFORE=0

NOW_MS=$(date +%s)000
DDL_BODY='{"op":4,"row":{}}'
DDL_ID=$(redis_xadd_keyed "$REDIS_PREFIX$MAIN_TOPIC" "SINK-DDL-900003" "$DDL_BODY" \
  "cdc.db=$DB" "cdc.table=$TABLE" "cdc.ts=$NOW_MS" \
  "cdc.ddl=CREATE VIEW v_sink_ddl AS SELECT 1")
if [ -n "$DDL_ID" ]; then
  info "the DDL that cannot be translated is $DDL_ID"
else
  fail "the DDL that cannot be translated was published" \
       "the DDL could not be written into the stream of $MAIN_TOPIC"
fi
DDL_MS=${DDL_ID%%-*}

# the sink of PostgreSQL refuses it: the counter of the skipped changes grows
if wait_for_skipped_over "$PG_SINK_PORT" "$PG_SKIPPED_BEFORE" 120; then
  pass "the sink of PostgreSQL skipped the DDL that cannot be translated" \
       "PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
else
  fail "the sink of PostgreSQL did not skip the DDL that cannot be translated" \
       "PostgreSQL: $(sink_counter "$PG_SINK_PORT" skipped)"
fi

# the DDL is in the dead letter, so that it is not lost: the reason of the failure holds the
# statement of the source
DEAD_DDL=$(cat "$DEAD_LETTER"/*.json 2>/dev/null | grep -c 'v_sink_ddl' || true)
if [ "$DEAD_DDL" -ge 1 ]; then
  pass "the DDL that cannot be translated is in the dead letter" \
       "$DEAD_DDL changes in $DEAD_LETTER"
else
  fail "the DDL that cannot be translated is not in the dead letter" \
       "$DEAD_DDL changes in $DEAD_LETTER"
fi

# the position moved past the DDL: the partition is not blocked
PG_POSITION=$(committed_position "$PG_SINK_PORT" "$MAIN_TOPIC")
if [ -n "$PG_POSITION" ] && [ -n "$DDL_MS" ] && [ "$PG_POSITION" -ge "$DDL_MS" ]; then
  pass "the sink of PostgreSQL committed its position past the DDL that cannot be translated" \
       "the position is $PG_POSITION, the DDL was $DDL_ID"
else
  fail "the sink of PostgreSQL did not commit its position past the DDL that cannot be translated" \
       "the position is $PG_POSITION, the DDL was $DDL_ID"
fi

# the sink of MySQL ignores it: the DDL is not applied (apply-ddl is off), so it is not skipped
# either (it is not a failure: there is nothing to apply)
if wait_for_handled_over "$SINK_PORT" "$MYSQL_HANDLED_BEFORE" 120; then
  MYSQL_SKIPPED=$(sink_counter "$SINK_PORT" skipped)
  [ "${MYSQL_SKIPPED:-0}" -eq "$MYSQL_SKIPPED_BEFORE" ] \
    && pass "the sink of MySQL ignored the DDL that cannot be translated" \
         "the DDL is not applied (apply-ddl is off), $MYSQL_SKIPPED changes were skipped" \
    || fail "the sink of MySQL did not ignore the DDL that cannot be translated" \
            "$MYSQL_SKIPPED changes were skipped, $MYSQL_SKIPPED_BEFORE were skipped before"
  # the sink of MySQL landed the DDL (it did not apply it, so it was not a failure): the counter
  # of the messages it handled counts it, and the capture did not publish it
  LANDED_DIRECT_MYSQL=$(( LANDED_DIRECT_MYSQL + 1 ))
else
  fail "the sink of MySQL did not handle the DDL that cannot be translated" \
       "MySQL: $(sink_counter "$SINK_PORT" handled)"
fi

# the change behind it lands: the note of the row is the one of the last update
PUBLISHED=$(published_count)
mysql_root "$DB" -e "UPDATE $TABLE SET note='after-ddl' WHERE order_no='SINK-01';"
if wait_for_published $(( PUBLISHED + 1 )) 60; then
  info "the message behind the DDL that cannot be translated is published"
else
  fail "the capture published the message behind the DDL that cannot be translated" \
       "the capture published $(published_count) of $(( PUBLISHED + 1 )) messages"
fi

DEADLINE=$(( $(date +%s) + 120 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  MYSQL_NOTE=$(mysql_root -N -B "$DEST" -e "SELECT note FROM $TABLE WHERE order_no='SINK-01';")
  PG_NOTE=$(psql_root -t -A -c "SELECT note FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-01';")
  [ "$MYSQL_NOTE" = "after-ddl" ] && [ "$PG_NOTE" = "after-ddl" ] && break
  sleep 1
done
[ "$MYSQL_NOTE" = "after-ddl" ] \
  && pass "the message behind the DDL that cannot be translated landed in MySQL" \
       "the note is $MYSQL_NOTE" \
  || fail "the message behind the DDL that cannot be translated did not land in MySQL" \
          "the note is $MYSQL_NOTE"
[ "$PG_NOTE" = "after-ddl" ] \
  && pass "the message behind the DDL that cannot be translated landed in PostgreSQL" \
       "the note is $PG_NOTE" \
  || fail "the message behind the DDL that cannot be translated did not land in PostgreSQL" \
          "the note is $PG_NOTE"

# the DDL was refused, not applied: the view is not there
PG_VIEW=$(psql_root -t -A -c "SELECT COUNT(*) FROM information_schema.views WHERE table_schema = '$DEST' AND table_name = 'v_sink_ddl';")
[ "$PG_VIEW" = "0" ] && pass "the DDL that cannot be translated was not applied in PostgreSQL" \
                         "the view v_sink_ddl does not exist" \
                      || fail "the DDL that cannot be translated was applied in PostgreSQL" \
                             "$PG_VIEW views hold v_sink_ddl"
write_workload

# ---------------------------------------------------------------------------
# 9. two sinks of the same consumer group
# ---------------------------------------------------------------------------
# The second sink of the MySQL landing is a member of the same consumer group as the first one:
# the two of them share the work, and a message of the group is handled by exactly one of them.
#
# The group is checked with the members it has: one of them dies and the other one goes on with
# the work, a member that comes back takes the work of the group again, and the entries that a
# dead member had read but not acknowledged are claimed by the one that is left.
log "starting the second sink of the MySQL landing (the same consumer group)"
start_sink_mysql "$SINK2_PORT" "$WORK/sink-mysql-2.log" "sink-e2e-mysql-2" "$CONSUMER_MYSQL_2"
SINK2_PID=$SINK_STARTED_PID
PIDS+=("$SINK2_PID")

DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$SINK2_PORT/status" running)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$SINK2_PORT/status" running)" = "True" ]; then
  pass "the second sink of the MySQL landing is running" "it listens on the port $SINK2_PORT"
else
  fail "the second sink of the MySQL landing did not start" "it is not running on the port $SINK2_PORT"
  tail -20 "$WORK/sink-mysql-2.log" >&2 || true
fi

# the log of the sink says which group it joined and under which name
IN_GROUP=""
DEADLINE=$(( $(date +%s) + 30 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  if grep -q "group=$GROUP_MYSQL consumer=$CONSUMER_MYSQL_2" "$WORK/sink-mysql-2.log" 2>/dev/null; then
    IN_GROUP="yes"
    break
  fi
  sleep 1
done
if [ -n "$IN_GROUP" ]; then
  pass "the second sink is a member of the group of the first one" \
       "group=$GROUP_MYSQL, consumer=$CONSUMER_MYSQL_2"
else
  fail "the second sink is not a member of the group of the first one" \
       "its log does not hold 'group=$GROUP_MYSQL consumer=$CONSUMER_MYSQL_2'"
fi

# the first member of the group dies: the member that is left goes on with the work
log "killing the first member of the group"
BEFORE=$(group_handled)
if wait_for_group_pending 30; then
  remember_member 1 "$SINK_PORT"
  kill -9 "$SINK_PID" 2>/dev/null || true
  if wait_for_port_free "$SINK_PORT" 30; then
    pass "the first member of the group is gone" "the port $SINK_PORT is free"
  else
    fail "the first member of the group did not go away" "the port $SINK_PORT is still taken"
  fi
else
  fail "the group had entries that waited for their acknowledgement before the kill" \
       "$(group_pending) entries are pending"
fi

publish_and_check "$GROUP_ROWS" "GROUP-A" "$BEFORE" \
  "the member of the group that was left handled the work of the group"

# the member that comes back takes the work of the group again: the second one dies this time
log "starting the first member of the group again"
start_sink_mysql "$SINK_PORT" "$WORK/sink-mysql.log" "sink-e2e-mysql"
SINK_PID=$SINK_STARTED_PID
PIDS+=("$SINK_PID")

DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ]; then
  pass "the first member of the group is a member of the group again" "it listens on the port $SINK_PORT"
else
  fail "the first member of the group did not start again" "it is not running on the port $SINK_PORT"
  tail -20 "$WORK/sink-mysql.log" >&2 || true
fi

log "killing the second member of the group"
BEFORE=$(group_handled)
if wait_for_group_pending 30; then
  remember_member 2 "$SINK2_PORT"
  kill -9 "$SINK2_PID" 2>/dev/null || true
  if wait_for_port_free "$SINK2_PORT" 30; then
    pass "the second member of the group is gone" "the port $SINK2_PORT is free"
  else
    fail "the second member of the group did not go away" "the port $SINK2_PORT is still taken"
  fi
else
  fail "the group had entries that waited for their acknowledgement before the kill" \
       "$(group_pending) entries are pending"
fi

publish_and_check "$GROUP_ROWS" "GROUP-B" "$BEFORE" \
  "the member of the group that came back handled the work of the group"

# ---------------------------------------------------------------------------
# 10. the entries that a dead member of the group left behind
# ---------------------------------------------------------------------------
# The last member of the group dies, and a consumer that is not a member of the sink reads the
# entries that are published: they stay in the pending list of the group, and the member that
# comes back claims them. No row is lost.
log "the last member of the group dies, and the entries are left behind"
BEFORE=$(group_handled)
if wait_for_group_pending 30; then
  remember_member 1 "$SINK_PORT"
  kill -9 "$SINK_PID" 2>/dev/null || true
  if wait_for_port_free "$SINK_PORT" 30; then
    pass "the group has no member any more" "the port $SINK_PORT is free"
  else
    fail "the last member of the group did not go away" "the port $SINK_PORT is still taken"
  fi
else
  fail "the group had entries that waited for their acknowledgement before the kill" \
       "$(group_pending) entries are pending"
fi

publish_rows "$GROUP_ROWS" "GROUP-C"

# the consumer reads the entries and does not acknowledge them: they wait in the pending list of
# the group, the way the entries of a member that died wait there
GHOST_IDS=$(redis_xreadgroup "$REDIS_PREFIX$MAIN_TOPIC" "$GROUP_MYSQL" "cdc-sink-e2e-ghost" "$GROUP_ROWS")
GHOST_COUNT=$(printf '%s' "$GHOST_IDS" | grep -c . || true)
if [ "$GHOST_COUNT" = "$GROUP_ROWS" ]; then
  pass "the entries of the group wait for their acknowledgement" \
       "$GHOST_COUNT entries are pending in the group"
else
  fail "the entries of the group do not wait for their acknowledgement" \
       "$GHOST_COUNT entries are pending instead of $GROUP_ROWS"
fi

# the member that comes back claims the entries and lands them
log "starting a member of the group again"
start_sink_mysql "$SINK_PORT" "$WORK/sink-mysql.log" "sink-e2e-mysql"
SINK_PID=$SINK_STARTED_PID
PIDS+=("$SINK_PID")

DEADLINE=$(( $(date +%s) + 60 ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ] && break
  sleep 1
done
if [ "$(json_get "localhost:$SINK_PORT/status" running)" = "True" ]; then
  pass "a member of the group is there again" "it listens on the port $SINK_PORT"
else
  fail "a member of the group did not start again" "it is not running on the port $SINK_PORT"
  tail -20 "$WORK/sink-mysql.log" >&2 || true
fi

if wait_for_group_handled $(( BEFORE + GROUP_ROWS )) 120; then
  AFTER=$(group_handled)
  if [ "$AFTER" = "$(( BEFORE + GROUP_ROWS ))" ]; then
    pass "the entries that the dead member had read were taken over by the group" \
         "the group handled $AFTER messages"
  else
    fail "the group handled $AFTER messages instead of the $(( BEFORE + GROUP_ROWS )) of the workload" \
         "the group handled $AFTER messages"
  fi
else
  fail "the entries that the dead member had read were not taken over by the group" \
       "the group handled $(group_handled) messages instead of the $(( BEFORE + GROUP_ROWS )) of the workload"
fi

if wait_for_group_pending 60; then
  pass "the group has no entry that waits for its acknowledgement any more" \
       "the entries were acknowledged"
else
  fail "the group still has entries that wait for their acknowledgement" \
       "$(group_pending) entries are pending"
fi
write_workload

# ---------------------------------------------------------------------------
# 11. the verification
# ---------------------------------------------------------------------------
log "comparing the rows of the source with the rows of the destinations"
SOURCE_ROWS=$(mysql_root -N -B "$DB" -e "SELECT CONCAT_WS('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM $TABLE ORDER BY id;")
MYSQL_ROWS=$(mysql_root -N -B "$DEST" -e "SELECT CONCAT_WS('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM $TABLE ORDER BY id;")
PG_ROWS=$(psql_root -t -A -c "SELECT concat_ws('|', id, order_no, amount, qty, COALESCE(note, '#NULL#'), COALESCE(extra, '#NULL#')) FROM \"$DEST\".\"$TABLE\" ORDER BY id;")
printf '%s\n' "$SOURCE_ROWS" > "$WORK/source.txt"
printf '%s\n' "$MYSQL_ROWS" > "$WORK/mysql.txt"
printf '%s\n' "$PG_ROWS" > "$WORK/postgresql.txt"
write_workload

SOURCE_COUNT=$(grep -c . "$WORK/source.txt" || true)
MYSQL_LINE_COUNT=$(grep -c . "$WORK/mysql.txt" || true)
PG_LINE_COUNT=$(grep -c . "$WORK/postgresql.txt" || true)

if [ "$SOURCE_ROWS" = "$MYSQL_ROWS" ]; then
  pass "the rows of the source are the rows of the MySQL destination" "$MYSQL_LINE_COUNT rows"
else
  fail "the rows of the MySQL destination are not the rows of the source" \
       "the source holds $SOURCE_COUNT rows, the MySQL destination holds $MYSQL_LINE_COUNT rows"
  diff -u "$WORK/source.txt" "$WORK/mysql.txt" >&2 || true
fi

if [ "$SOURCE_ROWS" = "$PG_ROWS" ]; then
  pass "the rows of the source are the rows of the PostgreSQL destination" "$PG_LINE_COUNT rows"
else
  fail "the rows of the PostgreSQL destination are not the rows of the source" \
       "the source holds $SOURCE_COUNT rows, the PostgreSQL destination holds $PG_LINE_COUNT rows"
  diff -u "$WORK/source.txt" "$WORK/postgresql.txt" >&2 || true
fi

# The text of the Asian languages lands as it was written: the bytes of the text of the source
# and the bytes of the text of the destination are the same.
#
# The comparison is made on the hexadecimal form of the bytes, so that the encoding of the client
# of the database cannot change it. The text of the columns that are not utf8mb4 is converted
# into UTF-8 first: that is what the capture does with it (the text of a gbk column is the
# Chinese in GBK, and it lands as UTF-8).
log "comparing the text of the Asian languages with the text of the destinations"
CJK_SOURCE=$(mysql_root -N -B "$DB" -e "
  SELECT CONCAT_WS('|', id, lang,
         HEX(CONVERT(txt USING utf8mb4)),
         HEX(CONVERT(gbk_txt USING utf8mb4)),
         HEX(CONVERT(latin_txt USING utf8mb4)))
  FROM $CJK_TABLE ORDER BY id;")
CJK_MYSQL=$(mysql_root -N -B "$DEST" -e "
  SELECT CONCAT_WS('|', id, lang, HEX(txt), HEX(gbk_txt), HEX(latin_txt))
  FROM $CJK_TABLE ORDER BY id;")
CJK_PG=$(psql_root -t -A -c "
  SELECT concat_ws('|', id, lang,
         upper(encode(convert_to(txt,'UTF8'),'hex')),
         upper(encode(convert_to(gbk_txt,'UTF8'),'hex')),
         upper(encode(convert_to(latin_txt,'UTF8'),'hex')))
  FROM \"$DEST\".\"$CJK_TABLE\" ORDER BY id;")
printf '%s\n' "$CJK_SOURCE" > "$WORK/cjk-source.txt"
printf '%s\n' "$CJK_MYSQL" > "$WORK/cjk-mysql.txt"
printf '%s\n' "$CJK_PG" > "$WORK/cjk-postgresql.txt"

CJK_COUNT=$(grep -c . "$WORK/cjk-source.txt" || true)
if [ "$CJK_SOURCE" = "$CJK_MYSQL" ]; then
  pass "the text of the Asian languages is the text of the MySQL destination" "$CJK_COUNT rows"
else
  fail "the text of the MySQL destination is not the text of the source" \
       "the source holds $CJK_COUNT rows, the MySQL destination holds $(grep -c . "$WORK/cjk-mysql.txt" || true) rows"
  diff -u "$WORK/cjk-source.txt" "$WORK/cjk-mysql.txt" >&2 || true
fi

if [ "$CJK_SOURCE" = "$CJK_PG" ]; then
  pass "the text of the Asian languages is the text of the PostgreSQL destination" "$CJK_COUNT rows"
else
  fail "the text of the PostgreSQL destination is not the text of the source" \
       "the source holds $CJK_COUNT rows, the PostgreSQL destination holds $(grep -c . "$WORK/cjk-postgresql.txt" || true) rows"
  diff -u "$WORK/cjk-source.txt" "$WORK/cjk-postgresql.txt" >&2 || true
fi

# every message of the capture was handled by the group, and by one of its members only: the sum
# of the counters of the members is the number of the messages
#
# The messages that the test writes into the stream directly are counted too: the capture did
# not publish them, so the expected number of the messages is the number of the ones of the
# capture plus the ones that the test wrote itself.
log "checking that every message of the capture was handled once by the group"
PUBLISHED_TOTAL=$(published_count)
GROUP_EXPECTED=$(( PUBLISHED_TOTAL + LANDED_DIRECT_MYSQL ))
PG_EXPECTED=$(( PUBLISHED_TOTAL + LANDED_DIRECT_PG ))
if wait_for_handled "$PG_EXPECTED" 60 && wait_for_group_handled "$GROUP_EXPECTED" 60; then
  GROUP_TOTAL=$(group_handled)
  PG_TOTAL=$(handled_count "$PG_SINK_PORT")
  if [ "$GROUP_TOTAL" = "$GROUP_EXPECTED" ]; then
    pass "the members of the group handled every message of the capture once" \
         "$GROUP_TOTAL messages"
  else
    fail "the members of the group handled $GROUP_TOTAL messages of the $GROUP_EXPECTED expected" \
         "$GROUP_TOTAL messages instead of $GROUP_EXPECTED"
  fi
  if [ "$PG_TOTAL" = "$PG_EXPECTED" ]; then
    pass "the sink of PostgreSQL handled every message of the capture" \
         "$PG_TOTAL messages"
  else
    fail "the sink of PostgreSQL handled $PG_TOTAL messages of the $PG_EXPECTED expected" \
         "$PG_TOTAL messages instead of $PG_EXPECTED"
  fi
else
  rc=$?
  if [ "$rc" = "2" ]; then
    fail "a sink died" \
         "the sink died before it handled the messages: $(tail -5 "$SINK_DEAD_LOG" 2>/dev/null | tr '\n' ' ')"
  else
    fail "the group and the sink of PostgreSQL did not handle the $GROUP_EXPECTED messages" \
         "the group handled $(group_handled), PostgreSQL: $(handled_count "$PG_SINK_PORT")"
  fi
fi

# the update landed as an upsert: the row is overwritten, it is not duplicated
MYSQL_COUNT=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE;")
PG_COUNT=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\";")
[ "$MYSQL_COUNT" = "$(( ROWS - 1 + GROUP_ROWS_TOTAL ))" ] \
  && pass "the update did not duplicate the row in MySQL" \
       "$MYSQL_COUNT rows" \
  || fail "the MySQL destination holds $MYSQL_COUNT rows (expected $(( ROWS - 1 + GROUP_ROWS_TOTAL )))" \
         "$MYSQL_COUNT rows"
[ "$PG_COUNT" = "$(( ROWS - 1 + GROUP_ROWS_TOTAL ))" ] \
  && pass "the update did not duplicate the row in PostgreSQL" \
       "$PG_COUNT rows" \
  || fail "the PostgreSQL destination holds $PG_COUNT rows (expected $(( ROWS - 1 + GROUP_ROWS_TOTAL )))" \
         "$PG_COUNT rows"

# the deleted row is gone
MYSQL_DELETED=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE order_no='SINK-03';")
PG_DELETED=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE order_no='SINK-03';")
[ "$MYSQL_DELETED" = "0" ] && pass "the deleted row is gone from MySQL" \
                          "SINK-03 is not there" \
                          || fail "the deleted row is still in MySQL" "$MYSQL_DELETED rows still hold SINK-03"
[ "$PG_DELETED" = "0" ] && pass "the deleted row is gone from PostgreSQL" \
                         "SINK-03 is not there" \
                         || fail "the deleted row is still in PostgreSQL" "$PG_DELETED rows still hold SINK-03"

# the update that changed the primary key replaced the row: the row of the old primary key is
# gone, the row of the new one is there
MYSQL_OLD_PK=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE id=$OLD_PK;")
PG_OLD_PK=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE id=$OLD_PK;")
MYSQL_NEW_PK=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $TABLE WHERE id=$NEW_PK;")
PG_NEW_PK=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$TABLE\" WHERE id=$NEW_PK;")
[ "$MYSQL_OLD_PK" = "0" ] && pass "the row of the old primary key is gone from MySQL" \
                            "the row $OLD_PK is not there" \
                            || fail "the row of the old primary key is still in MySQL" \
                                   "$MYSQL_OLD_PK rows still hold the primary key $OLD_PK"
[ "$PG_OLD_PK" = "0" ] && pass "the row of the old primary key is gone from PostgreSQL" \
                         "the row $OLD_PK is not there" \
                         || fail "the row of the old primary key is still in PostgreSQL" \
                                "$PG_OLD_PK rows still hold the primary key $OLD_PK"
[ "$MYSQL_NEW_PK" = "1" ] && pass "the row of the new primary key is in MySQL" \
                            "the row $NEW_PK is there" \
                            || fail "the row of the new primary key is not in MySQL" \
                                   "$MYSQL_NEW_PK rows hold the primary key $NEW_PK"
[ "$PG_NEW_PK" = "1" ] && pass "the row of the new primary key is in PostgreSQL" \
                         "the row $NEW_PK is there" \
                         || fail "the row of the new primary key is not in PostgreSQL" \
                                "$PG_NEW_PK rows hold the primary key $NEW_PK"

log "checking the types of the destinations"
# the types are the ones of the destination: the unsigned bigint of MySQL does not fit into the
# integer of PostgreSQL, so it becomes a numeric
MYSQL_ID=$(mysql_type "$TABLE" id)
PG_ID=$(pg_type "$TABLE" id)
info "MySQL: id is a $MYSQL_ID, PostgreSQL: id is a $PG_ID"
[ "$MYSQL_ID" = "bigint unsigned" ] && pass "the type of MySQL is kept in MySQL" \
                                    "the id column is $MYSQL_ID" \
                                    || fail "the type of the id column of MySQL is $MYSQL_ID" "the id column is $MYSQL_ID"
[ "$PG_ID" = "numeric(20,0)" ] && pass "the type of PostgreSQL is the type of PostgreSQL" \
                               "the id column is $PG_ID" \
                               || fail "the type of the id column of PostgreSQL is $PG_ID" "the id column is $PG_ID"

PG_NAME=$(pg_type "$TABLE" order_no)
PG_AMOUNT=$(pg_type "$TABLE" amount)
info "PostgreSQL: order_no is a $PG_NAME, amount is a $PG_AMOUNT"
[ "$PG_NAME" = "character varying(64)" ] && pass "the text of MySQL becomes a text of PostgreSQL" \
                                         "the order_no column is $PG_NAME" \
                                         || fail "the type of the order_no column of PostgreSQL is $PG_NAME" "the order_no column is $PG_NAME"
[ "$PG_AMOUNT" = "numeric(18,4)" ] && pass "the decimal of MySQL becomes a numeric of PostgreSQL" \
                                    "the amount column is $PG_AMOUNT" \
                                    || fail "the type of the amount column of PostgreSQL is $PG_AMOUNT" "the amount column is $PG_AMOUNT"

log "checking the evolution of the schema"
MYSQL_EXTRA=$(mysql_type "$TABLE" extra)
PG_EXTRA=$(pg_type "$TABLE" extra)
[ -n "$MYSQL_EXTRA" ] && pass "the column that was added in the source is in the MySQL destination" \
                       "the extra column is $MYSQL_EXTRA" \
                       || fail "the column that was added in the source is not in the MySQL destination" "the extra column is not there"
[ -n "$PG_EXTRA" ] && pass "the column that was added in the source is in the PostgreSQL destination" \
                    "the extra column is $PG_EXTRA" \
                    || fail "the column that was added in the source is not in the PostgreSQL destination" "the extra column is not there"

log "checking the table without a primary key"
MYSQL_KEY=$(mysql_type "$NOPK_TABLE" __cdc_key)
PG_KEY=$(pg_type "$NOPK_TABLE" __cdc_key)
[ -n "$MYSQL_KEY" ] && pass "the technical key column is in the MySQL destination" \
                     "the __cdc_key column is $MYSQL_KEY" \
                     || fail "the technical key column is not in the MySQL destination" "the __cdc_key column is not there"
[ -n "$PG_KEY" ] && pass "the technical key column is in the PostgreSQL destination" \
                  "the __cdc_key column is $PG_KEY" \
                  || fail "the technical key column is not in the PostgreSQL destination" "the __cdc_key column is not there"

MYSQL_NOPK=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $NOPK_TABLE;")
PG_NOPK=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$NOPK_TABLE\";")
[ "$MYSQL_NOPK" = "$NOPK_ROWS" ] && pass "the $NOPK_ROWS rows without a primary key landed in MySQL" \
                                  "$MYSQL_NOPK rows" \
                                  || fail "the MySQL destination holds $MYSQL_NOPK rows without a primary key" "$MYSQL_NOPK rows"
[ "$PG_NOPK" = "$NOPK_ROWS" ] && pass "the $NOPK_ROWS rows without a primary key landed in PostgreSQL" \
                               "$PG_NOPK rows" \
                               || fail "the PostgreSQL destination holds $PG_NOPK rows without a primary key" "$PG_NOPK rows"

# the update of a row of that table replaced it: the identity of the row is the whole row, so the
# row of the old identity is gone and the row of the new one took its place (the count does not
# change)
NOPK_OLD_KEY=$(cdc_key "tag-2" "payload-2")
NOPK_NEW_KEY=$(cdc_key "tag-2" "payload-2-updated")
MYSQL_NOPK_OLD=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $NOPK_TABLE WHERE __cdc_key='$NOPK_OLD_KEY';")
PG_NOPK_OLD=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$NOPK_TABLE\" WHERE __cdc_key='$NOPK_OLD_KEY';")
MYSQL_NOPK_NEW=$(mysql_root -N -B "$DEST" -e "SELECT COUNT(*) FROM $NOPK_TABLE WHERE __cdc_key='$NOPK_NEW_KEY';")
PG_NOPK_NEW=$(psql_root -t -A -c "SELECT COUNT(*) FROM \"$DEST\".\"$NOPK_TABLE\" WHERE __cdc_key='$NOPK_NEW_KEY';")
[ "$MYSQL_NOPK_OLD" = "0" ] && pass "the row of the old identity is gone from MySQL" \
                              "the row of the technical key $NOPK_OLD_KEY is not there" \
                              || fail "the row of the old identity is still in MySQL" \
                                     "$MYSQL_NOPK_OLD rows still hold the technical key $NOPK_OLD_KEY"
[ "$PG_NOPK_OLD" = "0" ] && pass "the row of the old identity is gone from PostgreSQL" \
                           "the row of the technical key $NOPK_OLD_KEY is not there" \
                           || fail "the row of the old identity is still in PostgreSQL" \
                                  "$PG_NOPK_OLD rows still hold the technical key $NOPK_OLD_KEY"
[ "$MYSQL_NOPK_NEW" = "1" ] && pass "the row of the new identity is in MySQL" \
                              "the row of the technical key $NOPK_NEW_KEY is there" \
                              || fail "the row of the new identity is not in MySQL" \
                                     "$MYSQL_NOPK_NEW rows hold the technical key $NOPK_NEW_KEY"
[ "$PG_NOPK_NEW" = "1" ] && pass "the row of the new identity is in PostgreSQL" \
                           "the row of the technical key $NOPK_NEW_KEY is there" \
                           || fail "the row of the new identity is not in PostgreSQL" \
                                  "$PG_NOPK_NEW rows hold the technical key $NOPK_NEW_KEY"

# the technical key column holds the key of the message: the values of the row, encoded with their
# type and their length
MYSQL_TECH=$(mysql_root -N -B "$DEST" -e "SELECT __cdc_key FROM $NOPK_TABLE WHERE tag='tag-1';")
[ "$MYSQL_TECH" = "$(cdc_key "tag-1" "payload-1")" ] \
  && pass "the technical key column holds the key of the message" \
         "$MYSQL_TECH" \
  || fail "the technical key column holds '$MYSQL_TECH'" "$MYSQL_TECH"

# ---------------------------------------------------------------------------
# 12. the positions
# ---------------------------------------------------------------------------
log "checking the committed positions"
POSITIONS=$(json_get "localhost:$SINK_PORT/offsets" positions)
PG_POSITIONS=$(json_get "localhost:$PG_SINK_PORT/offsets" positions)
POSITION_TOPICS=$(printf '%s' "$POSITIONS" | offset_topics)
PG_POSITION_TOPICS=$(printf '%s' "$PG_POSITIONS" | offset_topics)
info "MySQL: $POSITION_TOPICS"
case "$POSITIONS" in
  *"flink.$DB.$TABLE"*) pass "the sink of MySQL committed its position" "$POSITION_TOPICS" ;;
  *) fail "the committed positions of the sink of MySQL are empty" "$POSITION_TOPICS" ;;
esac
case "$PG_POSITIONS" in
  *"flink.$DB.$TABLE"*) pass "the sink of PostgreSQL committed its position" "$PG_POSITION_TOPICS" ;;
  *) fail "the committed positions of the sink of PostgreSQL are empty" "$PG_POSITION_TOPICS" ;;
esac

# the Redis Streams have no offset: the sink exposes none instead of a number that only looks
# like one
OFFSETS=$(json_get "localhost:$SINK_PORT/offsets" committed)
case "$OFFSETS" in
  "{}"|"") pass "the sink of MySQL exposes no offset: the Redis Streams have none" "$OFFSETS" ;;
  *) fail "the sink of MySQL exposes an offset that the Redis Streams do not have" "$OFFSETS" ;;
esac

# the messages that were delivered but not acknowledged are counted
PENDING=$(json_get "localhost:$SINK_PORT/offsets" pending)
info "the pending messages of the sink of MySQL: $PENDING"

# ---------------------------------------------------------------------------
# result
# ---------------------------------------------------------------------------
echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end test of the landings passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end test of the landings FAILED\033[0m (the logs are in %s)\n' "$WORK"
fi
exit "$FAILED"
