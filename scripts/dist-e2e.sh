#!/usr/bin/env bash
#
# The end-to-end verification of the distributions of the release.
#
#   ./scripts/dist-e2e.sh <the directory of the capture> <the directory of the sink>
#
# What it verifies:
#   1. the archives of the release run: the capture of the archive reads the binlog of MySQL and
#      publishes the messages in the Redis, the sink of the archive reads them back and lands the
#      rows in a MySQL;
#   2. the scripts of the distribution start the service, tell its state, restart it and stop it;
#   3. the configuration of the distribution is read: the operator edits the conf/app.yml of the
#      archive (the capture) or gives the arguments on the command line (the sink);
#   4. the add-ons of the lib/ directory of the archive are the ones that are used: the queue is
#      the Redis one and the landing is the JDBC one.
#
# One path only (MySQL -> Redis Streams -> MySQL): the point is to know that what is published
# works, not to cover the product. The e2e pipeline covers the product.
#
# It needs: a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the
# mysql client, curl, python3 and a Java 21 runtime.
#
# The environment:
#   MYSQL_HOST, MYSQL_PORT         the source and the destination MySQL (default 127.0.0.1:3306)
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the MySQL (default root/root)
#   REDIS_HOST, REDIS_PORT         the Redis of the queue (default 127.0.0.1:6379)
#   DB                              the database of the source (default demo)
#   TABLE                           the table of the source (default t_dist_e2e)
#   DEST                            the database of the destination (default cdc_dist_dest)
#   WORK                            the directory of the run (default /tmp/cdc-dist-e2e)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"

CAPTURE_DIR=${1:-}
SINK_DIR=${2:-}
if [ -z "$CAPTURE_DIR" ] || [ -z "$SINK_DIR" ]; then
  echo "usage: $0 <the directory of the capture> <the directory of the sink>" >&2
  exit 2
fi
CAPTURE_DIR=$(cd "$CAPTURE_DIR" && pwd)
SINK_DIR=$(cd "$SINK_DIR" && pwd)

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
DB=${DB:-demo}
TABLE=${TABLE:-t_dist_e2e}
DEST=${DEST:-cdc_dist_dest}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}
WORK=${WORK:-/tmp/cdc-dist-e2e}

# The ports of the two applications: the capture and the sink are the ones of the distribution
# (8090 and 8091), they are the ones the operator finds in the documentation.
CAPTURE_PORT=${CAPTURE_PORT:-8090}
SINK_PORT=${SINK_PORT:-8091}

# The queue: the Redis Streams, with a prefix of its own so that the run does not touch the keys
# of another one.
PREFIX=${PREFIX:-cdc-dist-e2e:}
TOPIC=flink.$DB.$TABLE
STREAM_KEY=${PREFIX}${TOPIC}
REGISTRY_KEY=${PREFIX}cdc:topics
GROUP=cdc-dist-e2e

# The number of the rows of the test and the time the script waits for the rows to land.
ROWS=${ROWS:-5}
LAND_TIMEOUT=${LAND_TIMEOUT:-90}

rm -rf "$WORK"
mkdir -p "$WORK"
CHECKS="$WORK/checks.tsv"
: > "$CHECKS"
FAILED=0

# ---------------------------------------------------------------------------------------------
# The helpers
# ---------------------------------------------------------------------------------------------

# check <name> <ok|failed> <detail>
# Records a check of the run and prints it.
check() {
  local name=$1 status=$2 detail=${3:-}
  detail=${detail//|/\\|}
  printf '%s\t%s\t%s\n' "$name" "$status" "$detail" >> "$CHECKS"
  if [ "$status" != "ok" ]; then
    FAILED=1
    printf '%-56s %s  %s\n' "$name" "FAILED" "$detail"
  else
    printf '%-56s %s\n' "$name" "ok"
  fi
}

# ok <name> <command...> — the check passes when the command succeeds.
ok() {
  local name=$1
  shift
  local out
  if out=$("$@" 2>&1); then
    check "$name" ok
  else
    check "$name" failed "${out:0:300}"
  fi
}

# mysql_q <sql> — the rows of the result, without the header.
#
# The password goes through the environment and not through the command line: the client of MySQL
# warns about a password on the command line, and the warning hides the errors of the client.
mysql_q() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP -h "$MYSQL_HOST" -P "$MYSQL_PORT" \
    -u"$MYSQL_ROOT_USER" -N -B -e "$1"
}

# mysql_exec <sql> — a statement that returns nothing.
mysql_exec() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP -h "$MYSQL_HOST" -P "$MYSQL_PORT" \
    -u"$MYSQL_ROOT_USER" -e "$1"
}

# wait_for <seconds> <command...> — waits for the command to succeed.
wait_for() {
  local timeout=$1
  shift
  local deadline=$((SECONDS + timeout))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# ready <port> — the application answers on its readiness probe.
ready() {
  curl -fsS --max-time 3 "http://127.0.0.1:$1/ready" >/dev/null 2>&1
}

# ---------------------------------------------------------------------------------------------
# The preconditions
# ---------------------------------------------------------------------------------------------

for dir in "$CAPTURE_DIR" "$SINK_DIR"; do
  for expected in bin conf lib; do
    if [ ! -e "$dir/$expected" ]; then
      echo "the distribution is incomplete: $dir/$expected is missing" >&2
      exit 1
    fi
  done
done
for script in start.sh stop.sh status.sh restart.sh logs.sh; do
  for dir in "$CAPTURE_DIR" "$SINK_DIR"; do
    if [ ! -x "$dir/bin/$script" ]; then
      echo "the script of the distribution is missing: $dir/bin/$script" >&2
      exit 1
    fi
  done
done
command -v mysql >/dev/null || { echo "the mysql client is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v java >/dev/null || { echo "java is missing" >&2; exit 1; }

# ---------------------------------------------------------------------------------------------
# The source and the destination
# ---------------------------------------------------------------------------------------------

mysql_exec "CREATE DATABASE IF NOT EXISTS $DB;"
mysql_exec "DROP TABLE IF EXISTS $DB.$TABLE;"
mysql_exec "CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;"
mysql_exec "CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';"
mysql_exec "GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';"
mysql_exec "FLUSH PRIVILEGES;"
mysql_exec "CREATE DATABASE IF NOT EXISTS $DEST;"
mysql_exec "DROP TABLE IF EXISTS $DEST.$TABLE;"

# The keys of the previous run are removed: the stream of the topic and the registry of the
# topics. The group of the consumers goes with the stream.
python3 "$REDIS_SCRIPT" del --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --key "$STREAM_KEY" --key "$REGISTRY_KEY" >/dev/null 2>&1 || true

# ---------------------------------------------------------------------------------------------
# The capture: it is started with the configuration of the distribution (conf/app.yml), which is
# what an operator edits
# ---------------------------------------------------------------------------------------------

cat > "$CAPTURE_DIR/conf/app.yml" <<EOF
# The configuration of the capture of this run.
server:
  port: $CAPTURE_PORT

cdc:
  capture:
    mysql:
      host: $MYSQL_HOST
      port: $MYSQL_PORT
      username: $CDC_USER
      password: $CDC_PASSWORD
      server-id: 10001
      include-databases: $DB
    mq:
      type: redis
      env: PROD
      options:
        host: $REDIS_HOST
        port: $REDIS_PORT
        # the quotes: the prefix ends with a colon, which the yaml reader would take for a
        # mapping otherwise
        key-prefix: "$PREFIX"
    offset-store: file
    stream-id: cdc-dist-e2e
EOF

# ---------------------------------------------------------------------------------------------
# The sink: it is started with the arguments on the command line, the other way of configuring
# an application
# ---------------------------------------------------------------------------------------------

SINK_ARGS=(
  "--cdc.sink.mq.type=redis"
  "--cdc.sink.mq.options.host=$REDIS_HOST"
  "--cdc.sink.mq.options.port=$REDIS_PORT"
  "--cdc.sink.mq.options.key-prefix=$PREFIX"
  "--cdc.sink.mq.env=PROD"
  "--cdc.sink.mq.group-id=$GROUP"
  "--cdc.sink.mq.topic-pattern=^flink\\.$DB\\.$TABLE\$"
  "--cdc.sink.sink.type=jdbc"
  "--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
  "--cdc.sink.sink.options.username=$MYSQL_ROOT_USER"
  "--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD"
  "--cdc.sink.sink.options.schema=$DEST"
)

# ---------------------------------------------------------------------------------------------
# The start of the two applications
# ---------------------------------------------------------------------------------------------

cleanup() {
  "$CAPTURE_DIR/bin/stop.sh" >/dev/null 2>&1 || true
  "$SINK_DIR/bin/stop.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if "$CAPTURE_DIR/bin/start.sh" > "$WORK/capture-start.log" 2>&1; then
  check "the capture starts" ok
else
  check "the capture starts" failed "$(tail -n 5 "$WORK/capture-start.log" | tr '\n' ' ')"
fi

if wait_for 90 ready "$CAPTURE_PORT"; then
  check "the capture is ready" ok
else
  check "the capture is ready" failed "the readiness probe does not answer on the port $CAPTURE_PORT"
fi

if "$CAPTURE_DIR/bin/status.sh" > "$WORK/capture-status.log" 2>&1; then
  check "the status of the capture says it runs" ok
else
  check "the status of the capture says it runs" failed "$(cat "$WORK/capture-status.log")"
fi

# The log of the application is there and the scripts of the distribution follow it.
timeout 3 "$CAPTURE_DIR/bin/logs.sh" > "$WORK/capture-logs.log" 2>&1 || true
if [ -s "$WORK/capture-logs.log" ]; then
  check "the log of the capture is readable" ok
else
  check "the log of the capture is readable" failed "the logs.sh printed nothing"
fi

# The add-on of the queue is the one of the lib/ directory of the archive: the log says which
# implementation it uses.
if grep -q "capture started:.*mq=redis" "$CAPTURE_DIR/logs/cdc-capture.log" 2>/dev/null; then
  check "the capture uses the Redis add-on of the archive" ok
else
  check "the capture uses the Redis add-on of the archive" failed \
    "the log of the capture does not name the implementation of the queue"
fi

if "$SINK_DIR/bin/start.sh" "${SINK_ARGS[@]}" > "$WORK/sink-start.log" 2>&1; then
  check "the sink starts" ok
else
  check "the sink starts" failed "$(tail -n 5 "$WORK/sink-start.log" | tr '\n' ' ')"
fi

if wait_for 90 ready "$SINK_PORT"; then
  check "the sink is ready" ok
else
  check "the sink is ready" failed "the readiness probe does not answer on the port $SINK_PORT"
fi

if "$SINK_DIR/bin/status.sh" > "$WORK/sink-status.log" 2>&1; then
  check "the status of the sink says it runs" ok
else
  check "the status of the sink says it runs" failed "$(cat "$WORK/sink-status.log")"
fi

if grep -q "sink started: mq=redis" "$SINK_DIR/logs/cdc-sink.log" 2>/dev/null \
   && grep -q "sink=jdbc" "$SINK_DIR/logs/cdc-sink.log" 2>/dev/null; then
  check "the sink uses the Redis and the JDBC add-ons of the archive" ok
else
  check "the sink uses the Redis and the JDBC add-ons of the archive" failed \
    "the log of the sink does not name the implementation of the queue and of the landing"
fi

# ---------------------------------------------------------------------------------------------
# The rows of the source land in the destination
# ---------------------------------------------------------------------------------------------

VALUES=""
for i in $(seq 1 "$ROWS"); do
  [ -n "$VALUES" ] && VALUES="$VALUES,"
  VALUES="$VALUES($i, 'DIST-$i', $i.5000, $i)"
done
mysql_exec "INSERT INTO $DB.$TABLE (id, order_no, amount, qty) VALUES $VALUES;"

landed() {
  local count
  count=$(mysql_q "SELECT COUNT(*) FROM $DEST.$TABLE;" 2>/dev/null || echo 0)
  [ "$count" = "$ROWS" ]
}

if wait_for "$LAND_TIMEOUT" landed; then
  check "the rows of the source land in the destination" ok
else
  check "the rows of the source land in the destination" failed \
    "$(mysql_q "SELECT COUNT(*) FROM $DEST.$TABLE;" 2>/dev/null || echo 'the table does not exist') of the $ROWS rows landed"
fi

# The messages are in the stream of the queue: the capture published them.
STREAM_LEN=$(python3 "$REDIS_SCRIPT" xlen --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --key "$STREAM_KEY" 2>/dev/null || echo 0)
if [ "${STREAM_LEN:-0}" -ge "$ROWS" ] 2>/dev/null; then
  check "the messages are in the stream of the Redis" ok
else
  check "the messages are in the stream of the Redis" failed \
    "the stream $STREAM_KEY holds ${STREAM_LEN:-0} entries"
fi

# The rows of the destination are the rows of the source.
SOURCE_ROWS=$(mysql_q "SELECT id, order_no, amount, qty FROM $DB.$TABLE ORDER BY id;")
DEST_ROWS=$(mysql_q "SELECT id, order_no, amount, qty FROM $DEST.$TABLE ORDER BY id;")
if [ -n "$SOURCE_ROWS" ] && [ "$SOURCE_ROWS" = "$DEST_ROWS" ]; then
  check "the rows of the destination are the rows of the source" ok
else
  check "the rows of the destination are the rows of the source" failed \
    "the source and the destination do not hold the same rows"
fi

# An update lands as an upsert: the row is overwritten, it is not duplicated.
mysql_exec "UPDATE $DB.$TABLE SET qty = 4242 WHERE id = 1;"
updated() {
  [ "$(mysql_q "SELECT qty FROM $DEST.$TABLE WHERE id = 1;" 2>/dev/null || echo)" = "4242" ]
}
if wait_for "$LAND_TIMEOUT" updated; then
  check "an update lands as an upsert" ok
else
  check "an update lands as an upsert" failed "the row of the destination was not overwritten"
fi

# A delete removes the row.
mysql_exec "DELETE FROM $DB.$TABLE WHERE id = 2;"
deleted() {
  [ "$(mysql_q "SELECT COUNT(*) FROM $DEST.$TABLE WHERE id = 2;" 2>/dev/null || echo)" = "0" ]
}
if wait_for "$LAND_TIMEOUT" deleted; then
  check "a delete removes the row of the destination" ok
else
  check "a delete removes the row of the destination" failed "the row of the destination is still there"
fi

# ---------------------------------------------------------------------------------------------
# The restart of the sink: it goes on where it was
# ---------------------------------------------------------------------------------------------

if "$SINK_DIR/bin/restart.sh" > "$WORK/sink-restart.log" 2>&1; then
  check "the sink restarts" ok
else
  check "the sink restarts" failed "$(tail -n 5 "$WORK/sink-restart.log" | tr '\n' ' ')"
fi

if wait_for 90 ready "$SINK_PORT"; then
  check "the sink is ready after the restart" ok
else
  check "the sink is ready after the restart" failed \
    "the readiness probe does not answer on the port $SINK_PORT"
fi

mysql_exec "INSERT INTO $DB.$TABLE (id, order_no, amount, qty) VALUES (99, 'DIST-99', 99.9900, 99);"
landed_again() {
  [ "$(mysql_q "SELECT COUNT(*) FROM $DEST.$TABLE WHERE id = 99;" 2>/dev/null || echo)" = "1" ]
}
if wait_for "$LAND_TIMEOUT" landed_again; then
  check "the sink goes on after the restart" ok
else
  check "the sink goes on after the restart" failed "the row written after the restart did not land"
fi

# The rows of the destination are still the rows of the source: the restart did not land them
# twice.
SOURCE_ROWS=$(mysql_q "SELECT id, order_no, amount, qty FROM $DB.$TABLE ORDER BY id;")
DEST_ROWS=$(mysql_q "SELECT id, order_no, amount, qty FROM $DEST.$TABLE ORDER BY id;")
if [ -n "$SOURCE_ROWS" ] && [ "$SOURCE_ROWS" = "$DEST_ROWS" ]; then
  check "the rows of the destination are the rows of the source after the restart" ok
else
  check "the rows of the destination are the rows of the source after the restart" failed \
    "the source and the destination do not hold the same rows"
fi

# ---------------------------------------------------------------------------------------------
# The stop of the two applications
# ---------------------------------------------------------------------------------------------

if "$SINK_DIR/bin/stop.sh" > "$WORK/sink-stop.log" 2>&1; then
  check "the sink stops" ok
else
  check "the sink stops" failed "$(cat "$WORK/sink-stop.log")"
fi

if "$SINK_DIR/bin/status.sh" > "$WORK/sink-status2.log" 2>&1; then
  check "the status of the sink says it does not run" failed "the sink still runs"
else
  check "the status of the sink says it does not run" ok
fi

if "$CAPTURE_DIR/bin/stop.sh" > "$WORK/capture-stop.log" 2>&1; then
  check "the capture stops" ok
else
  check "the capture stops" failed "$(cat "$WORK/capture-stop.log")"
fi

if "$CAPTURE_DIR/bin/status.sh" > "$WORK/capture-status2.log" 2>&1; then
  check "the status of the capture says it does not run" failed "the capture still runs"
else
  check "the status of the capture says it does not run" ok
fi

# ---------------------------------------------------------------------------------------------
# The report
# ---------------------------------------------------------------------------------------------

{
  echo "# The distributions of the release"
  echo
  echo "The capture: \`$CAPTURE_DIR\`"
  echo
  echo "The sink: \`$SINK_DIR\`"
  echo
  echo "The path: MySQL -> Redis Streams -> MySQL ($DB.$TABLE -> $DEST.$TABLE)."
  echo
  echo "| check | result | detail |"
  echo "|---|---|---|"
  while IFS=$'\t' read -r name status detail; do
    [ -n "$name" ] || continue
    if [ "$status" = "ok" ]; then
      echo "| $name | **ok** | $detail |"
    else
      echo "| $name | **failed** | $detail |"
    fi
  done < "$CHECKS"
  echo
  if [ "$FAILED" = "0" ]; then
    echo "Every check passed: the archives of the release run."
  else
    echo "A check failed: the archives of the release do not run."
  fi
} > "$WORK/report.md"

cat "$WORK/report.md"

if [ "$FAILED" != "0" ]; then
  echo
  echo "=== the log of the capture ==="
  tail -n 40 "$CAPTURE_DIR/logs/cdc-capture.log" 2>/dev/null || true
  echo
  echo "=== the log of the sink ==="
  tail -n 40 "$SINK_DIR/logs/cdc-sink.log" 2>/dev/null || true
  exit 1
fi
exit 0
