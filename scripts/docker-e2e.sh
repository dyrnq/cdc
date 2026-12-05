#!/usr/bin/env bash
#
# The end-to-end verification of the images.
#
# The images are the way the product is deployed: the capture and the sink are built into a
# container, the implementation of the message queue and the landing are mounted into /app/lib,
# the process runs as an unprivileged user and the container carries a health check. None of that
# is covered by the other end-to-end tests: they run the jars, not the images.
#
#   ./scripts/docker-e2e.sh
#
# The script builds the two images, starts the capture and the sink in a container of their own,
# waits for them to be ready, writes a row into the source and waits for the row to land in the
# destination. Then it checks that the health check of the image works and that the process runs
# as the unprivileged user (uid 10001).
#
# The destination is another database of the same server: the capture only reads the database of
# the source, so the row the sink lands does not come back into the capture (it would be a loop).
#
# It needs: docker, a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on
# 127.0.0.1:6379, the built jars and the mysql client.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
CAPTURE_JAR="$ROOT/cdc-capture/target/cdc-capture.jar"
SINK_JAR="$ROOT/cdc-sink/target/cdc-sink.jar"
# the implementation of the message queue and the landing are add-on jars: they are mounted into
# the image, they are not built into it
MQ_JAR="$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar"
LANDING_JAR="$ROOT/cdc-sink-jdbc/target/cdc-sink-jdbc.jar"
REDIS_SCRIPT="$ROOT/scripts/redis-stream.py"
# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

WORK=${WORK:-/tmp/cdc-docker-e2e}

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_ROOT_USER=${MYSQL_ROOT_USER:-root}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-root}
CDC_USER=${CDC_USER:-cdc}
CDC_PASSWORD=${CDC_PASSWORD:-cdc123}

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
# the prefix of the keys of this run: it isolates the runs that share one Redis
REDIS_PREFIX=${REDIS_PREFIX:-"cdc-docker-e2e-$$-$(date +%s):"}

IMAGE_CAPTURE=${IMAGE_CAPTURE:-cdc-capture:e2e}
IMAGE_SINK=${IMAGE_SINK:-cdc-sink:e2e}
CONTAINER_CAPTURE=${CONTAINER_CAPTURE:-cdc-e2e-capture}
CONTAINER_SINK=${CONTAINER_SINK:-cdc-e2e-sink}
# the volume of the offset file of the capture: a named volume inherits the ownership of the
# image, so it is writable by the unprivileged user of the process
VOLUME_CAPTURE=${VOLUME_CAPTURE:-cdc-e2e-capture-data}
# the group of the sink: it is the consumer group of the stream of the source
GROUP_ID=${GROUP_ID:-"cdc-docker-e2e-$$"}

# the database of the source and the database of the destination
SOURCE_DB=${SOURCE_DB:-demo}
DEST_DB=${DEST_DB:-demo_dest}
# the ports of the applications: the containers share the network of the host
CAPTURE_PORT=${CAPTURE_PORT:-8090}
SINK_PORT=${SINK_PORT:-8091}
# how long the containers may take to be ready (seconds)
READY_TIMEOUT=${READY_TIMEOUT:-180}
# how long the row may take to land (seconds)
LAND_TIMEOUT=${LAND_TIMEOUT:-120}
# the row that is written into the source
ORDER_NO=${ORDER_NO:-"DOCKER-$$"}

FAILED=0
CHECKS=()

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$*"; CHECKS+=("PASS|$*"); }
fail() { printf '\033[1;31m  FAIL\033[0m %s\n' "$*"; CHECKS+=("FAIL|$*"); FAILED=1; }

cleanup() {
  docker rm -f "$CONTAINER_CAPTURE" "$CONTAINER_SINK" >/dev/null 2>&1 || true
  docker volume rm "$VOLUME_CAPTURE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mysql_root() {
  mysql -h"$MYSQL_HOST" -P"$MYSQL_PORT" -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASSWORD" "$@" 2>/dev/null
}

# The status of the health check of a container: healthy, unhealthy, starting or none (when the
# image carries no health check at all).
health_of() {
  docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
    "$1" 2>/dev/null || echo "unknown"
}

# The status of the readiness of an application: 200 when it can do its work.
ready_code() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://127.0.0.1:$1/ready" 2>/dev/null || echo "000"
}

# Waits until an application answers its readiness.
#
# wait_for_ready <port> <timeout>
wait_for_ready() {
  local port="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if [ "$(ready_code "$port")" = "200" ]; then
      return 0
    fi
    sleep 2
  done
  return 1
}

# Waits until the health check of a container succeeds.
#
# wait_for_healthy <container> <timeout>
wait_for_healthy() {
  local container="$1" timeout="$2"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    case "$(health_of "$container")" in
      healthy) return 0 ;;
      unhealthy) return 1 ;;
    esac
    sleep 2
  done
  return 1
}

# ---------------------------------------------------------------------------
# 0. the preconditions
# ---------------------------------------------------------------------------
[ -f "$CAPTURE_JAR" ] || { echo "the capture jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$SINK_JAR" ] || { echo "the sink jar is missing, run './mvnw clean package' first" >&2; exit 1; }
[ -f "$MQ_JAR" ] || { echo "the jar of the Redis Streams is missing, run './mvnw clean install' first" >&2; exit 1; }
[ -f "$LANDING_JAR" ] || { echo "the jar of the JDBC landing is missing, run './mvnw clean install' first" >&2; exit 1; }
command -v docker >/dev/null || { echo "docker is missing" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is missing" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is missing" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "docker does not work (the daemon is not reachable)" >&2; exit 1; }
mysql_root -e "SELECT 1" >/dev/null || { echo "MySQL is not reachable on $MYSQL_HOST:$MYSQL_PORT" >&2; exit 1; }
python3 "$REDIS_SCRIPT" --host "$REDIS_HOST" --port "$REDIS_PORT" ping >/dev/null 2>&1 \
  || { echo "Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; exit 1; }

rm -rf "$WORK"
mkdir -p "$WORK"

# ---------------------------------------------------------------------------
# 1. the images
# ---------------------------------------------------------------------------
log "the image of the capture"
if docker build -t "$IMAGE_CAPTURE" "$ROOT/cdc-capture" > "$WORK/build-capture.log" 2>&1; then
  pass "the image of the capture is built" "$IMAGE_CAPTURE"
else
  fail "the image of the capture did not build" "the log of the build is in $WORK/build-capture.log"
  tail -20 "$WORK/build-capture.log" >&2
  exit 1
fi

log "the image of the sink"
if docker build -t "$IMAGE_SINK" "$ROOT/cdc-sink" > "$WORK/build-sink.log" 2>&1; then
  pass "the image of the sink is built" "$IMAGE_SINK"
else
  fail "the image of the sink did not build" "the log of the build is in $WORK/build-sink.log"
  tail -20 "$WORK/build-sink.log" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# 2. the fixture
# ---------------------------------------------------------------------------
log "preparing the source database and the database of the destination"
# The source has to send the column names of the position in the binlog and the whole row: the
# capture needs the first one to rebuild the schema of a position that lies before a DDL, and the
# second one because the columns that did not change are not in the image of a row otherwise.
if ! enable_row_metadata; then
  fail "the source does not send the row metadata" \
       "the server did not accept binlog_row_metadata=FULL"
fi
if ! enable_row_image; then
  fail "the source does not send the whole row" \
       "the server did not accept binlog_row_image=FULL"
fi
info "the row metadata of the source is $(row_metadata_mode unknown), the row image is $(row_image_mode unknown)"

mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $SOURCE_DB;
DROP TABLE IF EXISTS $SOURCE_DB.t_order;
CREATE TABLE $SOURCE_DB.t_order (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note VARCHAR(64) NULL,
  PRIMARY KEY(id),
  UNIQUE KEY uk_order_no(order_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The database of the destination: the capture does not read it, so the row the sink lands does
-- not come back into the capture.
DROP DATABASE IF EXISTS $DEST_DB;
CREATE DATABASE $DEST_DB;

CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
FLUSH PRIVILEGES;
SQL
info "the fixture is ready"

# ---------------------------------------------------------------------------
# 3. the capture in its container
# ---------------------------------------------------------------------------
log "starting the capture in its container"
CAPTURE_ARGS="--server.port=$CAPTURE_PORT
--cdc.capture.mysql.host=$MYSQL_HOST
--cdc.capture.mysql.port=$MYSQL_PORT
--cdc.capture.mysql.username=$CDC_USER
--cdc.capture.mysql.password=$CDC_PASSWORD
--cdc.capture.mysql.include-databases=$SOURCE_DB
--cdc.capture.mq.type=redis
--cdc.capture.mq.options.host=$REDIS_HOST
--cdc.capture.mq.options.port=$REDIS_PORT
--cdc.capture.mq.options.key-prefix=$REDIS_PREFIX
--cdc.capture.mq.env=PROD"
docker rm -f "$CONTAINER_CAPTURE" >/dev/null 2>&1 || true
docker volume rm "$VOLUME_CAPTURE" >/dev/null 2>&1 || true
docker run -d --name "$CONTAINER_CAPTURE" --network host \
  -v "$MQ_JAR:/app/lib/cdc-mq-redis.jar:ro" \
  -v "$VOLUME_CAPTURE:/app/data" \
  -e "CDC_ARGS=$CAPTURE_ARGS" \
  -e "CDC_HEALTH_URL=http://localhost:$CAPTURE_PORT/ready" \
  "$IMAGE_CAPTURE" >/dev/null

if wait_for_ready "$CAPTURE_PORT" "$READY_TIMEOUT"; then
  pass "the capture in the container is ready" "it answers its readiness on the port $CAPTURE_PORT"
else
  fail "the capture in the container did not become ready" \
       "it did not answer its readiness on the port $CAPTURE_PORT"
  docker logs --tail 40 "$CONTAINER_CAPTURE" >&2 || true
  exit 1
fi

if wait_for_healthy "$CONTAINER_CAPTURE" "$READY_TIMEOUT"; then
  pass "the health check of the image of the capture succeeds"
else
  fail "the health check of the image of the capture did not succeed" \
       "the state of the container is $(health_of "$CONTAINER_CAPTURE")"
fi

# The process runs as the unprivileged user of the image: the volume of the offset file is
# writable by it, and the image does not need the rights of the root.
UID_IN_CONTAINER=$(docker exec "$CONTAINER_CAPTURE" id -u 2>/dev/null | tr -d '[:space:]' || true)
if [ "$UID_IN_CONTAINER" = "10001" ]; then
  pass "the capture in the container runs as the unprivileged user" "uid $UID_IN_CONTAINER"
else
  fail "the capture in the container does not run as the unprivileged user" \
       "the uid of the process is ${UID_IN_CONTAINER:-unknown}"
fi

# ---------------------------------------------------------------------------
# 4. the sink in its container
# ---------------------------------------------------------------------------
log "starting the sink in its container"
# The landing writes into another database of the server: without the schema the landing writes
# into the database of the source, and the row comes back into the capture.
SINK_ARGS="--server.port=$SINK_PORT
--cdc.sink.mq.type=redis
--cdc.sink.mq.options.host=$REDIS_HOST
--cdc.sink.mq.options.port=$REDIS_PORT
--cdc.sink.mq.options.key-prefix=$REDIS_PREFIX
--cdc.sink.mq.env=PROD
--cdc.sink.mq.group-id=$GROUP_ID
--cdc.sink.sink.type=jdbc
--cdc.sink.sink.options.url=jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$DEST_DB?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC
--cdc.sink.sink.options.schema=$DEST_DB
--cdc.sink.sink.options.username=$MYSQL_ROOT_USER
--cdc.sink.sink.options.password=$MYSQL_ROOT_PASSWORD"
docker rm -f "$CONTAINER_SINK" >/dev/null 2>&1 || true
docker run -d --name "$CONTAINER_SINK" --network host \
  -v "$MQ_JAR:/app/lib/cdc-mq-redis.jar:ro" \
  -v "$LANDING_JAR:/app/lib/cdc-sink-jdbc.jar:ro" \
  -e "CDC_ARGS=$SINK_ARGS" \
  -e "CDC_HEALTH_URL=http://localhost:$SINK_PORT/ready" \
  "$IMAGE_SINK" >/dev/null

if wait_for_ready "$SINK_PORT" "$READY_TIMEOUT"; then
  pass "the sink in the container is ready" "it answers its readiness on the port $SINK_PORT"
else
  fail "the sink in the container did not become ready" \
       "it did not answer its readiness on the port $SINK_PORT"
  docker logs --tail 40 "$CONTAINER_SINK" >&2 || true
  exit 1
fi

if wait_for_healthy "$CONTAINER_SINK" "$READY_TIMEOUT"; then
  pass "the health check of the image of the sink succeeds"
else
  fail "the health check of the image of the sink did not succeed" \
       "the state of the container is $(health_of "$CONTAINER_SINK")"
fi

UID_IN_CONTAINER=$(docker exec "$CONTAINER_SINK" id -u 2>/dev/null | tr -d '[:space:]' || true)
if [ "$UID_IN_CONTAINER" = "10001" ]; then
  pass "the sink in the container runs as the unprivileged user" "uid $UID_IN_CONTAINER"
else
  fail "the sink in the container does not run as the unprivileged user" \
       "the uid of the process is ${UID_IN_CONTAINER:-unknown}"
fi

# ---------------------------------------------------------------------------
# 5. the pipeline in the containers
# ---------------------------------------------------------------------------
log "writing a row into the source"
mysql_root "$SOURCE_DB" -e "
  INSERT INTO t_order(order_no,amount,qty,note) VALUES ('$ORDER_NO',12.3400,7,'docker');"
info "the row $ORDER_NO is in the source"

# The row has to land in the destination: it goes through the capture, the stream of the Redis
# and the sink, and all three of them run in a container of their own.
log "waiting for the row to land in the destination"
LANDED=""
DEADLINE=$(( $(date +%s) + LAND_TIMEOUT ))
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  # The table of the destination does not exist until the sink has created it: the query fails
  # until then, and that is not an error of the run.
  LANDED=$(mysql_root -N -B "$DEST_DB" \
    -e "SELECT CONCAT(order_no,'|',amount,'|',qty,'|',IFNULL(note,'')) FROM t_order WHERE order_no='$ORDER_NO';" \
    2>/dev/null | head -1 | tr -d '\r' || true)
  [ -n "$LANDED" ] && break
  sleep 2
done
if [ -n "$LANDED" ]; then
  pass "the row landed in the destination" "$LANDED"
  if [ "$LANDED" = "$ORDER_NO|12.3400|7|docker" ]; then
    pass "the values of the row are the ones of the source"
  else
    fail "the values of the row are not the ones of the source" \
         "the row of the destination is $LANDED"
  fi
else
  fail "the row did not land in the destination" \
       "there is no row $ORDER_NO in $DEST_DB.t_order"
  docker logs --tail 40 "$CONTAINER_CAPTURE" >&2 || true
  docker logs --tail 40 "$CONTAINER_SINK" >&2 || true
fi

# The capture has to publish the row into the queue: the stream of the table holds it.
PUBLISHED=$(python3 "$REDIS_SCRIPT" xlen --host "$REDIS_HOST" --port "$REDIS_PORT" \
  --key "${REDIS_PREFIX}flink.$SOURCE_DB.t_order" 2>/dev/null || echo 0)
case "$PUBLISHED" in
  '' | *[!0-9]* | 0)
    fail "the capture published nothing into the queue" \
         "the stream of the table is empty"
    ;;
  *)
    pass "the capture published the row into the queue" \
         "the stream of the table holds $PUBLISHED entries"
    ;;
esac

# ---------------------------------------------------------------------------
# 6. the report
# ---------------------------------------------------------------------------
{
  echo "### The end-to-end test of the images"
  echo
  echo "The capture and the sink run in a container of their own: the images are built, the"
  echo "processes are ready, they run as the unprivileged user, their health check succeeds, and"
  echo "a row of the source lands in the destination through them."
  echo
  echo "| the check | the verdict |"
  echo "| --- | --- |"
  for check in ${CHECKS[@]+"${CHECKS[@]}"}; do
    verdict="${check%%|*}"
    text="${check#*|}"
    # the pipe of the text would break the table of the report
    text="${text//|/\\|}"
    case "$verdict" in
      PASS) echo "| $text | ok |" ;;
      *) echo "| $text | **failed** |" ;;
    esac
  done
} > "$WORK/report.md"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ] && [ ! -s "$GITHUB_STEP_SUMMARY" ]; then
  cat "$WORK/report.md" >> "$GITHUB_STEP_SUMMARY"
fi

echo
if [ "$FAILED" = "0" ]; then
  printf '\033[1;32mthe end-to-end test of the images passed\033[0m\n'
else
  printf '\033[1;31mthe end-to-end test of the images FAILED\033[0m (the report is in %s)\n' "$WORK"
fi
exit "$FAILED"
