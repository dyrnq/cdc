#!/usr/bin/env bash
#
# The adapter of the message queue of the matrix.
#
# Every implementation of the queue is an add-on jar (no implementation is built in), and every
# one of them is configured the same way: the type and the options of the implementation. This
# file holds the four things the three implementations have to provide:
#
#   1. the jar of the implementation;
#   2. the options of the capture and of the sink (the options differ, the shape does not);
#   3. the name of the topic of the cell;
#   4. the broker: the driver starts the ones that are not there yet (once for the whole run).
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   WORK                   the directory of the run (the broker of the run writes its files there)
#   NAMESRV                the address of the name server of the RocketMQ

# The options of the queue, filled by mq_capture_args and mq_sink_args.
MQ_ARGS=()

# The address of the queue that the capture and the sink of the cell talk to. It is the address
# of the queue of the machine, unless the fault of the cell puts a proxy in front of it (the
# fault of the queue is injected into that proxy).
#
# The address is read when the options are built, not when the file is sourced: the driver sets
# the address of the queue of the machine after it sourced this file.
mq_redis_host()    { echo "${MQ_REDIS_HOST:-$REDIS_HOST}"; }
mq_redis_port()    { echo "${MQ_REDIS_PORT:-$REDIS_PORT}"; }
mq_kafka_brokers() { echo "${MQ_KAFKA_BROKERS:-$KAFKA_BROKERS}"; }
mq_namesrv()       { echo "${MQ_NAMESRV:-$NAMESRV}"; }

# The jar of the implementation of the message queue: mq_jar <mq>
mq_jar() {
  case "$1" in
    redis)    echo "$ROOT/cdc-mq-redis/target/cdc-mq-redis.jar" ;;
    kafka)    echo "$ROOT/cdc-mq-kafka/target/cdc-mq-kafka.jar" ;;
    rocketmq) echo "$ROOT/cdc-mq-rocketmq/target/cdc-mq-rocketmq.jar" ;;
    *)        echo "" ;;
  esac
}

# The options of the capture for the queue of the cell: mq_capture_args <mq>
# (the result is in MQ_ARGS).
mq_capture_args() {
  MQ_ARGS=()
  case "$1" in
    redis)
      MQ_ARGS=(
        --cdc.capture.mq.type=redis
        "--cdc.capture.mq.options.host=$(mq_redis_host)"
        "--cdc.capture.mq.options.port=$(mq_redis_port)"
        "--cdc.capture.mq.options.key-prefix=$CELL_PREFIX"
      )
      ;;
    kafka)
      MQ_ARGS=(
        --cdc.capture.mq.type=kafka
        "--cdc.capture.mq.options.bootstrap-servers=$(mq_kafka_brokers)"
        # one partition: the sink of the cell consumes the topic alone
        --cdc.capture.mq.options.topic-partitions=1
        --cdc.capture.mq.options.replication-factor=1
      )
      ;;
    rocketmq)
      MQ_ARGS=(
        --cdc.capture.mq.type=rocketmq
        "--cdc.capture.mq.options.namesrv=$(mq_namesrv)"
      )
      ;;
    *)
      echo "unknown message queue: $1" >&2
      return 1
      ;;
  esac
}

# The options of the sink for the queue of the cell: mq_sink_args <mq>
# (the result is in MQ_ARGS).
mq_sink_args() {
  MQ_ARGS=()
  case "$1" in
    redis)
      MQ_ARGS=(
        --cdc.sink.mq.type=redis
        "--cdc.sink.mq.options.host=$(mq_redis_host)"
        "--cdc.sink.mq.options.port=$(mq_redis_port)"
        "--cdc.sink.mq.options.key-prefix=$CELL_PREFIX"
      )
      ;;
    kafka)
      MQ_ARGS=(
        --cdc.sink.mq.type=kafka
        "--cdc.sink.mq.options.bootstrap-servers=$(mq_kafka_brokers)"
        # The sink subscribes to a pattern, not to a list of topics: the list does not bind
        # reliably on the command line (see the note of cdc-capture/src/main/resources/app.yml).
        # The metadata of the client is refreshed every second, so that a topic that appears
        # while the sink runs is picked up quickly (the default of the client is five minutes).
        "--cdc.sink.mq.options.metadata.max.age.ms=1000"
      )
      ;;
    rocketmq)
      MQ_ARGS=(
        --cdc.sink.mq.type=rocketmq
        "--cdc.sink.mq.options.namesrv=$(mq_namesrv)"
      )
      ;;
    *)
      echo "unknown message queue: $1" >&2
      return 1
      ;;
  esac
}

# The name of the topic of the cell, in the CDC topic space.
mq_topic() {
  echo "flink.$DB.$TABLE"
}

# The pattern the sink subscribes to: only the topic of the cell.
mq_topic_pattern() {
  echo "^flink\\.$DB\\.$TABLE$"
}

# ---------------------------------------------------------------------------
# the brokers
# ---------------------------------------------------------------------------
#
# The driver starts the brokers that are not there yet and stops the ones it started. The Redis
# of the machine is used as it is (it is the queue of most of the other scripts too), the Kafka
# and the RocketMQ are started when they are not reachable.
#
# The Kafka and the RocketMQ of the run are its own: they listen on their own ports, and they are
# thrown away at the end of the run. A broker that is kept from one run to the next holds the
# topics of the cells that ran before, and the consumer group of a cell starts where it stopped
# the last time: the cell would read the messages of the previous run instead of its own.

# The Kafka of the run: a single node in the KRaft mode (the image carries the configuration of
# it).
start_kafka() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local image="${MATRIX_KAFKA_IMAGE:-apache/kafka:3.7.0}"
  local name="${MATRIX_KAFKA_CONTAINER:-cdc-matrix-kafka}"
  log "starting the Kafka (the image $image)"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" \
    -p "$KAFKA_PORT:9092" \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$KAFKA_PORT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_NUM_PARTITIONS=1 \
    "$image" >/dev/null || {
    echo "the Kafka did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  STARTED_KAFKA=1
  # the broker needs a moment before it accepts a connection
  wait_for_port 127.0.0.1 "$KAFKA_PORT" 120
}

stop_kafka() {
  [ "${STARTED_KAFKA:-0}" = "1" ] || return 0
  docker rm -f "${MATRIX_KAFKA_CONTAINER:-cdc-matrix-kafka}" >/dev/null 2>&1 || true
  STARTED_KAFKA=0
}

# The containers of the RocketMQ of the run and the ports it listens on. They are not the ones of
# the default installation: the port 9876 is often taken by another RocketMQ on a development
# machine, and the broker of the run has to be the one of the run (see the comment above).
ROCKETMQ_NAMESRV_CONTAINER=${MATRIX_ROCKETMQ_NAMESRV_CONTAINER:-cdc-matrix-namesrv}
ROCKETMQ_BROKER_CONTAINER=${MATRIX_ROCKETMQ_BROKER_CONTAINER:-cdc-matrix-broker}
ROCKETMQ_NAMESRV_PORT=${MATRIX_ROCKETMQ_NAMESRV_PORT:-19876}
ROCKETMQ_BROKER_PORT=${MATRIX_ROCKETMQ_BROKER_PORT:-10921}

# The RocketMQ of the run: a name server and a broker, the same way the script of the RocketMQ
# starts them.
start_rocketmq() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local image="${MATRIX_ROCKETMQ_IMAGE:-apache/rocketmq:5.3.0}"
  local network="${MATRIX_ROCKETMQ_NETWORK:-cdc-matrix-rocketmq}"
  local namesrv="$ROCKETMQ_NAMESRV_CONTAINER"
  local broker="$ROCKETMQ_BROKER_CONTAINER"
  local namesrv_port="$ROCKETMQ_NAMESRV_PORT"
  local broker_port="$ROCKETMQ_BROKER_PORT"

  for p in "$namesrv_port" "$broker_port" "$((broker_port + 1))"; do
    if port_open 127.0.0.1 "$p"; then
      echo "the port $p is in use: the RocketMQ cannot be published on it" >&2
      return 1
    fi
  done

  mkdir -p "$WORK/rocketmq"
  cat > "$WORK/rocketmq/namesrv.conf" <<EOF
listenPort=$namesrv_port
EOF
  cat > "$WORK/rocketmq/broker.conf" <<EOF
brokerClusterName = DefaultCluster
brokerName = broker-a
brokerId = 0
brokerRole = ASYNC_MASTER
flushDiskType = ASYNC_FLUSH
namesrvAddr = $namesrv:$namesrv_port
brokerIP1 = 127.0.0.1
listenPort = $broker_port
EOF

  log "starting the RocketMQ (the image $image)"
  docker rm -f "$namesrv" "$broker" >/dev/null 2>&1 || true
  docker network inspect "$network" >/dev/null 2>&1 || docker network create "$network" >/dev/null
  docker run -d --name "$namesrv" --network "$network" \
    -p "$namesrv_port:$namesrv_port" \
    -v "$WORK/rocketmq/namesrv.conf:/tmp/namesrv.conf:ro" \
    "$image" nameserver -c /tmp/namesrv.conf >/dev/null || {
    echo "the name server of the RocketMQ did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  docker run -d --name "$broker" --network "$network" \
    -e "NAMESRV_ADDR=$namesrv:$namesrv_port" \
    -p "$broker_port:$broker_port" -p "$((broker_port + 1)):$((broker_port + 1))" \
    -v "$WORK/rocketmq/broker.conf:/tmp/broker-ci.conf:ro" \
    "$image" broker -c /tmp/broker-ci.conf >/dev/null || {
    echo "the broker of the RocketMQ did not start: the image $image could not be pulled or run" >&2
    return 1
  }
  STARTED_ROCKETMQ=1

  # the broker has to register with the name server
  local deadline=$(( $(date +%s) + 120 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if docker exec "$broker" sh mqadmin clusterList -n "$namesrv:$namesrv_port" 2>/dev/null \
       | grep -q "DefaultCluster"; then
      NAMESRV="127.0.0.1:$namesrv_port"
      return 0
    fi
    sleep 2
  done
  return 1
}

stop_rocketmq() {
  [ "${STARTED_ROCKETMQ:-0}" = "1" ] || return 0
  docker rm -f "$ROCKETMQ_BROKER_CONTAINER" "$ROCKETMQ_NAMESRV_CONTAINER" >/dev/null 2>&1 || true
  docker network rm "${MATRIX_ROCKETMQ_NETWORK:-cdc-matrix-rocketmq}" >/dev/null 2>&1 || true
  STARTED_ROCKETMQ=0
}

# Makes sure that the broker of the queue of the cell is there: mq_prepare_broker <mq>
#
# The Redis of the machine is used as it is. The Kafka and the RocketMQ are started when they do
# not answer, unless the run says otherwise (MATRIX_KAFKA_MANAGE / MATRIX_ROCKETMQ_MANAGE:
# auto = start it when it is not there, 1 = always start one, 0 = never).
mq_prepare_broker() {
  case "$1" in
    redis)
      port_open "$REDIS_HOST" "$REDIS_PORT" \
        || { echo "the Redis is not reachable on $REDIS_HOST:$REDIS_PORT" >&2; return 1; }
      ;;
    kafka)
      case "${MATRIX_KAFKA_MANAGE:-auto}" in
        0) ;;
        1) start_kafka || return 1 ;;
        *)
          if ! port_open 127.0.0.1 "$KAFKA_PORT"; then
            start_kafka || return 1
          fi
          ;;
      esac
      wait_for_port 127.0.0.1 "$KAFKA_PORT" 120 \
        || { echo "the Kafka is not reachable on 127.0.0.1:$KAFKA_PORT" >&2; return 1; }
      ;;
    rocketmq)
      local host="${NAMESRV%%:*}" port="${NAMESRV##*:}"
      case "${MATRIX_ROCKETMQ_MANAGE:-auto}" in
        0) ;;
        1) start_rocketmq || return 1 ;;
        *)
          if ! port_open "$host" "$port"; then
            start_rocketmq || return 1
          fi
          ;;
      esac
      wait_for_port "$host" "$port" 120 \
        || { echo "the RocketMQ is not reachable on $NAMESRV" >&2; return 1; }
      ;;
    *)
      echo "unknown message queue: $1" >&2
      return 1
      ;;
  esac
}

# Prepares the topic of the cell: mq_prepare_topic <mq>
#
# The topic of the RocketMQ is created on the broker before the capture publishes into it, and it
# gets a single queue. The broker creates a topic with four queues when the first message
# arrives, and the stream of a table is one ordered stream (the order of the binlog): the DDL of
# the table has no key of its own, so it would land in another queue and could arrive before the
# rows it concerns - the sink would then apply it to a schema that does not have it yet. It is the
# same guarantee as the single partition of a Kafka topic (the option "topic-partitions" of the
# Kafka implementation).
#
# The Kafka does not need it: the capture creates its topics with a single partition itself.
mq_prepare_topic() {
  case "$1" in
    rocketmq)
      # The tools of the broker are only there when the run started the broker itself.
      [ "${STARTED_ROCKETMQ:-0}" = "1" ] || return 0
      # The name of the topic on the broker: the dots of the CDC topic name are the separator.
      local physical
      physical=$(printf '%s' "$(mq_topic)" | tr '.' '-')
      docker exec "$ROCKETMQ_BROKER_CONTAINER" sh mqadmin updateTopic \
        -n "$ROCKETMQ_NAMESRV_CONTAINER:$ROCKETMQ_NAMESRV_PORT" \
        -c DefaultCluster -t "$physical" -r 1 -w 1 >/dev/null 2>&1 \
        || echo "the topic $physical could not be created on the broker" >&2
      ;;
  esac
}
