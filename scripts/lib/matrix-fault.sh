#!/usr/bin/env bash
#
# The adapter of the fault injection of the matrix.
#
# The cells of a run share the source and the queue, so a fault on the server itself would break
# the other cells as well. The toxiproxy sits between the cell and the server: the cell talks to
# the proxy, the proxy talks to the server, and the fault is injected into the proxy of the cell
# alone. The proxy works on the TCP level, so the capture sees a source that stops answering -
# which is what a network partition, a slow link or a restart of the source looks like.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   MATRIX_FAULT             the type of the fault (auto, none, partition, timeout, latency,
#                            bandwidth; auto rotates the type over the faulted cells)
#   MATRIX_FAULT_EVERY       how many cells there are between two faulted ones (default 3)
#   MATRIX_FAULT_SECONDS     how long the fault lasts (default 8)
#
# The toxiproxy itself is the adapter of scripts/lib/toxiproxy.sh: the types of the fault and
# the way they are injected live there. This file holds the part that is specific to the matrix:
# the plan of the faults and the proxies of a cell.

# shellcheck source=scripts/lib/toxiproxy.sh
. "$ROOT/scripts/lib/toxiproxy.sh"

# ---------------------------------------------------------------------------
# the plan of the faults
# ---------------------------------------------------------------------------

# The types of the fault, in the order they are handed out.
FAULT_TYPES=(partition timeout latency bandwidth)

# Whether the cell with the index <index> is faulted: fault_cell_enabled <index>
#
# Every MATRIX_FAULT_EVERY-th cell is faulted, so that the faults are spread over the matrix
# instead of hitting every cell (the cells that run at the same time do not disturb each other:
# the proxies are theirs).
fault_cell_enabled() {
  case "${MATRIX_FAULT:-auto}" in
    none) return 1 ;;
  esac
  local every="${MATRIX_FAULT_EVERY:-3}"
  [ "$every" -gt 0 ] 2>/dev/null || return 1
  [ $(( $1 % every )) -eq 0 ]
}

# The type of the fault of the n-th faulted cell of the run: fault_type_for <n>
#
# With MATRIX_FAULT=auto the types rotate, so that a run that has four faulted cells covers all
# of them. Any other value of MATRIX_FAULT is the type of every faulted cell.
fault_type_for() {
  case "${MATRIX_FAULT:-auto}" in
    auto) echo "${FAULT_TYPES[$(( $1 % ${#FAULT_TYPES[@]} ))]}" ;;
    none) echo "" ;;
    *)    echo "$MATRIX_FAULT" ;;
  esac
}

# ---------------------------------------------------------------------------
# the proxies of a cell
# ---------------------------------------------------------------------------

# The name of the proxy of the source of the cell: the capture reads the binlog through it.
FAULT_SOURCE_NAME=""
# The name of the proxy of the queue of the cell: the capture publishes into it.
FAULT_MQ_NAME=""
FAULT_SOURCE_HOST=""
FAULT_SOURCE_PORT=""
FAULT_MQ_HOST=""
FAULT_MQ_PORT=""

# The proxies of the cell: fault_cell_prepare <cell> <source-host> <source-port> <mq>
#
# The proxy of the source is always created, the proxy of the queue only when the client of the
# queue talks to one server (the Redis is such a server). The Kafka and the RocketMQ give the
# address of the broker to their clients, so a proxy in front of the bootstrap server (the Kafka)
# or of the name server (the RocketMQ) would only carry the metadata of the client.
fault_cell_prepare() {
  local cell="$1" host="$2" port="$3" mq="$4"
  FAULT_SOURCE_NAME="mx-source-$cell"
  FAULT_MQ_NAME=""
  FAULT_SOURCE_HOST=""
  FAULT_SOURCE_PORT=""
  FAULT_MQ_HOST=""
  FAULT_MQ_PORT=""

  local proxy_port
  proxy_port=$(proxy_create "$FAULT_SOURCE_NAME" "$host" "$port")
  if [ -z "$proxy_port" ]; then
    echo "the proxy of the source of the cell $cell could not be created" >&2
    return 1
  fi
  FAULT_SOURCE_HOST="127.0.0.1"
  FAULT_SOURCE_PORT="$proxy_port"

  if [ "$mq" = "redis" ]; then
    FAULT_MQ_NAME="mx-mq-$cell"
    proxy_port=$(proxy_create "$FAULT_MQ_NAME" "$REDIS_HOST" "$REDIS_PORT")
    if [ -n "$proxy_port" ]; then
      FAULT_MQ_HOST="127.0.0.1"
      FAULT_MQ_PORT="$proxy_port"
    else
      FAULT_MQ_NAME=""
    fi
  fi
  return 0
}

# The proxies of the cell are removed: fault_cell_cleanup <cell>
fault_cell_cleanup() {
  [ -n "${FAULT_SOURCE_NAME:-}" ] && proxy_delete "$FAULT_SOURCE_NAME"
  [ -n "${FAULT_MQ_NAME:-}" ] && proxy_delete "$FAULT_MQ_NAME"
  FAULT_SOURCE_NAME=""
  FAULT_MQ_NAME=""
  FAULT_SOURCE_HOST=""
  FAULT_SOURCE_PORT=""
  FAULT_MQ_HOST=""
  FAULT_MQ_PORT=""
}

# The fault of the cell: fault_cell_inject <type>
#
# The fault is injected into the proxies of the cell: the source stops answering and the queue
# does too. A row is written while the fault is on: it has to cross the fault and land in the
# destination, the capture has to reconnect, and the position must not go backwards.
fault_cell_inject() {
  fault_inject "$1" "$FAULT_SOURCE_NAME" "$FAULT_MQ_NAME"
}

# The fault of the cell is over: fault_cell_release
fault_cell_release() {
  fault_release "$FAULT_SOURCE_NAME" "$FAULT_MQ_NAME"
}
