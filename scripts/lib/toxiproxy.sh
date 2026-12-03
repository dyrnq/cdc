#!/usr/bin/env bash
#
# The adapter of the toxiproxy: the fault injection of the tests.
#
# The toxiproxy sits between a test and a server: the test talks to the proxy, the proxy talks to
# the server, and the fault is injected into the proxy. The proxy works on the TCP level, so the
# client sees a server that stops answering - which is what a network partition, a slow link or a
# restart of the server looks like. The server itself is never touched, so the tests that run at
# the same time do not disturb each other.
#
# The types of the fault:
#   partition  the proxy closes the connections that are open and refuses the new ones: the
#              client loses its connection and has to reconnect (a network partition);
#   timeout    the connection dies a few seconds after it is made: a broken connection, in the
#              middle of the stream;
#   latency    the data is delayed: a slow server (its IO is slow) or a slow link;
#   bandwidth  the data is slow: the same, with a limit of the throughput.
#
# The file is sourced, it is not a program.
#
# The environment (the test sets it):
#   TOXIPROXY_API            the address of the API of the toxiproxy (default 127.0.0.1:8474)
#   TOXIPROXY_MANAGE         auto (use the toxiproxy of the machine when there is one, start one
#                            otherwise), 1 (always start one), 0 (never start one)
#   TOXIPROXY_IMAGE          the image of the toxiproxy
#   TOXIPROXY_CONTAINER      the name of the container of the toxiproxy
#   FAULT_TIMEOUT_MS         how long a connection of the fault "timeout" lives (default 3000)
#   FAULT_LATENCY_MS         the delay of the fault "latency" (default 2000)
#   FAULT_RATE_KB            the rate of the fault "bandwidth" (default 32 KB/s)

# The address of the API of the toxiproxy.
TOXIPROXY_API=${TOXIPROXY_API:-127.0.0.1:8474}
# The image of the toxiproxy.
TOXIPROXY_IMAGE=${TOXIPROXY_IMAGE:-shopify/toxiproxy:latest}
# The name of the container of the toxiproxy.
TOXIPROXY_CONTAINER=${TOXIPROXY_CONTAINER:-cdc-toxiproxy}

# The broker that the run started.
STARTED_TOXIPROXY=0

# ---------------------------------------------------------------------------
# the toxiproxy
# ---------------------------------------------------------------------------

# The API of the toxiproxy: toxiproxy_api <method> <path> [body]
#
# The answer is the body of the answer of the API (empty when the API does not answer).
toxiproxy_api() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -s --max-time 10 -X "$method" -H 'Content-Type: application/json' \
      -d "$body" "http://${TOXIPROXY_API}${path}" 2>/dev/null
  else
    curl -s --max-time 10 -X "$method" "http://${TOXIPROXY_API}${path}" 2>/dev/null
  fi
}

# Whether the API of the toxiproxy answers: toxiproxy_running
toxiproxy_running() {
  [ -n "$(toxiproxy_api GET /version)" ]
}

# Starts the toxiproxy of the run: toxiproxy_start
#
# The container shares the network of the host: the proxies it creates listen on the host, and
# the tests reach them on 127.0.0.1.
toxiproxy_start() {
  command -v docker >/dev/null || { echo "docker is missing" >&2; return 1; }
  local name="$TOXIPROXY_CONTAINER"
  log "starting the toxiproxy (the image $TOXIPROXY_IMAGE)"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" --network host "$TOXIPROXY_IMAGE" -host=0.0.0.0 >/dev/null || {
    echo "the toxiproxy did not start: the image $TOXIPROXY_IMAGE could not be pulled or run" >&2
    return 1
  }
  STARTED_TOXIPROXY=1

  local deadline=$(( $(date +%s) + 60 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    toxiproxy_running && return 0
    sleep 1
  done
  echo "the toxiproxy did not become ready on $TOXIPROXY_API" >&2
  return 1
}

# Stops the toxiproxy that the run started: stop_toxiproxy
stop_toxiproxy() {
  [ "${STARTED_TOXIPROXY:-0}" = "1" ] || return 0
  docker rm -f "$TOXIPROXY_CONTAINER" >/dev/null 2>&1 || true
  STARTED_TOXIPROXY=0
}

# Makes sure that there is a toxiproxy to inject the faults into: toxiproxy_prepare
#
# The one of the machine is used when it is there (the run says otherwise with
# TOXIPROXY_MANAGE: auto = use it when it is there, 1 = always start one, 0 = never).
toxiproxy_prepare() {
  case "${TOXIPROXY_MANAGE:-auto}" in
    0) ;;
    1)
      toxiproxy_start || return 1
      ;;
    *)
      if toxiproxy_running; then
        return 0
      fi
      toxiproxy_start || return 1
      ;;
  esac
  if ! toxiproxy_running; then
    echo "there is no toxiproxy on $TOXIPROXY_API" >&2
    return 1
  fi
  return 0
}

# ---------------------------------------------------------------------------
# the proxies
# ---------------------------------------------------------------------------

# Creates the proxy of a server: proxy_create <name> <host> <port>
#
# The port of the proxy is asked of the kernel (the port 0 of the listen address), so the tests
# that run at the same time never fight for a port. The port is echoed.
proxy_create() {
  local name="$1" host="$2" port="$3"
  toxiproxy_api POST /proxies \
    "{\"name\":\"$name\",\"listen\":\"127.0.0.1:0\",\"upstream\":\"$host:$port\",\"enabled\":true}" \
    | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin)["listen"].split(":")[1])
except Exception:
    sys.exit(0)
' 2>/dev/null
}

# Removes the proxy of a server: proxy_delete <name>
proxy_delete() {
  toxiproxy_api DELETE "/proxies/$1" >/dev/null
}

# ---------------------------------------------------------------------------
# the fault
# ---------------------------------------------------------------------------

# The fault itself: fault_inject <type> <proxy> [<proxy>...]
#
#   partition  the proxy is disabled: the connections that are open are closed and the new ones
#              are refused;
#   timeout    the connection dies a few seconds after it is made;
#   latency    the data is delayed;
#   bandwidth  the data is slow.
fault_inject() {
  local type="$1"
  shift
  case "$type" in
    partition)
      fault_inject_one "cut" "partition" "$@"
      ;;
    timeout)
      fault_inject_one "cut" "timeout" "$@"
      ;;
    latency)
      fault_inject_one "slow" "latency" "$@"
      ;;
    bandwidth)
      fault_inject_one "slow" "bandwidth" "$@"
      ;;
    *)
      echo "unknown fault: $type" >&2
      return 1
      ;;
  esac
}

# The fault in the proxies: fault_inject_one <toxic-name> <type> <proxy> [<proxy>...]
fault_inject_one() {
  local toxic="$1" type="$2"
  shift 2
  local name
  for name in "$@"; do
    [ -n "$name" ] || continue
    case "$type" in
      partition)
        toxiproxy_api POST "/proxies/$name" '{"enabled":false}' >/dev/null
        ;;
      timeout)
        # The connection dies a few seconds after it is made: the client loses its connection in
        # the middle of the stream, and every connection it makes afterwards dies in the same
        # way (the handshake does not finish either).
        toxiproxy_api POST "/proxies/$name/toxics" \
          "{\"name\":\"$toxic\",\"type\":\"timeout\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"timeout\":${FAULT_TIMEOUT_MS:-3000}}}" \
          >/dev/null
        ;;
      latency)
        toxiproxy_api POST "/proxies/$name/toxics" \
          "{\"name\":\"$toxic\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"latency\":${FAULT_LATENCY_MS:-2000},\"jitter\":0}}" \
          >/dev/null
        ;;
      bandwidth)
        toxiproxy_api POST "/proxies/$name/toxics" \
          "{\"name\":\"$toxic\",\"type\":\"bandwidth\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"rate\":${FAULT_RATE_KB:-32}}}" \
          >/dev/null
        ;;
    esac
  done
}

# The fault is over: fault_release <proxy> [<proxy>...]
fault_release() {
  local name
  for name in "$@"; do
    [ -n "$name" ] || continue
    toxiproxy_api DELETE "/proxies/$name/toxics/cut" >/dev/null
    toxiproxy_api DELETE "/proxies/$name/toxics/slow" >/dev/null
    toxiproxy_api POST "/proxies/$name" '{"enabled":true}' >/dev/null
  done
}

# Whether the fault breaks the connection (the others only make it slow): fault_breaks <type>
fault_breaks() {
  case "$1" in
    partition|timeout) return 0 ;;
    *) return 1 ;;
  esac
}
