#!/usr/bin/env bash
#
# Stops the application.
#
#   ./bin/stop.sh
#
# The process is asked to stop with a TERM, and it is killed when it does not stop in time.
#
# The environment:
#   CDC_PIDFILE        the pid file of the application
#   CDC_STOP_TIMEOUT   the seconds the script waits for the process to go down (default: 30)

set -euo pipefail

source "$(dirname "$0")/common.sh"

pid=$(running_pid || true)
if [ -z "$pid" ]; then
  echo "$APP is not running"
  rm -f "$PIDFILE"
  exit 0
fi

kill "$pid"

waited=0
while [ "$waited" -lt "$STOP_TIMEOUT" ]; do
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$PIDFILE"
    echo "$APP stopped (pid $pid)"
    exit 0
  fi
  sleep 1
  waited=$((waited + 1))
done

echo "$APP did not stop in ${STOP_TIMEOUT}s, it is killed (pid $pid)" >&2
kill -9 "$pid" 2>/dev/null || true
rm -f "$PIDFILE"
exit 0
