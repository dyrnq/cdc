#!/usr/bin/env bash
#
# Stops the application and starts it again, with the arguments of the last start.
#
#   ./bin/restart.sh
#
# The environment:
#   CDC_PIDFILE        the pid file of the application
#   CDC_STOP_TIMEOUT   the seconds the script waits for the process to go down (default: 30)
#   CDC_START_GRACE    the seconds the script waits for the process to come up (default: 3)

set -euo pipefail

source "$(dirname "$0")/common.sh"

# The arguments of the last start, one per line. The file is written by start.sh.
args=()
if [ -f "$ARGSFILE" ]; then
  while IFS= read -r line; do
    [ -n "$line" ] && args+=("$line")
  done < "$ARGSFILE"
fi

"$HERE/stop.sh"
"$HERE/start.sh" "${args[@]+"${args[@]}"}"
