#!/usr/bin/env bash
#
# Tells whether the application is running.
#
#   ./bin/status.sh
#
# The exit code is 0 when the application runs and 1 when it does not, so that the script can be
# used in a test or in a monitor.
#
# The environment:
#   CDC_PIDFILE        the pid file of the application

set -euo pipefail

source "$(dirname "$0")/common.sh"

pid=$(running_pid || true)
if [ -z "$pid" ]; then
  echo "$APP is not running"
  exit 1
fi

uptime=$(uptime_of "$pid" || echo "")
if [ -n "$uptime" ]; then
  echo "$APP is running (pid $pid, up for ${uptime}s)"
else
  echo "$APP is running (pid $pid)"
fi
exit 0
