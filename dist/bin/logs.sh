#!/usr/bin/env bash
#
# Follows the log of the application.
#
#   ./bin/logs.sh
#
# The last hundred lines are printed, and then the file is followed. The command that follows the
# log is "tail -f", so the options of tail can be given after "--".
#
# The environment:
#   CDC_LOG            the log of the application

set -euo pipefail

source "$(dirname "$0")/common.sh"

if [ ! -f "$LOGFILE" ]; then
  echo "the log of $APP does not exist yet: $LOGFILE" >&2
  exit 1
fi

exec tail -n 100 -f "$LOGFILE" "$@"
