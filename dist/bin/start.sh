#!/usr/bin/env bash
#
# Starts the application in the background.
#
#   ./bin/start.sh [--cdc.capture.mysql.host=10.0.0.9]
#
# The process is started with nohup, its output goes to the log of the application, and its pid
# is written to the pid file. The arguments of the run are remembered, so that restart.sh starts
# the application the same way again.
#
# The environment:
#   CDC_JAR            the fat jar of the application
#   CDC_LIB            the directory of the add-ons
#   CDC_LOG            the log of the application
#   CDC_PIDFILE        the pid file of the application
#   CDC_START_GRACE    the seconds the script waits for the process to come up (default: 3)
#   JAVA_OPTS          the options of the JVM
#   TZ                 the time zone of the process (-Duser.timezone)

set -euo pipefail

source "$(dirname "$0")/common.sh"

pid=$(running_pid || true)
if [ -n "$pid" ]; then
  echo "$APP is already running (pid $pid)"
  exit 1
fi

if [ ! -f "$JAR" ]; then
  echo "the jar of the application is missing: $JAR" >&2
  exit 1
fi

mkdir -p "$RUN_DIR" "$LOG_DIR"

# The working directory of the process is the root of the distribution: the relative paths of the
# configuration (the file of the offset, for instance) then land in the directory of the
# application, and not in the directory the operator happened to be in.
cd "$ROOT"

# The arguments of this run, so that restart.sh can repeat them.
printf '%s\n' "$@" > "$ARGSFILE"

nohup "$LAUNCHER" "$@" >> "$LOGFILE" 2>&1 &
pid=$!
echo "$pid" > "$PIDFILE"

# The launcher execs the JVM, so the pid is the one of the process itself.
sleep "$START_GRACE"
if ! kill -0 "$pid" 2>/dev/null; then
  rm -f "$PIDFILE"
  echo "$APP did not start, the last lines of $LOGFILE:" >&2
  # The reason of the failure is the last error of the log: it is printed with the lines that
  # follow it, so that the operator reads it without opening the file. The error is a message that
  # says what to do, and it is longer than the last lines of the log.
  if ! awk '/SEVERE/{last=NR} {lines[NR]=$0} END{if (last==0) exit 1; for (i=last; i<=NR; i++) print lines[i]}' "$LOGFILE" >&2; then
    tail -n 20 "$LOGFILE" >&2 || true
  fi
  exit 1
fi

echo "$APP started (pid $pid)"
echo "the log is $LOGFILE"
