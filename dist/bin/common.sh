#!/usr/bin/env bash
#
# The helpers of the scripts of the service. They are shared by start.sh, stop.sh, status.sh,
# restart.sh and logs.sh, and they are the same for the capture and for the sink.
#
# The application is found by its launcher: the file of the bin/ directory that is not a script
# (the launcher of the capture is cdc-capture, the one of the sink is cdc-sink). The name of the
# application is also the name of its jar, of its pid file and of its log.

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(dirname "$HERE")

# The name of the application, e.g. cdc-capture.
app_name() {
  local candidate
  for candidate in "$HERE"/cdc-*; do
    [ -f "$candidate" ] || continue
    case "$candidate" in
      *.sh) continue ;;
    esac
    basename "$candidate"
    return 0
  done
  return 1
}

APP=${CDC_APP:-$(app_name || true)}
if [ -z "$APP" ]; then
  echo "the application is missing: there is no launcher in $HERE" >&2
  exit 1
fi

# The fat jar of the application, the directory of the add-ons, the launcher.
JAR=${CDC_JAR:-$ROOT/$APP.jar}
LIB=${CDC_LIB:-$ROOT/lib}
LAUNCHER=$HERE/$APP

# The state of the process: the pid file, the arguments of the last start and the log.
RUN_DIR=$ROOT/run
LOG_DIR=$ROOT/logs
PIDFILE=${CDC_PIDFILE:-$RUN_DIR/$APP.pid}
ARGSFILE=$RUN_DIR/$APP.args
LOGFILE=${CDC_LOG:-$LOG_DIR/$APP.log}

# How long the scripts wait: the start for the process to come up, the stop for the process to
# go down.
START_GRACE=${CDC_START_GRACE:-3}
STOP_TIMEOUT=${CDC_STOP_TIMEOUT:-30}

# The pid of the running process, or nothing when it is not running.
running_pid() {
  [ -f "$PIDFILE" ] || return 1
  local pid
  pid=$(cat "$PIDFILE" 2>/dev/null || true)
  case "$pid" in
    '' | *[!0-9]*) return 1 ;;
  esac
  kill -0 "$pid" 2>/dev/null || return 1
  echo "$pid"
}

# How long the process has been running, in seconds.
uptime_of() {
  local pid=$1 start now uptime hz
  [ -r "/proc/$pid/stat" ] || return 1
  # The field 22 of the line is the moment the process started, in ticks since the boot.
  start=$(awk '{ print $22 }' "/proc/$pid/stat" 2>/dev/null || true)
  now=$(awk '{ print $1 }' /proc/uptime 2>/dev/null || true)
  hz=$(getconf CLK_TCK 2>/dev/null || echo 100)
  case "$start$now$hz" in
    '' | *[!0-9.]*) return 1 ;;
  esac
  uptime=$(awk -v now="$now" -v start="$start" -v hz="$hz" 'BEGIN { printf "%d", now - start / hz }')
  echo "$uptime"
}
