#!/usr/bin/env bash
#
# The helpers of the end-to-end matrix.
#
# The three axes of the product (the message queue, the HA mode and the landing of the sink) are
# crossed with each other: every combination of them is a cell of the matrix, and every cell is
# verified the same way. This file holds what every cell needs: the output, the JSON of the
# control plane, the clients of the databases and the fixture of the source.
#
# The file is sourced, it is not a program: it defines the functions and reads the environment.
#
# The environment (the driver sets it):
#   MYSQL_HOST, MYSQL_PORT, MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the source MySQL
#   PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE            the destination PostgreSQL
#   PG_CONTAINER                     the container of the PostgreSQL (when psql is not installed)
#   CDC_USER, CDC_PASSWORD           the account of the capture
#   CELL_DIR                         the directory of the cell (the logs, the checks, the snapshots)
#   CHECKS                           the file of the checks of the cell

# shellcheck source=scripts/lib/mysql-source.sh
. "$ROOT/scripts/lib/mysql-source.sh"

# The columns of the table of the test: the key of the row first, then the compared columns.
# The TSV of the source and of the destination have this shape:
#   id <TAB> id <TAB> order_no <TAB> amount <TAB> qty <TAB> note
# The first column is the key of the message (the primary key of the row), the second one is the
# column "id" itself: the report of the chaos test uses the same shape.
MATRIX_COLUMNS="id,order_no,amount,qty,note"

# ---------------------------------------------------------------------------
# the output
# ---------------------------------------------------------------------------
log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }

# The result of a check of the cell: it goes into the file of the checks, the report of the cell
# and the report of the matrix read it.
record() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$CHECKS" 2>/dev/null || true
}

# A check that passed and a check that failed. A failed check does not stop the cell: the rest of
# the checks say more about the failure than the first one does.
pass() { printf '\033[1;32m  PASS\033[0m %s\n' "$1"; record ok "$1" "${2:-}"; }
fail() {
  printf '\033[1;31m  FAIL\033[0m %s\n' "$1"
  record failed "$1" "${2:-}"
  CELL_FAILED=1
  # the detail of the failure is the one the report of the matrix shows
  CELL_DETAIL="${2:-$1}"
}

# ---------------------------------------------------------------------------
# the control plane
# ---------------------------------------------------------------------------

# The value of a field of the JSON of an endpoint: json_get <url> <path>
# (the path is dotted, e.g. counters.handled; an empty string when the endpoint is unreachable).
json_get() {
  { curl -s --max-time 3 "$1" 2>/dev/null || true; } | python3 -c '
import json, sys
path = sys.argv[1].split(".")
try:
    value = json.load(sys.stdin)
except Exception:
    print("")
    sys.exit(0)
for part in path:
    if isinstance(value, dict):
        value = value.get(part)
    else:
        value = None
    if value is None:
        break
if isinstance(value, (dict, list)):
    print(json.dumps(value))
elif value is None:
    print("")
else:
    print(value)
' "$2" 2>/dev/null || true
}

# Whether a TCP port accepts a connection: port_open <host> <port>
port_open() {
  python3 - "$1" "$2" <<'PY'
import socket, sys
try:
    socket.create_connection((sys.argv[1], int(sys.argv[2])), 2).close()
except Exception:
    sys.exit(1)
PY
}

# The status of the readiness of a process: ready_code <port>
#
# The liveness (/health) always answers 200: it only tells that the process is alive. The
# readiness (/ready) answers 200 when the process can do its work and 503 when it cannot.
ready_code() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 3 "localhost:$1/ready" 2>/dev/null || echo "000"
}

# Waits until a process is ready: wait_for_ready <port> <timeout>
#
# The process may need a moment before it can do its work (the leader of the HA mode connects
# to the source when it takes the lock), so the check waits instead of asking once.
wait_for_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    [ "$(ready_code "$1")" = "200" ] && return 0
    sleep 1
  done
  return 1
}

# Waits until a port accepts a connection: wait_for_port <host> <port> <timeout>
wait_for_port() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    port_open "$1" "$2" && return 0
    sleep 1
  done
  return 1
}

# Waits until a port is free: wait_for_port_free <host> <port> <timeout>
#
# A process that is dying still holds its port for a moment, and a cell that starts while the
# previous one is still shutting down cannot bind it.
wait_for_port_free() {
  local deadline=$(( $(date +%s) + $3 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    port_open "$1" "$2" || return 0
    sleep 1
  done
  return 1
}

# The free ports of a cell: free_ports <number>
#
# The kernel gives the ports that nobody holds: a cell must not fight with another one (of the
# run or of a run that is still shutting down) for a port. The sockets are held open until the
# ports are all known, so that the kernel does not give the same one twice.
free_ports() {
  python3 - "$1" <<'PY'
import socket, sys

sockets = []
ports = []
for _ in range(int(sys.argv[1])):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("0.0.0.0", 0))
    sockets.append(sock)
    ports.append(sock.getsockname()[1])
for sock in sockets:
    sock.close()
print(" ".join(str(port) for port in ports))
PY
}

# ---------------------------------------------------------------------------
# the clients of the databases
# ---------------------------------------------------------------------------

# The client of MySQL: the password is in the environment, so that the client does not warn about
# it on the command line.
mysql_root() {
  mysql_at "$MYSQL_HOST" "$MYSQL_PORT" "$@"
}

# The client of MySQL on a given server: mysql_at <host> <port> <args...>
#
# The source of the cells of the GTID mode is a server of its own: the driver talks to it before
# the cell replaces the source of the cell.
#
# The client always speaks UTF-8, and it says it with a statement: the option
# --default-character-set=utf8mb4 is not enough, because the client of MySQL 8.0 asks for the
# collation of its own utf8mb4 (utf8mb4_0900_ai_ci), and the server of MySQL 5.7 does not know
# it - the client then stays in latin1, the default of that server, and the text of the rows is
# written twice encoded. The statement names the charset, so that the server resolves it to the
# collation it knows.
mysql_at() {
  local host="$1" port="$2"
  shift 2
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h"$host" -P"$port" -u"$MYSQL_ROOT_USER" \
    --init-command="SET NAMES utf8mb4" "$@"
}

# The client of PostgreSQL: the binary of the host when it is installed, the one of the container
# otherwise (the image of PostgreSQL always carries it).
psql_root() {
  # the client speaks UTF-8 whatever the locale of the host is: the text of a row is compared
  # byte by byte with the text of the source
  if command -v psql >/dev/null 2>&1; then
    PGPASSWORD="$PG_PASSWORD" PGCLIENTENCODING=UTF8 psql -v ON_ERROR_STOP=1 -h "$PG_HOST" -p "$PG_PORT" \
      -U "$PG_USER" -d "$PG_DATABASE" "$@"
  else
    docker exec -i -e PGPASSWORD="$PG_PASSWORD" -e PGCLIENTENCODING=UTF8 "$PG_CONTAINER" psql -v ON_ERROR_STOP=1 \
      -h 127.0.0.1 -p "$PG_PORT" -U "$PG_USER" -d "$PG_DATABASE" "$@"
  fi
}

# ---------------------------------------------------------------------------
# the fixture of the source
# ---------------------------------------------------------------------------

# Creates the database of the cell and the table of the test.
#
# The database is the one of the cell: the capture of a cell only includes the database of its
# own cell, so the cells that run at the same time do not see the tables of each other.
prepare_source() {
  # The source has to send the column names of the position in the binlog: the capture rebuilds
  # the schema of a table from them when the source is ahead of it (a DDL ran while the capture
  # was not reading). Without them the capture blocks on the rows of that window: they are not
  # lost, but they are not published either.
  enable_row_metadata || echo "the source did not accept binlog_row_metadata=FULL" >&2
  # The source has to send the whole row as well: the columns that did not change are not in the
  # image of a row otherwise, and the landing would overwrite them with NULL.
  enable_row_image || echo "the source did not accept binlog_row_image=FULL" >&2
  mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
DROP TABLE IF EXISTS $DB.$TABLE;
CREATE TABLE $DB.$TABLE (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  note VARCHAR(64) NULL,
  PRIMARY KEY(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
}

# Whether the source knows the plugin caching_sha2_password: source_knows_caching_sha2
#
# The plugin came with MySQL 8.0. A server before that does not know it at all, and the account
# of the capture keeps the plugin of the server there (mysql_native_password).
#
# The plugin is looked for in the plugins of the server: a plugin that is installed but disabled
# (mysql_native_password is disabled by default in 8.4) cannot authenticate anybody.
source_knows_caching_sha2() {
  mysql_root -N -B -e "SHOW PLUGINS;" 2>/dev/null \
    | awk -F '\t' '$1 == "caching_sha2_password" && $2 == "ACTIVE" { found = 1 } END { exit(found ? 0 : 1) }'
}

# The plugin of the account of the capture: capture_account_plugin
#
# The plugin is the one of the account in the table of the users of the server (an empty string
# when the account is not there).
capture_account_plugin() {
  mysql_root -N -B -e "SELECT plugin FROM mysql.user WHERE user = '$CDC_USER' AND host = '%';" \
    2>/dev/null | head -1 | tr -d '\r'
}

# The account of the capture: it reads the binlog and it writes the shared offset of the HA mode.
prepare_account() {
  mysql_root <<SQL
CREATE USER IF NOT EXISTS '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC_USER'@'%';
SQL
  # The plugin of the account is named, so that the test does not depend on the default of the
  # server: caching_sha2_password is the plugin of MySQL 8.0 (and the only one of 9.x), and a
  # server before 8.0 does not know it (the account keeps the plugin of the server there).
  #
  # The password is set again as well: the account may be left over from a run that used another
  # password, and the CREATE USER of above does not change the account that is already there.
  if source_knows_caching_sha2; then
    mysql_root -e "ALTER USER '$CDC_USER'@'%' IDENTIFIED WITH caching_sha2_password BY '$CDC_PASSWORD';"
  else
    mysql_root -e "ALTER USER '$CDC_USER'@'%' IDENTIFIED BY '$CDC_PASSWORD';"
  fi
  # the schema of the shared offset tables of the jdbc backend
  mysql_root -e "CREATE DATABASE IF NOT EXISTS cdc;"
  mysql_root -e "GRANT SELECT, INSERT, UPDATE ON cdc.* TO '$CDC_USER'@'%';" 2>/dev/null || true
  mysql_root -e "FLUSH PRIVILEGES;"
}

# The authentication of the account of the capture is verified: verify_capture_auth
#
# The capture talks to the source with its own protocol stack (the connector of the binlog) and
# reads the metadata of the tables with a JDBC connection. Neither of them uses TLS in the test,
# so the account authenticates with caching_sha2_password: the handshake of that plugin needs the
# public key of the server, and the server has to be able to give it.
#
# The two checks are the ones of a source of 8.0 and later: the plugin of the account is
# caching_sha2_password, and the server generates the keys of the RSA when it has to.
#
# A source before 8.0 does not know the plugin: the account keeps the plugin of the server, and
# there is nothing to verify then.
verify_capture_auth() {
  if ! source_knows_caching_sha2; then
    info "the source does not know caching_sha2_password: the account of the capture keeps the plugin of the server"
    return 0
  fi

  local plugin
  plugin=$(capture_account_plugin)
  if [ "$plugin" = "caching_sha2_password" ]; then
    pass "the account of the capture authenticates with caching_sha2_password" \
         "the plugin of $CDC_USER is $plugin"
  else
    fail "the account of the capture does not authenticate with caching_sha2_password" \
         "the plugin of $CDC_USER is ${plugin:-unknown}"
  fi

  local rsa
  rsa=$(mysql_root -N -B -e "SELECT @@global.caching_sha2_password_auto_generate_rsa_keys;" \
    2>/dev/null | head -1 | tr -d '\r')
  if [ "$rsa" = "1" ] || [ "$rsa" = "ON" ]; then
    pass "the source gives its public key to the clients of caching_sha2_password" \
         "caching_sha2_password_auto_generate_rsa_keys is $rsa"
  else
    fail "the source does not give its public key to the clients of caching_sha2_password" \
         "caching_sha2_password_auto_generate_rsa_keys is ${rsa:-unknown}"
  fi
}

# Creates the table of the shared offset of the jdbc backend of the HA mode.
#
# The capture does not create it (the option "auto-create" is off): the account of the capture
# may not have the right to create a table, and the table of the cell belongs to the cell.
prepare_offset_table() {
  mysql_root <<SQL
CREATE DATABASE IF NOT EXISTS cdc;
DROP TABLE IF EXISTS cdc.$OFFSET_TABLE;
CREATE TABLE cdc.$OFFSET_TABLE (
  source_id       VARCHAR(191) NOT NULL,
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS cdc.$OFFSET_TERM_TABLE;
CREATE TABLE cdc.$OFFSET_TERM_TABLE (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
SQL
  mysql_root -e "GRANT SELECT, INSERT, UPDATE ON cdc.* TO '$CDC_USER'@'%';" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# the rows
# ---------------------------------------------------------------------------

# The rows of the table of the source, in the format of the report.
#
# The first column of a row is the key of the message (the identity of the row), the rest are the
# compared columns. The key is written the way the capture writes it, so that the rows of the
# source and the rows of the destination can be compared (the log landing compares them by their
# identity, and the other landings compare them byte by byte).
source_rows() {
  # the client speaks UTF-8 whatever the version of the source is (see mysql_at): the text of a
  # row is compared byte by byte with the text of the destination
  mysql_root -N -B "$DB" -e "
    SELECT id, id, order_no, amount, qty, IFNULL(note,'NULL')
    FROM $TABLE ORDER BY id;" | cdc_key_column
}

# The columns of the table of the source, in the order of the table: source_columns
#
# The names are one per line. They are the ones the schema of the destination has to hold.
source_columns() {
  mysql_root -N -B -e "
    SELECT COLUMN_NAME FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA='$DB' AND TABLE_NAME='$TABLE' ORDER BY ORDINAL_POSITION;"
}
