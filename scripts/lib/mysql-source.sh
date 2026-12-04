#!/usr/bin/env bash
#
# The helpers of the source of the end-to-end tests.
#
# The file is sourced, it is not a program: it defines the functions and reads the environment.
#
# The environment (the scripts set it):
#   MYSQL_HOST, MYSQL_PORT, MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the source
#
# The row metadata of the source
# ---------------------------
#
# The column names of a row are not in the binlog: they come from the JDBC metadata, which only
# knows the schema of the table *now*. When the capture resumes at a position that lies before a
# DDL (a DDL ran while the capture was not reading), the two do not fit, and the capture blocks
# on the rows of that window - they are not lost (the offset does not move past them), but they
# are not published either.
#
# The binlog knows the columns of its own position, but only when the server sends them: the
# source has to run with binlog_row_metadata=FULL. The variable is a global one and it applies to
# the sessions that are connected as well, so one statement is enough.
#
# The row image of the source
# --------------------------
#
# The source has to send the whole row as well (binlog_row_image=FULL): the columns that did not
# change are not in the image of a row otherwise, and their value is not known. The landing
# writes the row as it is, so the columns that are not in the image would be overwritten with
# NULL. The capture does not start with a source that does not send the whole row.

# The mode of the row metadata of the source: row_metadata_mode
#
# The result is the mode of the setting (FULL or MINIMAL), or an empty string when the server is
# older than 8.0 and does not know the variable at all (or when it does not answer).
#
# The argument is the word that is used when the mode is not known (nothing by default: the
# callers that put the mode into a report want an empty value then, not a guess).
row_metadata_mode() {
  local mode
  mode=$(mysql_root -N -B -e "SELECT @@global.binlog_row_metadata;" 2>/dev/null | head -1 | tr -d '\r')
  [ -n "$mode" ] || mode="${1:-}"
  echo "$mode"
}

# Turns the row metadata of the source on: enable_row_metadata
#
# The server is asked only when it knows the variable: a MySQL before 8.0 does not have it, and
# the tests run with the source as it is.
#
# The setting is persisted (SET PERSIST): a source that is restarted (the chaos test restarts it)
# goes back to the default (MINIMAL) otherwise, and the events it writes after the restart carry
# no column names any more. The capture could not rebuild the schema of a position any more and
# would block on the rows of the window - they would not be published either.
#
# The result is the exit code of the function: 0 when the source sends the metadata (or when it
# cannot send it at all), 1 when the server knows the variable but did not accept the setting.
enable_row_metadata() {
  if mysql_root -e "SET PERSIST binlog_row_metadata='FULL';" 2>/dev/null; then
    return 0
  fi
  # the server does not accept SET PERSIST (no privilege, a datadir that cannot be written):
  # the setting is only in the memory of the server then, it does not survive a restart
  if mysql_root -e "SET GLOBAL binlog_row_metadata='FULL';" 2>/dev/null; then
    return 0
  fi
  # the variable does not exist: the server is older than 8.0
  if mysql_root -N -B -e "SHOW VARIABLES LIKE 'binlog_row_metadata';" 2>/dev/null | grep -q .; then
    return 1
  fi
  return 0
}

# The mode of the row image of the source: row_image_mode
#
# The result is the mode of the setting (FULL or MINIMAL), or an empty string when the server
# does not know the variable at all (or when it does not answer).
row_image_mode() {
  local mode
  mode=$(mysql_root -N -B -e "SELECT @@global.binlog_row_image;" 2>/dev/null | head -1 | tr -d '\r')
  [ -n "$mode" ] || mode="${1:-}"
  echo "$mode"
}

# Turns the row image of the source on: enable_row_image
#
# The source has to send the whole row: the columns that did not change are not in the image of a
# row otherwise, and their value is not known. The landing writes the row as it is, so the
# columns that are not in the image would be overwritten with NULL. The capture does not start
# with a source that does not send the whole row, and it blocks on a row that does not carry the
# whole image of the row.
#
# The setting is persisted (SET PERSIST) for the same reason as the row metadata: a source that
# is restarted goes back to the default (MINIMAL) otherwise.
#
# The result is the exit code of the function: 0 when the source sends the whole row (or when it
# cannot send it at all), 1 when the server knows the variable but did not accept the setting.
enable_row_image() {
  if mysql_root -e "SET PERSIST binlog_row_image='FULL';" 2>/dev/null; then
    return 0
  fi
  # the server does not accept SET PERSIST (no privilege, a datadir that cannot be written):
  # the setting is only in the memory of the server then, it does not survive a restart
  if mysql_root -e "SET GLOBAL binlog_row_image='FULL';" 2>/dev/null; then
    return 0
  fi
  # the variable does not exist: the server is older than 5.6
  if mysql_root -N -B -e "SHOW VARIABLES LIKE 'binlog_row_image';" 2>/dev/null | grep -q .; then
    return 1
  fi
  return 0
}
