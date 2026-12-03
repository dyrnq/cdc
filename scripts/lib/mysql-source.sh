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
# DDL (a DDL ran while the capture was not reading), the two do not fit, and the schema guard
# drops the rows of that window - the data is lost, because the offset moves past them.
#
# The binlog knows the columns of its own position, but only when the server sends them: the
# source has to run with binlog_row_metadata=FULL. The variable is a global one and it applies to
# the sessions that are connected as well, so one statement is enough.

# Turns the row metadata of the source on: enable_row_metadata
#
# The server is asked only when it knows the variable: a MySQL before 8.0 does not have it, and
# the tests run with the source as it is.
#
# The result is the exit code of the function: 0 when the source sends the metadata (or when it
# cannot send it at all), 1 when the server knows the variable but did not accept the setting.
enable_row_metadata() {
  if mysql_root -e "SET GLOBAL binlog_row_metadata='FULL';" 2>/dev/null; then
    return 0
  fi
  # the variable does not exist: the server is older than 8.0
  if mysql_root -N -B -e "SHOW VARIABLES LIKE 'binlog_row_metadata';" 2>/dev/null | grep -q .; then
    return 1
  fi
  return 0
}
