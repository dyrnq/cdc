#!/usr/bin/env bash
#
# The adapter of the strategy of the key of the message.
#
# The capture builds the key of a message out of the row it publishes: the values of the primary
# key joined with "|", the whole row when the table has no primary key, or nothing at all when
# the strategy is NONE (the option key-strategy=NONE).
#
# The key is the identity of the row: it is the identifier of the document of an Elasticsearch,
# the conflict target of the upsert of a database, and the partition the message is written to.
#
# A capture that builds no key has no identity for its rows: the landing has to fall back on the
# content of the row (the identifier of the document of an Elasticsearch is the digest of the
# content of the row), and the row that a change replaces is found in the image before the
# change.
#
# The cells of this strategy are a scenario and not a combination of the axes of the matrix, so
# they are listed apart and added to every tier, the way the cells of the GTID mode are.
#
# The file is sourced, it is not a program.
#
# The environment (the driver sets it):
#   MYSQL_ROOT_USER, MYSQL_ROOT_PASSWORD   the account of the source

# The cells of the capture that builds no key: the landing has to find the row that a change
# replaces by its content, and the index must not keep the document of the old content of a row
# next to the document of its new content.
NOKEY_CELLS="redis/none/es/nokey"

# The arguments of the capture for the strategy of its key: key_capture_args <strategy>
#
# The strategy is "pk" (the default: the key of a message is the primary key of the row) or
# "none" (the capture builds no key at all).
key_capture_args() {
  case "$1" in
    none) CAPTURE_ARGS+=("--cdc.capture.mysql.key-strategy=NONE") ;;
    *) ;;
  esac
}
