#!/usr/bin/env bash
#
# The helpers of the key of a message.

# The key of a message: the identity of a row.
#
# The key of a message is the identity of the row in the destination: the id of the document of an
# Elasticsearch index, the value of the technical key column of a JDBC table, the partition of a
# Kafka topic. Two different rows must never have the same key, so the values of the key are
# encoded: every value is written with its type and its length, so the reader knows where the
# next value starts.
#
#   key  := "v2:" part*
#   part := type length ":" text
#
# The type of a part is one letter: "n" for a NULL, "s" for a text, "i" for an integral number.
# The length is the number of the bytes of the text.
#
# The end-to-end tests compare the rows of the source with the rows the sink landed, and they do
# it by their identity: the key of the message on one side, the primary key of the row on the
# other. The two have to be written the same way, or the comparison finds nothing.

# The key of a row whose key is made of texts: cdc_key <value> [<value> ...]
#
# The values are the texts of the columns of the row, in the order of the columns. The value
# NULL is the SQL NULL of a column.
cdc_key() {
  local key="v2:" value length
  for value in "$@"; do
    if [ "$value" = "NULL" ]; then
      key="${key}n0:"
    else
      # the length is the number of the bytes of the value
      length=$(LC_ALL=C; export LC_ALL; printf '%s' "${#value}")
      key="${key}s${length}:${value}"
    fi
  done
  printf '%s' "$key"
}

# Rewrites the first column of the rows of a table into the key of the message:
# cdc_key_column
#
# The rows are read on the standard input and written on the standard output, tab separated. The
# first column of a row is the id of the row (an unsigned bigint), the identity of the row.
cdc_key_column() {
  awk -F'\t' '{
    id = $1 ""
    printf "v2:i%d:%s", length(id), id
    for (i = 2; i <= NF; i++) printf "\t%s", $i
    printf "\n"
  }'
}
