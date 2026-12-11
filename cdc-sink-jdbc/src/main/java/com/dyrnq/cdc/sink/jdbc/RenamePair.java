package com.dyrnq.cdc.sink.jdbc;

/**
 * A table and the name it takes.
 *
 * <p>It is the pair of a rename: {@code RENAME TABLE a TO b} holds the pair {@code (a, b)}. The
 * names are the names of the source when the pair is read out of a statement of the source, and
 * the names of the destination when the rename is applied to it (the destination has its own
 * names for the tables, see the options {@code schema}, {@code table-prefix} and
 * {@code table-suffix}).
 *
 * @param oldTable the name of the table
 * @param newTable the name the table takes
 */
public record RenamePair(String oldTable, String newTable) {}
