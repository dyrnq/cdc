package com.dyrnq.cdc.sink.jdbc;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The rewriting of the name of the table of a DDL.
 *
 * <p>The DDL of the source names the table of the source; the destination has its own name (the
 * schema and the table can be mapped with the options {@code schema}, {@code table-prefix} and
 * {@code table-suffix}), so the name has to be rewritten before the statement is executed.
 *
 * <p>Only the name of the <b>table</b> is rewritten, and only where a table is named: the name of
 * a column that happens to be the same as the name of the table is left alone.
 *
 * <p>Only the name is rewritten: the statement itself is the one of the source. A database that
 * does not speak the dialect of the source (PostgreSQL against a MySQL source) needs a
 * translation as well - that is the job of the PostgreSQL module.
 */
public final class DdlRewriter {

    /**
     * The statements that name a table: the keyword, the name of the database (optional) and the
     * name of the table.
     */
    private static final String KEYWORDS =
            "ALTER\\s+TABLE|CREATE\\s+TABLE(?:\\s+IF\\s+NOT\\s+EXISTS)?|DROP\\s+TABLE(?:\\s+IF\\s+EXISTS)?"
                    + "|TRUNCATE(?:\\s+TABLE)?|RENAME\\s+TABLE";

    /**
     * The quotes of an identifier: a backtick (MySQL) or a double quote (PostgreSQL). The quote is
     * optional, because the DDL does not have to quote the identifiers.
     */
    private static final String QUOTE = "[`\"]?";

    private DdlRewriter() {}

    /**
     * Rewrites the name of the table of a statement.
     *
     * @param dialect     the dialect of the destination
     * @param ddl         the statement of the source
     * @param sourceDb    the database of the source
     * @param sourceTable the table of the source
     * @param schema      the schema of the destination
     * @param table       the table of the destination
     * @return the statement, with the name of the table rewritten
     */
    public static String rewrite(
            JdbcDialect dialect, String ddl, String sourceDb, String sourceTable, String schema, String table) {
        if (ddl == null || ddl.isBlank() || sourceTable == null || sourceTable.isEmpty()) {
            return ddl;
        }
        String target = dialect.qualifiedName(schema, table);
        String result = rewriteTables(ddl, sourceDb, sourceTable, target);
        return rewriteIndexes(result, sourceDb, sourceTable, target);
    }

    /**
     * The name of the database of the source, as it is matched in a statement.
     *
     * @param sourceDb the database of the source
     * @return the pattern of the name, empty when the source has no database
     */
    private static String database(String sourceDb) {
        if (sourceDb == null || sourceDb.isEmpty()) {
            return "";
        }
        return QUOTE + Pattern.quote(sourceDb) + QUOTE + "\\s*\\.\\s*";
    }

    /**
     * The name of the table of the source, as it is matched in a statement.
     *
     * @param sourceTable the table of the source
     * @return the pattern of the name
     */
    private static String table(String sourceTable) {
        return QUOTE + Pattern.quote(sourceTable) + QUOTE;
    }

    /**
     * Rewrites the name of the table in the statements that name a table.
     *
     * @param ddl         the statement
     * @param sourceDb    the database of the source
     * @param sourceTable the table of the source
     * @param target      the qualified name of the table of the destination
     * @return the statement, with the name of the table rewritten
     */
    private static String rewriteTables(String ddl, String sourceDb, String sourceTable, String target) {
        Pattern pattern = Pattern.compile(
                "(?i)\\b(" + KEYWORDS + ")\\s+(" + database(sourceDb) + ")?(" + table(sourceTable) + ")");
        StringBuilder sb = new StringBuilder();
        Matcher matcher = pattern.matcher(ddl);
        int last = 0;
        while (matcher.find()) {
            // the name of the database of the source is dropped as well: the destination has
            // its own schema
            sb.append(ddl, last, start(matcher, 2, 3)).append(target);
            last = matcher.end(3);
        }
        sb.append(ddl, last, ddl.length());
        return sb.toString();
    }

    /**
     * Rewrites the name of the table in the statements that create or drop an index.
     *
     * @param ddl         the statement
     * @param sourceDb    the database of the source
     * @param sourceTable the table of the source
     * @param target      the qualified name of the table of the destination
     * @return the statement, with the name of the table rewritten
     */
    private static String rewriteIndexes(String ddl, String sourceDb, String sourceTable, String target) {
        Pattern pattern = Pattern.compile("(?i)\\b(CREATE\\s+(?:UNIQUE\\s+)?INDEX|DROP\\s+INDEX)(\\s+.*?\\s+ON\\s+)("
                + database(sourceDb) + ")?(" + table(sourceTable) + ")");
        StringBuilder sb = new StringBuilder();
        Matcher matcher = pattern.matcher(ddl);
        int last = 0;
        while (matcher.find()) {
            sb.append(ddl, last, start(matcher, 3, 4)).append(target);
            last = matcher.end(4);
        }
        sb.append(ddl, last, ddl.length());
        return sb.toString();
    }

    /**
     * The start of the part of the match that is replaced.
     *
     * @param matcher  the matcher
     * @param database the number of the group of the name of the database
     * @param name     the number of the group of the name of the table
     * @return the start of the replacement
     */
    private static int start(Matcher matcher, int database, int name) {
        int from = matcher.start(database);
        return from >= 0 ? from : matcher.start(name);
    }
}
