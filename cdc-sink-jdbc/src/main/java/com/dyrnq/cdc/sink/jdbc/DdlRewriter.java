package com.dyrnq.cdc.sink.jdbc;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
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

    /**
     * The start of the names of the tables of a {@code RENAME TABLE}.
     */
    private static final Pattern RENAME_START = Pattern.compile("^\\s*RENAME\\s+TABLE\\s+", Pattern.CASE_INSENSITIVE);

    private DdlRewriter() {}

    /**
     * A table of a {@code RENAME TABLE}: the table of the source, and the name it is renamed to.
     *
     * @param oldTable the name of the table of the source
     * @param newTable the name the table is renamed to
     */
    public record RenamePair(String oldTable, String newTable) {}

    /**
     * A {@code RENAME TABLE} that was read: the tables it renames, and the position right after
     * the last one.
     *
     * @param pairs the tables that are renamed
     * @param end   the position right after the last table of the statement
     */
    private record ParsedRename(List<RenamePair> pairs, int end) {}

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
     * Whether a statement is a {@code RENAME TABLE}.
     *
     * @param ddl the statement of the source
     * @return whether it is a rename
     */
    public static boolean isRename(String ddl) {
        return ddl != null && RENAME_START.matcher(ddl).find();
    }

    /**
     * Reads the tables of a {@code RENAME TABLE}.
     *
     * <p>A rename may name several tables at a time: {@code RENAME TABLE a TO b, c TO d}. Every
     * one of them has to be read, the old names and the new ones: the destination has its own
     * names, and a name that is left alone names a table that is not there.
     *
     * @param ddl the statement of the source
     * @return the tables that are renamed, empty when the statement is not a rename
     */
    public static List<RenamePair> renamePairs(String ddl) {
        ParsedRename parsed = parseRename(ddl);
        return parsed == null ? List.of() : parsed.pairs();
    }

    /**
     * Rewrites the names of the tables of a {@code RENAME TABLE}.
     *
     * <p>Every name of the statement is rewritten, the old ones and the new ones: the destination
     * has its own names for the tables (the prefix and the suffix of the options, and its own
     * schema). Only the first name used to be rewritten, so a rename of several tables renamed a
     * table that was not there in the destination, and the rows of the other tables landed in a
     * table that did not exist.
     *
     * @param dialect the dialect of the destination
     * @param ddl     the statement of the source
     * @param schema  the schema of the destination
     * @param mapper  the name of a table of the destination, for the name of a table of the source
     * @return the statement, with the names of the tables rewritten
     */
    public static String rewriteRename(JdbcDialect dialect, String ddl, String schema, UnaryOperator<String> mapper) {
        if (ddl == null || ddl.isBlank()) {
            return ddl;
        }
        ParsedRename parsed = parseRename(ddl);
        if (parsed == null || parsed.pairs().isEmpty()) {
            // the statement cannot be read: it is left alone, the caller is warned
            return ddl;
        }
        StringBuilder sb = new StringBuilder("RENAME TABLE ");
        boolean first = true;
        for (RenamePair pair : parsed.pairs()) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(dialect.qualifiedName(schema, mapper.apply(pair.oldTable())))
                    .append(" TO ")
                    .append(dialect.qualifiedName(schema, mapper.apply(pair.newTable())));
        }
        // what follows the last table is kept: the semicolon of the statement, for instance
        return sb.append(ddl.substring(parsed.end())).toString();
    }

    /**
     * Reads the tables of a {@code RENAME TABLE}.
     *
     * @param ddl the statement of the source
     * @return the statement that was read, {@code null} when it is not a rename
     */
    private static ParsedRename parseRename(String ddl) {
        if (ddl == null) {
            return null;
        }
        Matcher matcher = RENAME_START.matcher(ddl);
        if (!matcher.find()) {
            return null;
        }
        List<RenamePair> pairs = new ArrayList<>();
        int i = matcher.end();
        while (i < ddl.length()) {
            int[] end = new int[1];
            String oldTable = readName(ddl, i, end);
            if (oldTable == null) {
                break;
            }
            i = skipBlanks(ddl, end[0]);
            if (!isKeyword(ddl, i, "TO")) {
                break;
            }
            i += 2;
            int[] newEnd = new int[1];
            String newTable = readName(ddl, i, newEnd);
            if (newTable == null) {
                break;
            }
            i = newEnd[0];
            pairs.add(new RenamePair(oldTable, newTable));
            i = skipBlanks(ddl, i);
            if (i < ddl.length() && ddl.charAt(i) == ',') {
                // another table is renamed after this one
                i++;
                continue;
            }
            break;
        }
        return new ParsedRename(pairs, i);
    }

    /**
     * Reads the name of a table at a position of a SQL.
     *
     * <p>The name may be qualified: {@code db.table}. Only the name of the table is returned: the
     * destination has its own schema.
     *
     * @param sql  the SQL
     * @param from the position where the name starts
     * @param end  the position right after the name
     * @return the name, {@code null} when there is no name at that position
     */
    private static String readName(String sql, int from, int[] end) {
        String first = readIdentifier(sql, from, end);
        if (first == null) {
            return null;
        }
        int i = skipBlanks(sql, end[0]);
        if (i < sql.length() && sql.charAt(i) == '.') {
            // the name is qualified: the database is dropped, the destination has its own
            int[] tableEnd = new int[1];
            String table = readIdentifier(sql, i + 1, tableEnd);
            if (table != null) {
                end[0] = tableEnd[0];
                return table;
            }
        }
        return first;
    }

    /**
     * Reads the name of an object at a position of a SQL.
     *
     * <p>A name is either quoted with back quotes - then it may hold any character, and a back
     * quote is escaped by doubling it - or a run of the characters of an unquoted identifier
     * (letters, digits, {@code _} and {@code $}).
     *
     * @param sql  the SQL
     * @param from the position where the name starts
     * @param end  the position right after the name
     * @return the name, {@code null} when there is no name at that position
     */
    private static String readIdentifier(String sql, int from, int[] end) {
        int i = skipBlanks(sql, from);
        if (i >= sql.length()) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        if (sql.charAt(i) == '`') {
            // a quoted name: it ends at the next back quote, and two back quotes are an escaped
            // back quote
            i++;
            while (i < sql.length()) {
                char c = sql.charAt(i);
                if (c == '`') {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == '`') {
                        sb.append('`');
                        i += 2;
                        continue;
                    }
                    i++;
                    break;
                }
                sb.append(c);
                i++;
            }
        } else {
            while (i < sql.length() && isIdentifierChar(sql.charAt(i))) {
                sb.append(sql.charAt(i));
                i++;
            }
        }
        end[0] = i;
        return sb.length() == 0 ? null : sb.toString();
    }

    /**
     * Whether a character can be part of an unquoted identifier of MySQL.
     *
     * @param c the character
     * @return whether it can be part of an unquoted identifier
     */
    private static boolean isIdentifierChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    /**
     * Skips the blanks of a SQL.
     *
     * @param sql  the SQL
     * @param from the position where the blanks start
     * @return the position of the first character that is not a blank
     */
    private static int skipBlanks(String sql, int from) {
        int i = from;
        int n = sql.length();
        while (i < n && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        return i;
    }

    /**
     * Whether a keyword is at a position of a SQL.
     *
     * <p>The keyword is not a part of a longer word: {@code TOOL} is not the keyword {@code TO}.
     *
     * @param sql     the SQL
     * @param at      the position where the keyword starts
     * @param keyword the keyword
     * @return whether the keyword is at that position
     */
    private static boolean isKeyword(String sql, int at, String keyword) {
        if (!sql.regionMatches(true, at, keyword, 0, keyword.length())) {
            return false;
        }
        int after = at + keyword.length();
        return after >= sql.length() || !isIdentifierChar(sql.charAt(after));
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
