package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * DDL statement detection and target table parsing.
 *
 * <p>In a ROW format binlog a DDL appears as a QUERY event. There are two reasons to detect it:
 * <ol>
 *     <li>produce a {@code op=4} DDL record so that the downstream knows the table schema changed;</li>
 *     <li>invalidate the schema cache of the corresponding table - otherwise the rows after the DDL
 *         are decoded against the old column set, which causes <b>silent misalignment</b>
 *         (a newly added column is read as the value of another column).</li>
 * </ol>
 *
 * <p>The name of the target is <b>read</b>, not matched with a pattern: a name that is quoted
 * with back quotes may hold any character (a back quote is escaped by doubling it), and an
 * unquoted name ends at the first character that cannot be part of an identifier.
 */
public final class DdlDetector {

    private static final Pattern DDL_PATTERN =
            Pattern.compile("^(CREATE|ALTER|DROP|RENAME|TRUNCATE)\\b", Pattern.CASE_INSENSITIVE);

    /**
     * The start of the name of the table of a DDL.
     *
     * <p>The name itself is not part of the match: it is read afterwards, with the rules of the
     * identifiers of MySQL (see {@link #readIdentifier}).
     */
    private static final Pattern TABLE_TARGET = Pattern.compile(
            "^(?:CREATE|ALTER|DROP)\\s+(?:TEMPORARY\\s+)?TABLE\\s+" + "(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?",
            Pattern.CASE_INSENSITIVE);

    /**
     * The start of the name of the table of a {@code TRUNCATE}.
     *
     * <p>The keyword {@code TABLE} is optional in MySQL ({@code TRUNCATE t} is the same as
     * {@code TRUNCATE TABLE t}).
     */
    private static final Pattern TRUNCATE_TARGET =
            Pattern.compile("^TRUNCATE\\s+(?:TABLE\\s+)?", Pattern.CASE_INSENSITIVE);

    /**
     * The start of the name of the table of a {@code RENAME}.
     */
    private static final Pattern RENAME_TARGET = Pattern.compile("^RENAME\\s+TABLE\\s+", Pattern.CASE_INSENSITIVE);

    /**
     * The start of the name of the table of a database-level DDL
     * ({@code CREATE DATABASE} / {@code DROP DATABASE} ...).
     *
     * <p>Such a DDL has no table, what it parses to is {@code {db, ""}}.
     */
    private static final Pattern DATABASE_TARGET = Pattern.compile(
            "^(?:CREATE|DROP|ALTER)\\s+(?:DATABASE|SCHEMA)\\b\\s*(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?",
            Pattern.CASE_INSENSITIVE);

    /**
     * The start of the name of the index of an index DDL.
     *
     * <p>The table of an index is not named right after the keyword: the name of the index comes
     * first, and the table is named after the keyword {@code ON}
     * ({@code CREATE INDEX idx_x ON t_order (a)}).
     */
    private static final Pattern INDEX_TARGET = Pattern.compile(
            "^(?:CREATE\\s+(?:(?:UNIQUE|FULLTEXT|SPATIAL)\\s+)?INDEX|DROP\\s+INDEX)\\s+", Pattern.CASE_INSENSITIVE);

    private DdlDetector() {}

    /**
     * A table of a {@code RENAME TABLE}: the table of the source, and the name it is renamed to.
     *
     * @param db       the database of the table of the source, {@code null} when the name is not
     *                 qualified
     * @param oldTable the name of the table of the source
     * @param newDb    the database of the new name, {@code null} when the name is not qualified
     * @param newTable the name the table is renamed to
     */
    public record RenameTarget(String db, String oldTable, String newDb, String newTable) {}

    /**
     * The kind of a DDL.
     *
     * <p>The kind says what the statement changes: a table (the schema of a table), a database
     * (the database itself), or an object that is neither of them (a user, a view, a trigger, a
     * function, a procedure, an event).
     */
    public enum Kind {

        /**
         * The statement changes a table (a table, an index, a truncation, a rename).
         */
        TABLE,

        /**
         * The statement changes a database ({@code CREATE DATABASE} and the like).
         */
        DATABASE,

        /**
         * The statement changes something that is not a table and not a database: a user, a
         * view, a trigger, a function, a procedure, an event...
         *
         * <p>Such a statement is not a change of the structure of a table: it is not published,
         * so that the destination never executes it. A DDL of a table whose name cannot be read
         * is of this kind too: it names no table either.
         */
        OBJECT,

        /**
         * The statement is not a DDL.
         */
        NONE
    }

    /**
     * Whether a SQL statement is a DDL.
     *
     * @param sql the raw SQL
     * @return whether it is a DDL
     */
    public static boolean isDdl(String sql) {
        return kindOf(sql) != Kind.NONE;
    }

    /**
     * The kind of a SQL statement.
     *
     * <p>The kind is read from the statement itself: a DDL that names a table is a DDL of a
     * table, a DDL that names a database is a DDL of a database, and a DDL that names neither
     * is a DDL of an object that is not a table ({@code CREATE USER}, {@code CREATE VIEW},
     * {@code CREATE TRIGGER}, {@code CREATE FUNCTION}, {@code CREATE PROCEDURE},
     * {@code CREATE EVENT} ...).
     *
     * @param sql the raw SQL
     * @return the kind of the statement
     */
    public static Kind kindOf(String sql) {
        if (sql == null || sql.isBlank()) {
            return Kind.NONE;
        }
        String stripped = stripLeadingNoise(sql);
        if (stripped.isEmpty() || !DDL_PATTERN.matcher(stripped).find()) {
            return Kind.NONE;
        }
        String[] target = targetOf(sql);
        if (target == null) {
            // The statement names no table and no database: it changes something else (a user, a
            // view, a trigger, a function, a procedure, an event). It is not a change of the
            // structure of a table, and it must not reach the destination.
            return Kind.OBJECT;
        }
        return target[1] == null || target[1].isEmpty() ? Kind.DATABASE : Kind.TABLE;
    }

    /**
     * Parses the target table of a DDL.
     *
     * @param sql the raw SQL
     * @return {@code {db, table}}; the db is {@code null} when it cannot be parsed,
     *         {@code null} is returned when the statement names no table and no database
     *         (see {@link #kindOf(String)})
     */
    public static String[] targetOf(String sql) {
        if (sql == null) {
            return null;
        }
        String stripped = stripLeadingNoise(sql);
        if (stripped.isEmpty()) {
            return null;
        }
        Matcher matcher = TABLE_TARGET.matcher(stripped);
        if (matcher.find()) {
            return readQualifiedName(stripped, matcher.end());
        }
        matcher = TRUNCATE_TARGET.matcher(stripped);
        if (matcher.find()) {
            return readQualifiedName(stripped, matcher.end());
        }
        matcher = RENAME_TARGET.matcher(stripped);
        if (matcher.find()) {
            return readQualifiedName(stripped, matcher.end());
        }
        matcher = INDEX_TARGET.matcher(stripped);
        if (matcher.find()) {
            String[] index = readIndexTarget(stripped, matcher.end());
            if (index != null) {
                return index;
            }
        }
        matcher = DATABASE_TARGET.matcher(stripped);
        if (matcher.find()) {
            // Database-level DDL: only the database name, no table
            String db = readIdentifier(stripped, matcher.end());
            return db == null ? null : new String[] {db, ""};
        }
        return null;
    }

    /**
     * Parses the tables of a {@code RENAME TABLE}.
     *
     * <p>A rename may name several tables at a time: {@code RENAME TABLE a TO b, c TO d}. Every
     * one of them has to be read: the schema cache of all of them has to be invalidated (the
     * cache of a new name may hold the schema of an older table that had that name, and the rows
     * would then be decoded against the columns of that other table), and the sink has to rewrite
     * the name of all of them.
     *
     * @param sql the raw SQL
     * @return the tables that are renamed, empty when the statement is not a rename
     */
    public static List<RenameTarget> renameTargets(String sql) {
        if (sql == null) {
            return List.of();
        }
        String stripped = stripLeadingNoise(sql);
        Matcher matcher = RENAME_TARGET.matcher(stripped);
        if (!matcher.find()) {
            return List.of();
        }
        List<RenameTarget> targets = new ArrayList<>();
        int i = matcher.end();
        while (i < stripped.length()) {
            int[] end = new int[1];
            String[] oldName = readQualifiedName(stripped, i, end);
            if (oldName == null) {
                break;
            }
            i = end[0];
            i = skipBlanks(stripped, i);
            if (!isKeyword(stripped, i, "TO")) {
                break;
            }
            i += 2;
            int[] newEnd = new int[1];
            String[] newName = readQualifiedName(stripped, i, newEnd);
            if (newName == null) {
                break;
            }
            i = newEnd[0];
            targets.add(new RenameTarget(oldName[0], oldName[1], newName[0], newName[1]));
            i = skipBlanks(stripped, i);
            if (i < stripped.length() && stripped.charAt(i) == ',') {
                // another table is renamed after this one
                i++;
                continue;
            }
            break;
        }
        return targets;
    }

    /**
     * Reads the name of a table at a position of a SQL.
     *
     * <p>The name may be qualified: {@code db.table}. The database is {@code null} when the name
     * is not qualified.
     *
     * @param sql  the SQL
     * @param from the position where the name starts
     * @return {@code {db, table}}, {@code null} when there is no name at that position
     */
    static String[] readQualifiedName(String sql, int from) {
        int[] end = new int[1];
        return readQualifiedName(sql, from, end);
    }

    /**
     * Reads the name of a table at a position of a SQL.
     *
     * <p>The name may be qualified: {@code db.table}. The database is {@code null} when the name
     * is not qualified.
     *
     * @param sql  the SQL
     * @param from the position where the name starts
     * @param end  the position right after the name
     * @return {@code {db, table}}, {@code null} when there is no name at that position
     */
    static String[] readQualifiedName(String sql, int from, int[] end) {
        String first = readIdentifier(sql, from, end);
        if (first == null) {
            end[0] = from;
            return null;
        }
        int i = end[0];
        int n = sql.length();
        while (i < n && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        if (i < n && sql.charAt(i) == '.') {
            // the name is qualified: the database and the table are read one after the other
            int[] tableEnd = new int[1];
            String table = readIdentifier(sql, i + 1, tableEnd);
            if (table != null) {
                end[0] = tableEnd[0];
                return new String[] {first, table};
            }
        }
        return new String[] {null, first};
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
     * Reads the table of an index DDL.
     *
     * <p>The name of the index comes first, and the table is named after the keyword {@code ON}:
     * {@code CREATE INDEX idx_x ON t_order (a)}.
     *
     * @param sql the SQL
     * @param from the position where the name of the index starts
     * @return {@code {db, table}}, {@code null} when the table cannot be read
     */
    static String[] readIndexTarget(String sql, int from) {
        int[] end = new int[1];
        String index = readIdentifier(sql, from, end);
        if (index == null) {
            return null;
        }
        int i = end[0];
        int n = sql.length();
        while (i < n && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        if (!sql.regionMatches(true, i, "ON", 0, 2)) {
            // the table is not named after an ON: the name of the index may be missing
            return null;
        }
        return readQualifiedName(sql, i + 2);
    }

    /**
     * Reads the name of an object (a table, a database) at a position of a SQL.
     *
     * <p>A name is either quoted with back quotes - then it may hold any character, and a back
     * quote is escaped by doubling it - or a run of the characters of an unquoted identifier
     * (letters, digits, {@code _} and {@code $}).
     *
     * @param sql the SQL
     * @param from the position where the name starts
     * @return the name, {@code null} when there is no name at that position
     */
    static String readIdentifier(String sql, int from) {
        int[] end = new int[1];
        return readIdentifier(sql, from, end);
    }

    /**
     * Reads the name of an object (a table, a database) at a position of a SQL.
     *
     * @param sql the SQL
     * @param from the position where the name starts
     * @param end  the position right after the name
     * @return the name, {@code null} when there is no name at that position
     */
    private static String readIdentifier(String sql, int from, int[] end) {
        int i = from;
        int n = sql.length();
        while (i < n && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        if (i >= n) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        if (sql.charAt(i) == '`') {
            // a quoted name: it ends at the next back quote, and two back quotes are an escaped
            // back quote
            i++;
            while (i < n) {
                char c = sql.charAt(i);
                if (c == '`') {
                    if (i + 1 < n && sql.charAt(i + 1) == '`') {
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
            while (i < n && isIdentifierChar(sql.charAt(i))) {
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
     * Strips the leading whitespace and comments of a SQL.
     *
     * @param sql the raw SQL
     * @return the SQL without the noise
     */
    static String stripLeadingNoise(String sql) {
        int i = 0;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                int nl = sql.indexOf('\n', i);
                if (nl < 0) {
                    return "";
                }
                i = nl + 1;
                continue;
            }
            if (c == '#') {
                int nl = sql.indexOf('\n', i);
                if (nl < 0) {
                    return "";
                }
                i = nl + 1;
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return "";
                }
                i = end + 2;
                continue;
            }
            break;
        }
        return sql.substring(i);
    }

    /**
     * Normalizes a SQL (squeezes the whitespace) so that it can go into a header.
     *
     * @param sql the raw SQL
     * @return the normalized SQL
     */
    public static String normalize(String sql) {
        if (sql == null) {
            return "";
        }
        return sql.replaceAll("\\s+", " ").trim().toLowerCase(Locale.ROOT);
    }
}
