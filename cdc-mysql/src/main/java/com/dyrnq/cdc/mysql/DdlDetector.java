package com.dyrnq.cdc.mysql;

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
 */
public final class DdlDetector {

    private static final Pattern DDL_PATTERN =
            Pattern.compile("^(CREATE|ALTER|DROP|RENAME|TRUNCATE)\\b", Pattern.CASE_INSENSITIVE);

    private static final Pattern TABLE_TARGET = Pattern.compile(
            "^(?:CREATE|ALTER|DROP|TRUNCATE)\\s+(?:TEMPORARY\\s+)?TABLE\\s+"
                    + "(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?([`\\w.$]+)",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern RENAME_TARGET =
            Pattern.compile("^RENAME\\s+TABLE\\s+([`\\w.$]+)", Pattern.CASE_INSENSITIVE);

    /**
     * The target database of a database-level DDL
     * ({@code CREATE DATABASE} / {@code DROP DATABASE} ...).
     *
     * <p>Such a DDL has no table, what it parses to is {@code {db, ""}}.
     */
    private static final Pattern DATABASE_TARGET = Pattern.compile(
            "^(?:CREATE|DROP|ALTER)\\s+(?:DATABASE|SCHEMA)\\b\\s*(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?([`\\w.$]+)",
            Pattern.CASE_INSENSITIVE);

    private DdlDetector() {}

    /**
     * Whether a SQL statement is a DDL.
     *
     * @param sql the raw SQL
     * @return whether it is a DDL
     */
    public static boolean isDdl(String sql) {
        if (sql == null || sql.isBlank()) {
            return false;
        }
        String stripped = stripLeadingNoise(sql);
        if (stripped.isEmpty()) {
            return false;
        }
        return DDL_PATTERN.matcher(stripped).find();
    }

    /**
     * Parses the target table of a DDL.
     *
     * @param sql the raw SQL
     * @return {@code {db, table}}; the db is {@code null} when it cannot be parsed,
     *         {@code null} is returned when it is not a DDL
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
            return splitName(matcher.group(1));
        }
        matcher = RENAME_TARGET.matcher(stripped);
        if (matcher.find()) {
            return splitName(matcher.group(1));
        }
        matcher = DATABASE_TARGET.matcher(stripped);
        if (matcher.find()) {
            // Database-level DDL: only the database name, no table
            return new String[] {matcher.group(1).replace("`", "").trim(), ""};
        }
        return null;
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
     * Splits {@code db.table} into two parts and removes the back quotes.
     *
     * @param raw the raw table name
     * @return {@code {db, table}}
     */
    static String[] splitName(String raw) {
        String name = raw.replace("`", "").trim();
        int dot = name.indexOf('.');
        if (dot < 0) {
            return new String[] {null, name};
        }
        return new String[] {name.substring(0, dot), name.substring(dot + 1)};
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
