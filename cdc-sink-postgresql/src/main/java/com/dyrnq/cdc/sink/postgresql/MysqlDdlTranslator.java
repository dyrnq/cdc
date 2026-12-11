package com.dyrnq.cdc.sink.postgresql;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import com.dyrnq.cdc.sink.jdbc.DdlRewriter;
import com.dyrnq.cdc.sink.jdbc.PostgresDialect;
import com.dyrnq.cdc.sink.jdbc.RenamePair;

/**
 * The translation of the DDL of MySQL into the DDL of PostgreSQL.
 *
 * <p>The capture publishes the DDL of the source as it is (the way the binlog gives it), so the
 * statement that lands in a PostgreSQL is a MySQL statement: the backticks are not the quotes of
 * PostgreSQL, {@code INT(11)} is not a type of PostgreSQL and {@code ENGINE=InnoDB} is not
 * understood at all. This class rewrites the statement:
 *
 * <ul>
 *     <li>the names are quoted with double quotes;</li>
 *     <li>the types are the types of PostgreSQL (see {@link PostgresTypes});</li>
 *     <li>the options of MySQL ({@code ENGINE}, {@code CHARSET}, {@code COLLATE},
 *         {@code ROW_FORMAT}, {@code COMMENT}, {@code ON UPDATE CURRENT_TIMESTAMP}) are dropped;
 *         the default of a column that has an {@code ON UPDATE CURRENT_TIMESTAMP} and no default
 *         of its own is kept, because that is what MySQL does;</li>
 *     <li>the indexes of the table ({@code KEY}, {@code UNIQUE KEY}) become indexes of their
 *         own;</li>
 *     <li>the foreign keys are dropped: the table they point at may not exist yet;</li>
 *     <li>what PostgreSQL does not know is dropped as well: the position of a column
 *         ({@code AFTER}, {@code FIRST}), the storage of a column ({@code COLUMN_FORMAT},
 *         {@code STORAGE}) and the reference of a foreign key of a column.</li>
 * </ul>
 *
 * <p>The translation is a best effort: a statement it does not know is <b>not</b> translated
 * ({@link #translate} returns {@code null}), so that the caller refuses it instead of applying
 * the syntax of MySQL to a PostgreSQL: an unknown statement fails in the database instead of
 * being silently dropped.
 */
public final class MysqlDdlTranslator {

    /**
     * The dialect of the destination, for the quoting of the names.
     */
    private static final PostgresDialect DIALECT = new PostgresDialect();

    /**
     * The name of the table of the destination in the name of a generated index.
     */
    private static final Pattern INDEX = Pattern.compile(
            "(?is)^(?:CONSTRAINT\\s+(?<constraint>[^\\s(]+)\\s+)?(?:(?<unique>UNIQUE)\\s+)?(?:(?:KEY|INDEX)\\s*)?"
                    + "(?:(?<name>[^\\s(]+)\\s*)?\\((?<cols>.*)\\)\\s*$");

    /**
     * The primary key of a table.
     */
    private static final Pattern PRIMARY_KEY = Pattern.compile("(?is)^PRIMARY\\s+KEY\\s*\\((?<cols>.*)\\)\\s*$");

    private MysqlDdlTranslator() {}

    /**
     * Translates a statement of MySQL into the statements of PostgreSQL.
     *
     * @param ddl         the statement of MySQL
     * @param sourceDb    the database of the source (the name of the database is dropped, the
     *                    destination has its own schema)
     * @param sourceTable the table of the source
     * @param schema      the schema of the destination
     * @param table       the table of the destination
     * @return the statements of PostgreSQL, {@code null} when the statement is not a DDL of MySQL
     *         this class knows (the caller refuses it then)
     */
    public static List<String> translate(String ddl, String sourceDb, String sourceTable, String schema, String table) {
        return translate(ddl, sourceDb, sourceTable, schema, table, UnaryOperator.identity());
    }

    /**
     * Translates a statement of MySQL into the statements of PostgreSQL.
     *
     * @param ddl         the statement of MySQL
     * @param sourceDb    the database of the source (the name of the database is dropped, the
     *                    destination has its own schema)
     * @param sourceTable the table of the source
     * @param schema      the schema of the destination
     * @param table       the table of the destination
     * @param mapper      the name of a table of the destination, for the name of a table of the
     *                    source (a rename names several tables, and the name of every one of
     *                    them has to be mapped)
     * @return the statements of PostgreSQL, {@code null} when the statement is not a DDL of MySQL
     *         this class knows (the caller refuses it then)
     */
    public static List<String> translate(
            String ddl,
            String sourceDb,
            String sourceTable,
            String schema,
            String table,
            UnaryOperator<String> mapper) {
        if (ddl == null || ddl.isBlank()) {
            return null;
        }
        String sql = ddl.trim();
        while (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        String target = DIALECT.qualifiedName(schema, table);
        String upper = sql.toUpperCase(Locale.ROOT);
        if (upper.startsWith("CREATE ") && upper.contains("TABLE")) {
            return createTable(sql, target);
        }
        if (upper.startsWith("ALTER TABLE")) {
            return alterTable(sql, target);
        }
        if (upper.startsWith("DROP TABLE")) {
            return List.of("DROP TABLE IF EXISTS " + target);
        }
        if (upper.startsWith("TRUNCATE")) {
            return List.of("TRUNCATE TABLE " + target);
        }
        if (upper.startsWith("RENAME TABLE")) {
            return renameTable(sql, schema, mapper);
        }
        if (upper.startsWith("CREATE ") && upper.contains("INDEX")) {
            return createIndex(sql, target);
        }
        return null;
    }

    /**
     * Translates a {@code CREATE TABLE}.
     *
     * @param sql    the statement of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> createTable(String sql, String target) {
        int open = sql.indexOf('(');
        if (open < 0) {
            return List.of();
        }
        int close = matching(sql, open);
        if (close < 0) {
            return List.of();
        }
        String body = sql.substring(open + 1, close);
        List<String> columns = new ArrayList<>();
        List<String> indexes = new ArrayList<>();
        for (String item : split(body)) {
            String definition = item.trim();
            if (definition.isEmpty()) {
                continue;
            }
            String upper = definition.toUpperCase(Locale.ROOT);
            if (PRIMARY_KEY.matcher(definition).matches()) {
                columns.add(primaryKey(definition));
                continue;
            }
            if (upper.startsWith("FOREIGN KEY") || upper.startsWith("FULLTEXT") || upper.startsWith("SPATIAL")) {
                // the foreign keys point at a table that may not exist yet
                continue;
            }
            if (upper.startsWith("CONSTRAINT")) {
                String index = index(definition, target);
                if (index != null) {
                    indexes.add(index);
                }
                continue;
            }
            if (upper.startsWith("UNIQUE") || upper.startsWith("KEY") || upper.startsWith("INDEX")) {
                String index = index(definition, target);
                if (index != null) {
                    indexes.add(index);
                }
                continue;
            }
            Column column = parseColumn(definition);
            if (column != null) {
                columns.add(definition(column));
            }
        }
        List<String> statements = new ArrayList<>();
        statements.add("CREATE TABLE IF NOT EXISTS " + target + " (" + String.join(", ", columns) + ")");
        statements.addAll(indexes);
        return statements;
    }

    /**
     * Translates an {@code ALTER TABLE}.
     *
     * @param sql    the statement of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> alterTable(String sql, String target) {
        String rest = sql.substring("ALTER TABLE".length());
        String name = name(rest);
        String actions = rest.substring(rest.indexOf(name) + name.length());
        List<String> statements = new ArrayList<>();
        for (String action : split(actions)) {
            statements.addAll(alter(action.trim(), target));
        }
        return statements;
    }

    /**
     * Translates one action of an {@code ALTER TABLE}.
     *
     * @param action the action of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> alter(String action, String target) {
        if (action.isEmpty()) {
            return List.of();
        }
        String upper = action.toUpperCase(Locale.ROOT);
        if (upper.startsWith("ADD ")) {
            return add(action.substring(4).trim(), target);
        }
        if (upper.startsWith("DROP ")) {
            return drop(action.substring(5).trim(), target);
        }
        if (upper.startsWith("MODIFY ")) {
            String definition = action.substring(7).trim();
            if (definition.toUpperCase(Locale.ROOT).startsWith("COLUMN ")) {
                definition = definition.substring(7).trim();
            }
            Column column = parseColumn(definition);
            return column == null ? List.of() : alterColumn(target, column);
        }
        if (upper.startsWith("CHANGE ")) {
            return change(action.substring(7).trim(), target);
        }
        if (upper.startsWith("RENAME ")) {
            return rename(action.substring(7).trim(), target);
        }
        if (upper.startsWith("ALTER ")) {
            // ALTER COLUMN c SET DEFAULT ..., the syntax of PostgreSQL is the same
            return List.of("ALTER TABLE " + target + " " + action);
        }
        // the options of the table (ENGINE=..., DEFAULT CHARSET=..., ...) are dropped
        return List.of();
    }

    /**
     * Translates an {@code ADD} of an {@code ALTER TABLE}.
     *
     * @param action the action of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> add(String action, String target) {
        String upper = action.toUpperCase(Locale.ROOT);
        if (upper.startsWith("COLUMN ")) {
            action = action.substring(7).trim();
            upper = action.toUpperCase(Locale.ROOT);
        }
        if (upper.startsWith("CONSTRAINT ")) {
            String index = index(action, target);
            if (index != null) {
                return List.of(index);
            }
            return List.of();
        }
        Matcher primary = PRIMARY_KEY.matcher(action);
        if (primary.matches()) {
            return List.of("ALTER TABLE " + target + " ADD PRIMARY KEY " + columns(primary.group("cols")));
        }
        if (upper.startsWith("UNIQUE") || upper.startsWith("KEY") || upper.startsWith("INDEX")) {
            String index = index(action, target);
            if (index != null) {
                return List.of(index);
            }
            return List.of();
        }
        Column column = parseColumn(action);
        if (column == null) {
            return List.of();
        }
        return List.of("ALTER TABLE " + target + " ADD COLUMN " + added(column));
    }

    /**
     * The definition of a column that is added to a table that already holds rows.
     *
     * <p>PostgreSQL refuses to add a column that cannot be null to a table that has rows, while
     * MySQL fills the existing rows with the implicit default of the type. The translation adds
     * that default, so that both databases end up with the same rows.
     *
     * @param column the column
     * @return the definition, as it is written in the DDL of PostgreSQL
     */
    private static String added(Column column) {
        if (!column.notNull || hasDefault(column)) {
            return definition(column);
        }
        StringBuilder sb = new StringBuilder();
        sb.append(quote(column.name)).append(" ").append(column.type);
        sb.append(" DEFAULT ").append(implicitDefault(column.type));
        for (String attribute : column.attributes) {
            if (!"NOT NULL".equals(attribute)) {
                sb.append(" ").append(attribute);
            }
        }
        sb.append(" NOT NULL");
        return sb.toString();
    }

    /**
     * Whether a column has a default value.
     *
     * @param column the column
     * @return whether the column has a default
     */
    private static boolean hasDefault(Column column) {
        return hasDefault(column.attributes);
    }

    /**
     * Whether a column has a default value.
     *
     * @param attributes the attributes of the column
     * @return whether the column has a default
     */
    private static boolean hasDefault(List<String> attributes) {
        for (String attribute : attributes) {
            if (attribute.startsWith("DEFAULT")) {
                return true;
            }
        }
        return false;
    }

    /**
     * The default value that MySQL gives to the existing rows of a column that is added.
     *
     * @param type the type of PostgreSQL
     * @return the default, as it is written in the DDL of PostgreSQL
     */
    private static String implicitDefault(String type) {
        String upper = type.toUpperCase(Locale.ROOT);
        if (upper.startsWith("BOOLEAN")) {
            return "false";
        }
        if (upper.startsWith("BYTEA")) {
            return "''::bytea";
        }
        if (upper.startsWith("JSONB")) {
            return "'{}'::jsonb";
        }
        if (upper.startsWith("DATE")) {
            return "'1970-01-01'";
        }
        if (upper.startsWith("TIMESTAMP")) {
            return "'1970-01-01 00:00:00'";
        }
        if (upper.startsWith("TIME")) {
            return "'00:00:00'";
        }
        if (upper.startsWith("NUMERIC")
                || upper.startsWith("SMALLINT")
                || upper.startsWith("INTEGER")
                || upper.startsWith("BIGINT")
                || upper.startsWith("REAL")
                || upper.startsWith("DOUBLE")) {
            return "0";
        }
        return "''";
    }

    /**
     * Translates a {@code DROP} of an {@code ALTER TABLE}.
     *
     * @param action the action of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> drop(String action, String target) {
        String upper = action.toUpperCase(Locale.ROOT);
        if (upper.startsWith("COLUMN ")) {
            return List.of("ALTER TABLE " + target + " DROP COLUMN "
                    + quote(unquote(action.substring(7).trim())));
        }
        if (upper.startsWith("PRIMARY KEY")) {
            String table = unquote(target.substring(target.lastIndexOf('.') + 1));
            return List.of("ALTER TABLE " + target + " DROP CONSTRAINT IF EXISTS " + quote(table + "_pkey"));
        }
        if (upper.startsWith("FOREIGN KEY")) {
            // the foreign keys are not created, there is nothing to drop
            return List.of();
        }
        if (upper.startsWith("CONSTRAINT ")) {
            return List.of("ALTER TABLE " + target + " DROP CONSTRAINT IF EXISTS "
                    + quote(unquote(action.substring(11).trim())));
        }
        if (upper.startsWith("KEY ") || upper.startsWith("INDEX ")) {
            // The index lives in the schema of its table, and a name that is not in the path of
            // the search is not resolved: the index has to be named with its schema, or the
            // statement does not find it (and drops nothing).
            String definition = action.substring(action.indexOf(' ') + 1).trim();
            return List.of("DROP INDEX IF EXISTS " + qualified(definition, target));
        }
        return List.of();
    }

    /**
     * The name of an object of the destination, qualified with the schema of the table it belongs
     * to.
     *
     * @param action the action of MySQL (the name of the object, with the table when the
     *               statement names it)
     * @param target the fully qualified name of the table of the destination
     * @return the name of the object, qualified with the schema of the table
     */
    private static String qualified(String action, String target) {
        String text = action.trim();
        // the statement may name the table of the object: the name of the object is the first one
        int space = text.indexOf(' ');
        if (space > 0) {
            text = text.substring(0, space);
        }
        String object = quote(unquote(text));
        int dot = target.lastIndexOf('.');
        return dot > 0 ? target.substring(0, dot) + "." + object : object;
    }

    /**
     * Translates a {@code CHANGE COLUMN} of an {@code ALTER TABLE}.
     *
     * @param action the action of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> change(String action, String target) {
        String upper = action.toUpperCase(Locale.ROOT);
        if (upper.startsWith("COLUMN ")) {
            action = action.substring(7).trim();
        }
        List<String> tokens = tokenize(action);
        if (tokens.size() < 2) {
            return List.of();
        }
        String oldName = unquote(tokens.get(0));
        String newName = unquote(tokens.get(1));
        String rest = action.substring(
                        action.indexOf(tokens.get(1)) + tokens.get(1).length())
                .trim();
        Column column = parseColumn(newName + " " + rest);
        List<String> statements = new ArrayList<>();
        if (!oldName.equals(newName)) {
            statements.add("ALTER TABLE " + target + " RENAME COLUMN " + quote(oldName) + " TO " + quote(newName));
        }
        if (column != null) {
            statements.addAll(alterColumn(target, column));
        }
        return statements;
    }

    /**
     * Translates a {@code RENAME} of an {@code ALTER TABLE}.
     *
     * @param action the action of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> rename(String action, String target) {
        String upper = action.toUpperCase(Locale.ROOT);
        if (upper.startsWith("COLUMN ")) {
            String rest = action.substring(7).trim();
            int to = rest.toUpperCase(Locale.ROOT).indexOf(" TO ");
            if (to < 0) {
                return List.of();
            }
            return List.of("ALTER TABLE " + target + " RENAME COLUMN " + quote(unquote(rest.substring(0, to))) + " TO "
                    + quote(unquote(rest.substring(to + 4).trim())));
        }
        if (upper.startsWith("TO ") || upper.startsWith("AS ")) {
            return List.of("ALTER TABLE " + target + " RENAME TO "
                    + quote(unquote(action.substring(3).trim())));
        }
        return List.of();
    }

    /**
     * The statements that change the type of a column.
     *
     * @param target the fully qualified name of the table of the destination
     * @param column the column, with its new type
     * @return the statements of PostgreSQL
     */
    private static List<String> alterColumn(String target, Column column) {
        List<String> statements = new ArrayList<>();
        statements.add("ALTER TABLE " + target + " ALTER COLUMN " + quote(column.name) + " TYPE " + column.type);
        if (column.notNull) {
            statements.add("ALTER TABLE " + target + " ALTER COLUMN " + quote(column.name) + " SET NOT NULL");
        } else {
            statements.add("ALTER TABLE " + target + " ALTER COLUMN " + quote(column.name) + " DROP NOT NULL");
        }
        return statements;
    }

    /**
     * Translates a {@code RENAME TABLE}.
     *
     * <p>A rename may name several tables at a time ({@code RENAME TABLE a TO b, c TO d}): every
     * one of them is renamed with a statement of its own, because PostgreSQL renames one table at
     * a time.
     *
     * @param sql    the statement of MySQL
     * @param schema the schema of the destination
     * @param mapper the name of a table of the destination, for the name of a table of the source
     * @return the statements of PostgreSQL
     */
    private static List<String> renameTable(String sql, String schema, UnaryOperator<String> mapper) {
        List<RenamePair> pairs = DdlRewriter.renamePairs(sql);
        if (pairs.isEmpty()) {
            return List.of();
        }
        List<String> statements = new ArrayList<>();
        for (RenamePair pair : pairs) {
            // the new name of a table of PostgreSQL cannot be qualified: the table stays in the
            // schema it is in
            statements.add("ALTER TABLE " + DIALECT.qualifiedName(schema, mapper.apply(pair.oldTable())) + " RENAME TO "
                    + quote(mapper.apply(pair.newTable())));
        }
        return statements;
    }

    /**
     * Translates a {@code CREATE INDEX}.
     *
     * @param sql    the statement of MySQL
     * @param target the fully qualified name of the table of the destination
     * @return the statements of PostgreSQL
     */
    private static List<String> createIndex(String sql, String target) {
        int on = sql.toUpperCase(Locale.ROOT).indexOf(" ON ");
        if (on < 0) {
            return List.of();
        }
        String head = sql.substring(0, on);
        String tail = sql.substring(on + 4);
        int open = tail.indexOf('(');
        if (open < 0) {
            return List.of();
        }
        int close = matching(tail, open);
        if (close < 0) {
            return List.of();
        }
        String name = name(head.substring(head.toUpperCase(Locale.ROOT).indexOf("INDEX") + 5));
        String cols = columns(tail.substring(open + 1, close));
        String unique = head.toUpperCase(Locale.ROOT).contains("UNIQUE") ? "UNIQUE " : "";
        return List.of(
                "CREATE " + unique + "INDEX IF NOT EXISTS " + quote(unquote(name)) + " ON " + target + " " + cols);
    }

    /**
     * The definition of a column of the destination.
     *
     * @param column the column
     * @return the definition, as it is written in the DDL of PostgreSQL
     */
    private static String definition(Column column) {
        StringBuilder sb = new StringBuilder();
        sb.append(quote(column.name)).append(" ").append(column.type);
        for (String attribute : column.attributes) {
            sb.append(" ").append(attribute);
        }
        return sb.toString();
    }

    /**
     * The primary key of a table.
     *
     * @param definition the definition of MySQL
     * @return the constraint, as it is written in the DDL of PostgreSQL
     */
    private static String primaryKey(String definition) {
        Matcher matcher = PRIMARY_KEY.matcher(definition);
        if (!matcher.matches()) {
            return "";
        }
        return "PRIMARY KEY " + columns(matcher.group("cols"));
    }

    /**
     * The index of a table.
     *
     * @param definition the definition of MySQL
     * @param target    the fully qualified name of the table of the destination
     * @return the statement of PostgreSQL, {@code null} when the definition is not an index
     */
    private static String index(String definition, String target) {
        Matcher matcher = INDEX.matcher(definition.trim());
        if (!matcher.matches()) {
            return null;
        }
        String name = matcher.group("name");
        if (name == null) {
            name = matcher.group("constraint");
        }
        boolean unique = matcher.group("unique") != null;
        String columns = columns(matcher.group("cols"));
        if (name == null || name.isBlank()) {
            // an index without a name gets one, so that it can be dropped later on
            name = "cdc_idx_" + tableName(target);
        }
        return "CREATE " + (unique ? "UNIQUE " : "") + "INDEX IF NOT EXISTS " + quote(unquote(name)) + " ON " + target
                + " " + columns;
    }

    /**
     * The name of the table of a qualified name.
     *
     * @param qualified the qualified name, quoted
     * @return the name of the table
     */
    private static String tableName(String qualified) {
        return unquote(qualified.substring(qualified.lastIndexOf('.') + 1));
    }

    /**
     * The list of the columns of an index.
     *
     * @param list the columns, as they are written in the DDL of MySQL
     * @return the columns, as they are written in the DDL of PostgreSQL
     */
    private static String columns(String list) {
        StringBuilder sb = new StringBuilder("(");
        boolean first = true;
        for (String part : split(list)) {
            String name = part.trim();
            int open = name.indexOf('(');
            if (open > 0) {
                // the length of the prefix of an index of MySQL
                name = name.substring(0, open).trim();
            }
            if (name.isEmpty()) {
                continue;
            }
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(quote(unquote(name)));
        }
        return sb.append(")").toString();
    }

    /**
     * A column of a table of MySQL.
     *
     * @param name       the name of the column
     * @param type       the type of PostgreSQL
     * @param notNull    whether the column cannot be null
     * @param attributes the other attributes of the column
     */
    private record Column(String name, String type, boolean notNull, List<String> attributes) {}

    /**
     * Parses the definition of a column of MySQL.
     *
     * @param definition the definition of MySQL
     * @return the column, {@code null} when the definition is empty
     */
    private static Column parseColumn(String definition) {
        List<String> tokens = tokenize(definition);
        if (tokens.isEmpty()) {
            return null;
        }
        String name = unquote(tokens.get(0));
        StringBuilder type = new StringBuilder();
        int index = 1;
        if (index < tokens.size()) {
            type.append(tokens.get(index));
            index++;
            if (index < tokens.size() && tokens.get(index).startsWith("(")) {
                type.append(tokens.get(index));
                index++;
            }
        }
        while (index < tokens.size()
                && ("unsigned".equalsIgnoreCase(tokens.get(index)) || "zerofill".equalsIgnoreCase(tokens.get(index)))) {
            type.append(" ").append(tokens.get(index));
            index++;
        }
        List<String> attributes = new ArrayList<>();
        boolean notNull = false;
        boolean autoUpdated = false;
        // the type of PostgreSQL is needed to translate the default of the column: a bit
        // literal is a boolean, a number or a string of bytes, depending on the type
        String postgresType = PostgresTypes.of(type.toString());
        while (index < tokens.size()) {
            String token = tokens.get(index);
            String upper = token.toUpperCase(Locale.ROOT);
            switch (upper) {
                case "NOT":
                    if (index + 1 < tokens.size() && "NULL".equalsIgnoreCase(tokens.get(index + 1))) {
                        notNull = true;
                        attributes.add("NOT NULL");
                        index += 2;
                    } else {
                        index++;
                    }
                    break;
                case "NULL":
                    index++;
                    break;
                case "DEFAULT":
                    index++;
                    if (index < tokens.size()) {
                        String value = defaultValue(tokens.get(index), postgresType);
                        index++;
                        if (value != null) {
                            attributes.add("DEFAULT");
                            attributes.add(value);
                        }
                    }
                    break;
                case "AUTO_INCREMENT":
                    attributes.add("GENERATED BY DEFAULT AS IDENTITY");
                    index++;
                    break;
                case "UNIQUE":
                    attributes.add("UNIQUE");
                    index++;
                    // MySQL writes UNIQUE KEY, PostgreSQL writes UNIQUE
                    if (index < tokens.size() && "KEY".equalsIgnoreCase(tokens.get(index))) {
                        index++;
                    }
                    break;
                case "PRIMARY":
                    if (index + 1 < tokens.size() && "KEY".equalsIgnoreCase(tokens.get(index + 1))) {
                        attributes.add("PRIMARY KEY");
                        index += 2;
                    } else {
                        index++;
                    }
                    break;
                case "KEY":
                    // MySQL writes KEY for the primary key of a column
                    attributes.add("PRIMARY KEY");
                    index++;
                    break;
                case "CHECK":
                    attributes.add("CHECK");
                    index++;
                    if (index < tokens.size()) {
                        attributes.add(tokens.get(index));
                        index++;
                    }
                    break;
                case "COMMENT":
                case "COLLATE":
                case "SRID":
                case "COLUMN_FORMAT":
                case "STORAGE":
                case "INVISIBLE":
                case "VISIBLE":
                    // the attribute and its value are dropped
                    index += upper.equals("COMMENT")
                                    || upper.equals("COLLATE")
                                    || upper.equals("SRID")
                                    || upper.equals("COLUMN_FORMAT")
                                    || upper.equals("STORAGE")
                            ? 2
                            : 1;
                    break;
                case "CHARACTER":
                    // CHARACTER SET xxx
                    index += 3;
                    break;
                case "ON":
                    // ON UPDATE CURRENT_TIMESTAMP: PostgreSQL has no such clause, it is
                    // dropped. The expression of the clause is the default of the column when
                    // it has none, that is what MySQL does.
                    index = endOfAutoUpdate(tokens, index);
                    autoUpdated = true;
                    break;
                case "GENERATED":
                    // GENERATED ALWAYS AS (expr) STORED
                    while (index < tokens.size() && !"STORED".equalsIgnoreCase(tokens.get(index))) {
                        index++;
                    }
                    if (index < tokens.size()) {
                        index++;
                    }
                    break;
                case "REFERENCES":
                    // The foreign keys are not created: the reference is dropped, with the name
                    // of the table (with its database when it has one), the columns of the
                    // reference and the actions of the reference.
                    index = endOfReference(tokens, index + 1);
                    break;
                case "AFTER":
                    // AFTER <column>: PostgreSQL has no such clause, the position of the
                    // column is dropped
                    index += 2;
                    break;
                case "FIRST":
                    // FIRST: PostgreSQL has no such clause, the position of the column is
                    // dropped
                    index++;
                    break;
                default:
                    attributes.add(token);
                    index++;
                    break;
            }
        }
        if (autoUpdated && !hasDefault(attributes)) {
            // MySQL gives the column the current timestamp as its default when it has an
            // "ON UPDATE CURRENT_TIMESTAMP" and no default of its own. The default is kept,
            // so that the rows of the two databases are the same.
            attributes.add("DEFAULT");
            attributes.add("CURRENT_TIMESTAMP");
        }
        return new Column(name, postgresType, notNull, attributes);
    }

    /**
     * The index after the reference of a foreign key.
     *
     * <p>The reference is made of the name of the table (with its database when it has one), of
     * the columns of the reference and of the actions of the reference ({@code ON DELETE CASCADE},
     * {@code ON UPDATE NO ACTION}, ...). None of it is kept: the foreign keys are not created.
     *
     * @param tokens the tokens of the definition of the column
     * @param index  the index of the token that follows {@code REFERENCES}
     * @return the index after the reference
     */
    private static int endOfReference(List<String> tokens, int index) {
        // the name of the table: it is made of several tokens when it is qualified
        while (index < tokens.size() && !tokens.get(index).startsWith("(")) {
            index++;
        }
        // the columns of the reference
        if (index < tokens.size()) {
            index++;
        }
        // the actions of the reference
        while (index < tokens.size() && "ON".equalsIgnoreCase(tokens.get(index))) {
            index = endOfReferenceAction(tokens, index + 1);
        }
        return index;
    }

    /**
     * The index after the action of a reference.
     *
     * <p>An action is made of {@code DELETE} or {@code UPDATE}, then of the action itself:
     * {@code CASCADE}, {@code RESTRICT}, {@code NO ACTION} (two tokens), {@code SET NULL} and
     * {@code SET DEFAULT} (two tokens).
     *
     * @param tokens the tokens of the definition of the column
     * @param index  the index of the token that follows {@code ON}
     * @return the index after the action
     */
    private static int endOfReferenceAction(List<String> tokens, int index) {
        // DELETE or UPDATE
        if (index < tokens.size()) {
            index++;
        }
        if (index < tokens.size() && "NO".equalsIgnoreCase(tokens.get(index))) {
            // NO ACTION
            index += 2;
            return index;
        }
        if (index < tokens.size() && "SET".equalsIgnoreCase(tokens.get(index))) {
            // SET NULL or SET DEFAULT
            index += 2;
            return index;
        }
        // CASCADE or RESTRICT
        if (index < tokens.size()) {
            index++;
        }
        return index;
    }

    /**
     * The default of a column, as PostgreSQL writes it.
     *
     * <p>MySQL writes the default of a bit column as a bit literal ({@code b'0'}), and PostgreSQL
     * does not know it: a boolean is {@code false} or {@code true}, a number is the number the
     * bits stand for, and the bytes of a bit string have no default at all.
     *
     * @param value the value of the default, as MySQL writes it
     * @param type  the type of the column, as PostgreSQL names it
     * @return the default, {@code null} when the column has no default
     */
    private static String defaultValue(String value, String type) {
        String bits = bitString(value);
        if (bits == null) {
            String literal = stringLiteral(value);
            if ("BOOLEAN".equals(type)) {
                // PostgreSQL refuses a number as the default of a boolean: it wants true or
                // false
                String number = number(literal);
                if (number != null) {
                    if ("0".equals(number)) {
                        return "false";
                    }
                    if ("1".equals(number)) {
                        return "true";
                    }
                    // a number that is neither 0 nor 1 is not a boolean
                    return null;
                }
            }
            return literal;
        }
        if ("BOOLEAN".equals(type)) {
            return bits.indexOf('1') >= 0 ? "true" : "false";
        }
        if ("BYTEA".equals(type)) {
            // the bytes of a bit string have no default in PostgreSQL
            return null;
        }
        // a number: the bits stand for it
        return new BigInteger(bits.isEmpty() ? "0" : bits, 2).toString();
    }

    /**
     * The number of a value, when it is a number.
     *
     * @param value the value, as it is written in the DDL
     * @return the number, {@code null} when the value is not a number
     */
    private static String number(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        int start = value.charAt(0) == '-' ? 1 : 0;
        if (start >= value.length()) {
            return null;
        }
        for (int i = start; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return null;
            }
        }
        return value;
    }

    /**
     * A string of MySQL, as PostgreSQL writes it.
     *
     * <p>MySQL writes a string with double quotes as well ({@code DEFAULT "0"}), and PostgreSQL
     * reads double quotes as a name: the default would be taken for a reference to a column. The
     * string is written with the quote of PostgreSQL, and the escapes of MySQL are resolved.
     *
     * @param value the value, as MySQL writes it
     * @return the value, as PostgreSQL writes it
     */
    private static String stringLiteral(String value) {
        if (value == null || value.length() < 2 || value.charAt(0) != '"') {
            return value;
        }
        int end = value.lastIndexOf('"');
        if (end < 1) {
            return value;
        }
        // the quote of PostgreSQL is doubled
        return "'" + unescape(value.substring(1, end)).replace("'", "''") + "'";
    }

    /**
     * The text of a string of MySQL, with the escapes of MySQL resolved.
     *
     * @param text the text between the quotes
     * @return the text, as it is stored
     */
    private static String unescape(String text) {
        StringBuilder result = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c != '\\' || i + 1 >= text.length()) {
                result.append(c);
                continue;
            }
            char escaped = text.charAt(++i);
            switch (escaped) {
                case '0':
                    result.append('\0');
                    break;
                case 'b':
                    result.append('\b');
                    break;
                case 'n':
                    result.append('\n');
                    break;
                case 'r':
                    result.append('\r');
                    break;
                case 't':
                    result.append('\t');
                    break;
                case 'Z':
                    result.append('\032');
                    break;
                default:
                    result.append(escaped);
                    break;
            }
        }
        return result.toString();
    }

    /**
     * The bits of a bit literal of MySQL ({@code b'0101'}).
     *
     * @param value the value of the default, as MySQL writes it
     * @return the bits, {@code null} when the value is not a bit literal
     */
    private static String bitString(String value) {
        if (value == null || value.length() < 3) {
            return null;
        }
        char first = value.charAt(0);
        if (first != 'b' && first != 'B') {
            return null;
        }
        if (value.charAt(1) != '\'') {
            return null;
        }
        int end = value.lastIndexOf('\'');
        if (end < 2) {
            return null;
        }
        return value.substring(2, end);
    }

    /**
     * The index after the clause {@code ON UPDATE CURRENT_TIMESTAMP}.
     *
     * <p>The clause is made of three tokens ({@code ON}, {@code UPDATE} and the expression), plus
     * the precision of the expression when it has one ({@code CURRENT_TIMESTAMP(3)}).
     *
     * @param tokens the tokens of the definition of the column
     * @param index  the index of the token {@code ON}
     * @return the index after the clause
     */
    private static int endOfAutoUpdate(List<String> tokens, int index) {
        // ON
        index++;
        if (index < tokens.size() && "UPDATE".equalsIgnoreCase(tokens.get(index))) {
            // UPDATE
            index++;
        }
        if (index < tokens.size()) {
            // the expression
            index++;
        }
        if (index < tokens.size() && tokens.get(index).startsWith("(")) {
            // the precision of the expression
            index++;
        }
        return index;
    }

    /**
     * Splits a text on the commas that are not inside a parenthesis or a quote.
     *
     * @param text the text
     * @return the parts
     */
    private static List<String> split(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        int start = 0;
        int index = 0;
        int length = text.length();
        while (index < length) {
            char c = text.charAt(index);
            if (c == '\'' || c == '"' || c == '`') {
                index = endOfQuote(text, index);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                parts.add(text.substring(start, index));
                start = index + 1;
            }
            index++;
        }
        parts.add(text.substring(start));
        return parts;
    }

    /**
     * Splits a definition into its tokens: the words, the parenthesised groups and the quoted
     * texts are tokens of their own.
     *
     * @param definition the definition
     * @return the tokens
     */
    private static List<String> tokenize(String definition) {
        List<String> tokens = new ArrayList<>();
        int index = 0;
        int length = definition.length();
        while (index < length) {
            char c = definition.charAt(index);
            if (Character.isWhitespace(c)) {
                index++;
                continue;
            }
            int start = index;
            if (c == '(') {
                int close = matching(definition, index);
                index = close < 0 ? length : close + 1;
            } else if (c == '\'' || c == '"' || c == '`') {
                index = endOfQuote(definition, index);
            } else {
                while (index < length
                        && !Character.isWhitespace(definition.charAt(index))
                        && definition.charAt(index) != '(') {
                    index++;
                }
            }
            tokens.add(definition.substring(start, index));
        }
        return tokens;
    }

    /**
     * The end of a quoted text.
     *
     * @param text  the text
     * @param start the index of the quote
     * @return the index after the end of the quoted text
     */
    private static int endOfQuote(String text, int start) {
        char quote = text.charAt(start);
        int index = start + 1;
        int length = text.length();
        while (index < length) {
            char c = text.charAt(index);
            if (c == '\\' && quote != '`') {
                index += 2;
                continue;
            }
            if (c == quote) {
                if (index + 1 < length && text.charAt(index + 1) == quote) {
                    index += 2;
                    continue;
                }
                return index + 1;
            }
            index++;
        }
        return length;
    }

    /**
     * The index of the parenthesis that closes the one at {@code open}.
     *
     * @param text the text
     * @param open the index of the opening parenthesis
     * @return the index of the closing parenthesis, -1 when there is none
     */
    private static int matching(String text, int open) {
        int depth = 0;
        int index = open;
        int length = text.length();
        while (index < length) {
            char c = text.charAt(index);
            if (c == '\'' || c == '"' || c == '`') {
                index = endOfQuote(text, index);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return index;
                }
            }
            index++;
        }
        return -1;
    }

    /**
     * The first name of a text.
     *
     * @param text the text
     * @return the name, without its quotes
     */
    private static String name(String text) {
        String trimmed = text.trim();
        int end = 0;
        while (end < trimmed.length() && !Character.isWhitespace(trimmed.charAt(end))) {
            end++;
        }
        return trimmed.substring(0, end);
    }

    /**
     * The name of an identifier, without its quotes and without the name of its database.
     *
     * @param name the identifier
     * @return the name
     */
    private static String unquote(String name) {
        String text = name == null ? "" : name.trim();
        if (text.length() >= 2) {
            char first = text.charAt(0);
            char last = text.charAt(text.length() - 1);
            if ((first == '`' && last == '`') || (first == '"' && last == '"')) {
                text = text.substring(1, text.length() - 1);
            }
        }
        int dot = text.lastIndexOf('.');
        if (dot >= 0) {
            text = text.substring(dot + 1);
        }
        return text;
    }

    /**
     * The name of an identifier, as it is written in the DDL of PostgreSQL.
     *
     * @param name the identifier
     * @return the quoted name
     */
    private static String quote(String name) {
        return "\"" + (name == null ? "" : name.replace("\"", "\"\"")) + "\"";
    }
}
