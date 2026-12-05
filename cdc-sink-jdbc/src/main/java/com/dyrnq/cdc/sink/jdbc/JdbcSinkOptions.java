package com.dyrnq.cdc.sink.jdbc;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the JDBC landing.
 *
 * <p>They are read from the namespace {@code cdc.sink.sink.options.*} of the configuration:
 *
 * <table border="1">
 *   <caption>The options</caption>
 *   <tr><th>Option</th><th>Default</th><th>Meaning</th></tr>
 *   <tr><td>{@code url}</td><td>-</td><td>the JDBC URL of the destination (required)</td></tr>
 *   <tr><td>{@code username} / {@code password}</td><td>-</td><td>the credentials</td></tr>
 *   <tr><td>{@code driver}</td><td>-</td><td>the class of the driver, when it is not found by
 *       the automatic discovery of JDBC 4</td></tr>
 *   <tr><td>{@code schema}</td><td>the database of the source</td><td>the schema of the
 *       destination (a schema in PostgreSQL, a database in MySQL)</td></tr>
 *   <tr><td>{@code table-prefix} / {@code table-suffix}</td><td>-</td><td>the mapping of the
 *       names of the tables</td></tr>
 *   <tr><td>{@code key-columns}</td><td>the primary key of the source</td><td>the columns the
 *       conflict target of the upsert is made of (comma separated)</td></tr>
 *   <tr><td>{@code apply-ddl}</td><td>false</td><td>whether the DDL of the source is applied to
 *       the destination</td></tr>
 *   <tr><td>{@code ddl-policy}</td><td>fail</td><td>what a failing DDL does: {@code fail} (the
 *       batch fails) or {@code skip} (it is logged and skipped)</td></tr>
 *   <tr><td>{@code schema-evolution}</td><td>basic</td><td>{@code basic} (a column that is
 *       missing is added) or {@code none} (the table has to exist already)</td></tr>
 *   <tr><td>{@code error-policy}</td><td>fail</td><td>what a row that cannot be written does:
 *       {@code fail} (the batch fails and is retried) or {@code skip} (the row is logged and
 *       skipped)</td></tr>
 *   <tr><td>{@code batch-size}</td><td>500</td><td>the number of rows of one JDBC batch</td></tr>
 *   <tr><td>{@code auto-create}</td><td>true</td><td>whether a table that does not exist is
 *       created</td></tr>
 *   <tr><td>{@code include-f-ts}</td><td>false</td><td>whether the column {@code f_ts} (the
 *       timestamp of the materialization) is written to the destination</td></tr>
 *   <tr><td>{@code connect-timeout-ms}</td><td>10000</td><td>the timeout of the connection</td></tr>
 * </table>
 */
public final class JdbcSinkOptions {

    /**
     * The name of the technical column that holds the key of the message when the source table
     * has no primary key.
     */
    public static final String KEY_COLUMN = "__cdc_key";

    private final String url;

    private final String username;

    private final String password;

    private final String driver;

    private final String schema;

    private final String tablePrefix;

    private final String tableSuffix;

    private final List<String> keyColumns;

    private final boolean applyDdl;

    private final boolean ddlSkip;

    private final boolean schemaEvolution;

    private final boolean autoCreate;

    private final boolean includeFts;

    private final boolean errorSkip;

    private final int batchSize;

    private final int connectTimeoutMs;

    private JdbcSinkOptions(
            String url,
            String username,
            String password,
            String driver,
            String schema,
            String tablePrefix,
            String tableSuffix,
            List<String> keyColumns,
            boolean applyDdl,
            boolean ddlSkip,
            boolean schemaEvolution,
            boolean autoCreate,
            boolean includeFts,
            boolean errorSkip,
            int batchSize,
            int connectTimeoutMs) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.driver = driver;
        this.schema = schema;
        this.tablePrefix = tablePrefix;
        this.tableSuffix = tableSuffix;
        this.keyColumns = keyColumns;
        this.applyDdl = applyDdl;
        this.ddlSkip = ddlSkip;
        this.schemaEvolution = schemaEvolution;
        this.autoCreate = autoCreate;
        this.includeFts = includeFts;
        this.errorSkip = errorSkip;
        this.batchSize = batchSize;
        this.connectTimeoutMs = connectTimeoutMs;
    }

    /**
     * Reads the options of the landing.
     *
     * @param options the options of the namespace {@code cdc.sink.sink.options}
     * @return the options
     * @throws IllegalArgumentException when a required option is missing or an option is wrong
     */
    public static JdbcSinkOptions from(SpiOptions options) {
        String url = options.get("url", "");
        if (url.isBlank()) {
            throw new IllegalArgumentException(
                    "The option 'url' of the JDBC landing is required (the JDBC URL of the destination)");
        }
        if (!url.trim().toLowerCase(Locale.ROOT).startsWith("jdbc:")) {
            // A URL that is not a JDBC URL is a wrong configuration: the driver would never find
            // it, and the landing would wait for a destination that will never come.
            throw new IllegalArgumentException("The option 'url' of the JDBC landing is not a JDBC URL: " + url
                    + " (a JDBC URL starts with 'jdbc:', e.g. jdbc:mysql://127.0.0.1:3306/cdc)");
        }
        String schema = options.get("schema", "");
        return new JdbcSinkOptions(
                url.trim(),
                options.get("username", ""),
                options.get("password", ""),
                options.get("driver", ""),
                schema.trim(),
                options.get("table-prefix", ""),
                options.get("table-suffix", ""),
                splitColumns(options.get("key-columns", "")),
                options.getBoolean("apply-ddl", false),
                "skip".equalsIgnoreCase(options.get("ddl-policy", "fail").trim()),
                !"none"
                        .equalsIgnoreCase(
                                options.get("schema-evolution", "basic").trim()),
                options.getBoolean("auto-create", true),
                options.getBoolean("include-f-ts", false),
                "skip".equalsIgnoreCase(options.get("error-policy", "fail").trim()),
                Math.max(1, options.getInt("batch-size", 500)),
                Math.max(0, options.getInt("connect-timeout-ms", 10_000)));
    }

    /**
     * Splits a list of column names.
     *
     * @param value the comma separated names
     * @return the names, an empty list when there is none
     */
    private static List<String> splitColumns(String value) {
        List<String> out = new ArrayList<>();
        if (value == null || value.isBlank()) {
            return out;
        }
        for (String part : value.split(",")) {
            String name = part.trim();
            if (!name.isEmpty()) {
                out.add(name);
            }
        }
        return out;
    }

    /**
     * @return the JDBC URL of the destination
     */
    public String url() {
        return url;
    }

    /**
     * @return the user of the connection
     */
    public String username() {
        return username;
    }

    /**
     * @return the password of the connection
     */
    public String password() {
        return password;
    }

    /**
     * @return the class of the driver, empty when the automatic discovery of JDBC 4 is used
     */
    public String driver() {
        return driver;
    }

    /**
     * @return the schema of the destination, empty when it is not configured
     */
    public String schema() {
        return schema;
    }

    /**
     * The schema of the destination.
     *
     * @param sourceDatabase the database of the source
     * @return the schema of the destination, the database of the source when it is not configured
     */
    public String schemaOr(String sourceDatabase) {
        if (!schema.isEmpty()) {
            return schema;
        }
        return sourceDatabase == null ? "" : sourceDatabase;
    }

    /**
     * The name of the table of the destination.
     *
     * @param sourceTable the name of the table of the source
     * @return the name of the table of the destination
     */
    public String tableName(String sourceTable) {
        return tablePrefix + sourceTable + tableSuffix;
    }

    /**
     * @return the columns the conflict target of the upsert is made of, empty when the primary key
     *         of the source is used
     */
    public List<String> keyColumns() {
        return keyColumns;
    }

    /**
     * @return whether the DDL of the source is applied to the destination
     */
    public boolean applyDdl() {
        return applyDdl;
    }

    /**
     * @return whether a failing DDL is skipped instead of failing the batch
     */
    public boolean ddlSkip() {
        return ddlSkip;
    }

    /**
     * @return whether a column that is missing in the destination is added
     */
    public boolean schemaEvolution() {
        return schemaEvolution;
    }

    /**
     * @return whether a table that does not exist is created
     */
    public boolean autoCreate() {
        return autoCreate;
    }

    /**
     * @return whether the column {@code f_ts} is written to the destination
     */
    public boolean includeFts() {
        return includeFts;
    }

    /**
     * @return whether a row that cannot be written is skipped instead of failing the batch
     */
    public boolean errorSkip() {
        return errorSkip;
    }

    /**
     * @return the number of rows of one JDBC batch
     */
    public int batchSize() {
        return batchSize;
    }

    /**
     * @return the timeout of the connection (milliseconds)
     */
    public int connectTimeoutMs() {
        return connectTimeoutMs;
    }

    /**
     * @return the name of the policy of the DDL, for the log
     */
    public String ddlPolicy() {
        return ddlSkip ? "skip" : "fail";
    }

    /**
     * @return the name of the policy of the errors, for the log
     */
    public String errorPolicy() {
        return errorSkip ? "skip" : "fail";
    }

    /**
     * @return the options as a text, for the log
     */
    public String describe() {
        return "url=" + url + " schema=" + schema + " applyDdl=" + applyDdl + " ddlPolicy=" + ddlPolicy()
                + " schemaEvolution=" + schemaEvolution + " errorPolicy=" + errorPolicy() + " batchSize=" + batchSize;
    }

    /**
     * @return the policy of the schema evolution, in lower case
     */
    public String schemaEvolutionPolicy() {
        return schemaEvolution ? "basic" : "none";
    }

    /**
     * @param name the name of an option
     * @return whether the option is known
     */
    public static boolean isKnown(String name) {
        return KNOWN.contains(name.toLowerCase(Locale.ROOT));
    }

    /**
     * The names of the options that this implementation understands.
     */
    private static final List<String> KNOWN = List.of(
            "url",
            "username",
            "password",
            "driver",
            "schema",
            "table-prefix",
            "table-suffix",
            "key-columns",
            "apply-ddl",
            "ddl-policy",
            "schema-evolution",
            "error-policy",
            "batch-size",
            "auto-create",
            "include-f-ts",
            "connect-timeout-ms");
}
