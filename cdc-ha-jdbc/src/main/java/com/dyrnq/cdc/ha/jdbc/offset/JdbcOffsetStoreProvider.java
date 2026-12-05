package com.dyrnq.cdc.ha.jdbc.offset;

import com.dyrnq.cdc.ha.jdbc.JdbcDrivers;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreProvider;

/**
 * Provider of the shared offset storage (a table of a JDBC database).
 *
 * <p>Options:
 * <ul>
 *     <li>{@code url} — the JDBC URL of the database (default: the source MySQL)</li>
 *     <li>{@code username} / {@code password} — the account (default: the account of the source)</li>
 *     <li>{@code driver} — the JDBC driver to load, when it is not registered already (e.g.
 *         {@code org.postgresql.Driver})</li>
 *     <li>{@code schema} — the schema of the offset table (default {@code cdc})</li>
 *     <li>{@code table} — the name of the offset table (default {@code cdc_offset})</li>
 *     <li>{@code source-id} — the identity of the stream, the key of the row of the offset (default:
 *     the identity of the capture, {@code cdc.capture.stream-id}). It tells the tasks of the same
 *     source apart: two tasks of one source have two rows, and each of them has its own offset</li>
 *     <li>{@code term-table} — the name of the table that holds the token of the leadership (default
 *         the name of the offset table with {@code _term} appended, e.g. {@code cdc_offset_term}): the
 *         token lives in a table of its own, so that it does not travel with the backup of the
 *         offset</li>
 *     <li>{@code auto-create} — whether the schema and the table are created when they do not exist
 *         (default {@code true})</li>
 * </ul>
 *
 * <p>The database is the one of the URL, and its dialect (MySQL, PostgreSQL, ...) is detected from
 * it: the same options work with every database.
 */
public class JdbcOffsetStoreProvider implements OffsetStoreProvider {

    /**
     * The type of the storage in the configuration.
     */
    public static final String TYPE = "jdbc";

    /**
     * The default schema of the offset table.
     */
    public static final String DEFAULT_SCHEMA = "cdc";

    /**
     * The default name of the offset table.
     */
    public static final String DEFAULT_TABLE = "cdc_offset";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OffsetStore create(OffsetStoreContext context) {
        SpiOptions options = context.options();
        String url = options.getAny(context.jdbcUrl(), "url", "jdbc-url");
        String username = options.getAny(context.username(), "username", "user");
        String password = options.getAny(context.password(), "password");
        JdbcDrivers.load(options.get("driver"));
        String schema = options.getAny(DEFAULT_SCHEMA, "schema");
        String table = options.getAny(DEFAULT_TABLE, "table");
        // The identity of the stream: the row of the offset is keyed by it. It can be set here, so
        // that two tasks of the same source have two rows (the Zookeeper and the Redis backend
        // have the same freedom with their path and their key).
        String sourceId = options.getAny(context.sourceId(), "source-id");
        // The token of the leadership lives in a table of its own, so that it does not travel
        // with the backup of the offset.
        String termTable = options.getAny(JdbcOffsetStore.defaultTermTable(table), "term-table");
        boolean autoCreate = options.getBoolean("auto-create", options.getBoolean("autoCreate", true));
        return new JdbcOffsetStore(url, username, password, schema, table, termTable, sourceId, autoCreate);
    }
}
