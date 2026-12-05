package com.dyrnq.cdc.mysql;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * MySQL binlog capture configuration.
 */
public class MySqlSourceConfig {

    /**
     * Strategy for generating the message key.
     */
    public enum KeyStrategy {
        /**
         * The values of the primary key (the identity of the row); falls back to all
         * columns when the table has no primary key.
         */
        PK,
        /**
         * The values of every column of the row.
         */
        ALL,
        /**
         * No key is set (left to the MQ partition strategy).
         */
        NONE
    }

    /**
     * Database address.
     */
    private String host = "127.0.0.1";

    /**
     * Database port.
     */
    private int port = 3306;

    /**
     * Account (needs the REPLICATION SLAVE and REPLICATION CLIENT privileges).
     */
    private String username;

    /**
     * Password.
     */
    private String password;

    /**
     * Replica server-id; it must differ from the other replicas on the same master.
     */
    private long serverId = 10001L;

    /**
     * Starting binlog file name (file/pos mode).
     */
    private String binlogFilename;

    /**
     * Starting binlog position (file/pos mode).
     */
    private long binlogPosition = 4L;

    /**
     * GTID set; when non-empty the GTID mode is used (binlogFilename / binlogPosition are ignored).
     */
    private String gtidSet;

    /**
     * Connection timeout (milliseconds).
     */
    private long connectTimeout = 30_000L;

    /**
     * Whether the keepalive of the connector is enabled.
     *
     * <p>The connector reconnects on its own when it thinks that the connection is broken, and
     * it does it <b>with the same server_id</b>: the source then closes the connection of the
     * capture ("a replica with the same server_id has connected"), and the connector reads the
     * stream again <b>from the position it started at</b> - everything that was published in
     * between is published a second time. The capture watches the connection itself and
     * reconnects at its own position, so the keepalive of the connector is off by default.
     */
    private boolean keepAlive = false;

    /**
     * Heartbeat interval (milliseconds).
     */
    private long heartbeatInterval = 10_000L;

    /**
     * How long the source may be silent before the capture checks whether it is still there
     * (milliseconds).
     *
     * <p>The heartbeat of the source is the proof that the connection is alive: it comes every
     * {@code heartbeatInterval} milliseconds, even when nobody writes to the database, so a source
     * that stays silent for that long has a broken connection. The capture then cuts it and
     * reconnects at the position it has reached. It asks the source over JDBC first, so that the
     * log tells a broken connection from a source that is gone. A value of 0 switches the check
     * off.
     */
    private long silenceTimeout = 60_000L;

    /**
     * Databases to include; empty means all.
     */
    private Set<String> includeDatabases = new LinkedHashSet<>();

    /**
     * Databases to exclude.
     */
    private Set<String> excludeDatabases = new LinkedHashSet<>();

    /**
     * Tables to include; both {@code db.table} and {@code table} forms are supported, {@code *} is a wildcard.
     */
    private Set<String> includeTables = new LinkedHashSet<>();

    /**
     * Tables to exclude.
     */
    private Set<String> excludeTables = new LinkedHashSet<>();

    /**
     * Message key strategy.
     */
    private KeyStrategy keyStrategy = KeyStrategy.PK;

    /**
     * Extra parameters for the JDBC metadata connection.
     */
    private String jdbcParams = "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8";

    /**
     * What the capture does with a JSON column that the source writes as a difference.
     *
     * <p>The source that runs with {@code binlog_row_value_options=PARTIAL_JSON} writes the
     * UPDATE as the "partial" event of the binlog, and a JSON column of it can carry the
     * difference between the old and the new document instead of the document itself.
     */
    private PartialJsonMode partialJson = PartialJsonMode.DIFF;

    /**
     * The limit of the size of a transaction (bytes); 0 means no limit.
     *
     * <p>The capture buffers a whole transaction in memory (the rows of a transaction are either
     * all visible or all invisible on the sink side), so a transaction that is bigger than the
     * heap of the capture cannot be read. The capture stops on such a transaction instead of
     * dying with an {@code OutOfMemoryError}, and the operator raises the limit or leaves that
     * table out.
     */
    private long maxTransactionBytes = 0L;

    /**
     * @return database address
     */
    public String getHost() {
        return host;
    }

    /**
     * @param host database address
     */
    public void setHost(String host) {
        this.host = host;
    }

    /**
     * @return database port
     */
    public int getPort() {
        return port;
    }

    /**
     * @param port database port
     */
    public void setPort(int port) {
        this.port = port;
    }

    /**
     * @return account name
     */
    public String getUsername() {
        return username;
    }

    /**
     * @param username account name
     */
    public void setUsername(String username) {
        this.username = username;
    }

    /**
     * @return password
     */
    public String getPassword() {
        return password;
    }

    /**
     * @param password password
     */
    public void setPassword(String password) {
        this.password = password;
    }

    /**
     * @return replica server-id
     */
    public long getServerId() {
        return serverId;
    }

    /**
     * @param serverId replica server-id
     */
    public void setServerId(long serverId) {
        this.serverId = serverId;
    }

    /**
     * @return starting binlog file name
     */
    public String getBinlogFilename() {
        return binlogFilename;
    }

    /**
     * @param binlogFilename starting binlog file name
     */
    public void setBinlogFilename(String binlogFilename) {
        this.binlogFilename = binlogFilename;
    }

    /**
     * @return starting binlog position
     */
    public long getBinlogPosition() {
        return binlogPosition;
    }

    /**
     * @param binlogPosition starting binlog position
     */
    public void setBinlogPosition(long binlogPosition) {
        this.binlogPosition = binlogPosition;
    }

    /**
     * @return GTID set
     */
    public String getGtidSet() {
        return gtidSet;
    }

    /**
     * @param gtidSet GTID set
     */
    public void setGtidSet(String gtidSet) {
        this.gtidSet = gtidSet;
    }

    /**
     * @return connection timeout (milliseconds)
     */
    public long getConnectTimeout() {
        return connectTimeout;
    }

    /**
     * @param connectTimeout connection timeout (milliseconds)
     */
    public void setConnectTimeout(long connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    /**
     * @return whether keepalive is enabled
     */
    public boolean isKeepAlive() {
        return keepAlive;
    }

    /**
     * @param keepAlive whether keepalive is enabled
     */
    public void setKeepAlive(boolean keepAlive) {
        this.keepAlive = keepAlive;
    }

    /**
     * @return how long the source may be silent before the capture checks it (milliseconds)
     */
    public long getSilenceTimeout() {
        return silenceTimeout;
    }

    /**
     * @param silenceTimeout how long the source may be silent before the capture checks it
     *                        (milliseconds)
     */
    public void setSilenceTimeout(long silenceTimeout) {
        this.silenceTimeout = silenceTimeout;
    }

    /**
     * @return heartbeat interval (milliseconds)
     */
    public long getHeartbeatInterval() {
        return heartbeatInterval;
    }

    /**
     * @param heartbeatInterval heartbeat interval (milliseconds)
     */
    public void setHeartbeatInterval(long heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    /**
     * @return databases to include
     */
    public Set<String> getIncludeDatabases() {
        return includeDatabases;
    }

    /**
     * @param includeDatabases databases to include
     */
    public void setIncludeDatabases(Set<String> includeDatabases) {
        this.includeDatabases = includeDatabases;
    }

    /**
     * @return databases to exclude
     */
    public Set<String> getExcludeDatabases() {
        return excludeDatabases;
    }

    /**
     * @param excludeDatabases databases to exclude
     */
    public void setExcludeDatabases(Set<String> excludeDatabases) {
        this.excludeDatabases = excludeDatabases;
    }

    /**
     * @return tables to include
     */
    public Set<String> getIncludeTables() {
        return includeTables;
    }

    /**
     * @param includeTables tables to include
     */
    public void setIncludeTables(Set<String> includeTables) {
        this.includeTables = includeTables;
    }

    /**
     * @return tables to exclude
     */
    public Set<String> getExcludeTables() {
        return excludeTables;
    }

    /**
     * @param excludeTables tables to exclude
     */
    public void setExcludeTables(Set<String> excludeTables) {
        this.excludeTables = excludeTables;
    }

    /**
     * @return message key strategy
     */
    public KeyStrategy getKeyStrategy() {
        return keyStrategy;
    }

    /**
     * @param keyStrategy message key strategy
     */
    public void setKeyStrategy(KeyStrategy keyStrategy) {
        this.keyStrategy = keyStrategy;
    }

    /**
     * @return extra parameters for the JDBC metadata connection
     */
    public String getJdbcParams() {
        return jdbcParams;
    }

    /**
     * @param jdbcParams extra parameters for the JDBC metadata connection
     */
    public void setJdbcParams(String jdbcParams) {
        this.jdbcParams = jdbcParams;
    }

    /**
     * @return what the capture does with a JSON column that the source writes as a difference
     */
    public PartialJsonMode getPartialJson() {
        return partialJson;
    }

    /**
     * @param partialJson what the capture does with a JSON column that the source writes as a
     *                    difference
     */
    public void setPartialJson(PartialJsonMode partialJson) {
        this.partialJson = partialJson;
    }

    /**
     * @return the limit of the size of a transaction (bytes), 0 means no limit
     */
    public long getMaxTransactionBytes() {
        return maxTransactionBytes;
    }

    /**
     * @param maxTransactionBytes the limit of the size of a transaction (bytes), 0 means no
     *                            limit
     */
    public void setMaxTransactionBytes(long maxTransactionBytes) {
        this.maxTransactionBytes = maxTransactionBytes;
    }

    /**
     * Builds the JDBC URL.
     *
     * @return JDBC URL
     */
    public String jdbcUrl() {
        StringBuilder sb = new StringBuilder("jdbc:mysql://")
                .append(host)
                .append(':')
                .append(port)
                .append('/');
        if (jdbcParams != null && !jdbcParams.isBlank()) {
            sb.append('?').append(jdbcParams);
        }
        return sb.toString();
    }

    /**
     * Whether a table should be captured.
     *
     * @param db    database name
     * @param table table name
     * @return whether to capture
     */
    public boolean accept(String db, String table) {
        if (db == null || table == null) {
            return false;
        }
        if (!includeDatabases.isEmpty() && !includeDatabases.contains(db)) {
            return false;
        }
        if (excludeDatabases.contains(db)) {
            return false;
        }
        if (!includeTables.isEmpty() && !matchAny(includeTables, db, table)) {
            return false;
        }
        return !matchAny(excludeTables, db, table);
    }

    /**
     * Whether a database should be captured.
     *
     * <p>Filters by database only, ignoring tables - it is meant for database-level DDL
     * (statements such as {@code CREATE DATABASE} that have no target table).
     * Table-level filtering is meaningless for database-level DDL, so it does not take part in the decision.
     *
     * @param db database name
     * @return whether to capture
     */
    public boolean acceptDatabase(String db) {
        if (db == null) {
            return false;
        }
        if (!includeDatabases.isEmpty() && !includeDatabases.contains(db)) {
            return false;
        }
        return !excludeDatabases.contains(db);
    }

    /**
     * Wildcard match. A pattern can be written as {@code db.table} or {@code table},
     * {@code *} stands for any characters.
     *
     * @param patterns pattern set
     * @param db       database name
     * @param table    table name
     * @return whether it matched
     */
    static boolean matchAny(Set<String> patterns, String db, String table) {
        for (String pattern : patterns) {
            if (match(pattern, db, table)) {
                return true;
            }
        }
        return false;
    }

    private static boolean match(String pattern, String db, String table) {
        if (pattern == null || pattern.isBlank()) {
            return false;
        }
        String p = pattern.trim();
        if (p.indexOf('.') < 0) {
            return wildcardMatch(p, table);
        }
        return wildcardMatch(p, db + "." + table);
    }

    /**
     * Wildcard match supporting only {@code *}.
     *
     * @param pattern pattern
     * @param value   value
     * @return whether it matched
     */
    static boolean wildcardMatch(String pattern, String value) {
        int p = 0;
        int v = 0;
        int star = -1;
        int mark = 0;
        while (v < value.length()) {
            if (p < pattern.length() && (pattern.charAt(p) == '?' || pattern.charAt(p) == value.charAt(v))) {
                p++;
                v++;
            } else if (p < pattern.length() && pattern.charAt(p) == '*') {
                star = p++;
                mark = v;
            } else if (star >= 0) {
                p = star + 1;
                v = ++mark;
            } else {
                return false;
            }
        }
        while (p < pattern.length() && pattern.charAt(p) == '*') {
            p++;
        }
        return p == pattern.length();
    }
}
