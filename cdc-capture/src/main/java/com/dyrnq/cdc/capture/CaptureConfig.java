package com.dyrnq.cdc.capture;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.noear.solon.annotation.BindProps;
import org.noear.solon.annotation.Configuration;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.mysql.MySqlSourceConfig;
import com.dyrnq.cdc.mysql.PartialJsonMode;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqContext;

/**
 * Configuration of the capture side.
 *
 * <p>Bound with prefix {@code cdc.capture}; it can be written in {@code app.yml} on the classpath
 * and overridden with command line arguments ({@code --cdc.capture.mysql.host=...}).
 * List-valued configuration supports both forms:
 * <pre>{@code
 * # app.yml
 * cdc:
 *   capture:
 *     mysql:
 *       include-databases:
 *         - demo
 *         - other
 *
 * # command line (comma separated)
 * --cdc.capture.mysql.include-databases=demo,other
 * }</pre>
 */
@Configuration
@BindProps(prefix = "cdc.capture")
public class CaptureConfig {

    /**
     * MySQL connection and capture parameters.
     */
    @Configuration
    @BindProps(prefix = "cdc.capture.mysql")
    public static class MySql {

        /**
         * Database address.
         */
        public String host = "127.0.0.1";

        /**
         * Database port.
         */
        public int port = 3306;

        /**
         * Account (requires the REPLICATION SLAVE and REPLICATION CLIENT privileges).
         */
        public String username;

        /**
         * Password.
         */
        public String password;

        /**
         * Replica server-id; it must differ from the other replicas on the same master and must not
         * equal the master's server-id.
         */
        public long serverId = 10001L;

        /**
         * Starting binlog file name (file/pos mode). When empty the offset stored in the offset file
         * is used; when both are empty capture starts from the "current offset".
         */
        public String binlogFilename;

        /**
         * Starting binlog position (file/pos mode).
         */
        public long binlogPosition = 4L;

        /**
         * GTID set; when non-empty GTID mode is used (binlogFilename / binlogPosition are ignored).
         */
        public String gtidSet;

        /**
         * Connection timeout (milliseconds).
         */
        public long connectTimeout = 30_000L;

        /**
         * Whether the keepalive of the connector is enabled.
         *
         * <p>The connector reconnects on its own when it thinks that the connection is broken,
         * and it does it with the same server_id: the source then closes the connection of the
         * capture, and the connector reads the stream again from the position it started at -
         * everything that was published in between is published a second time. The capture
         * watches the connection itself (see silence-timeout), so the keepalive of the
         * connector is off by default.
         */
        public boolean keepAlive = false;

        /**
         * Heartbeat interval (milliseconds).
         */
        public long heartbeatInterval = 10_000L;

        /**
         * How long the source may be silent before the capture checks whether it is still there
         * (milliseconds).
         *
         * <p>The heartbeat of the source is the proof that the connection is alive (it comes
         * every {@code heartbeatInterval} milliseconds, even when nobody writes to the database),
         * so a source that stays silent for that long has a broken connection: the capture cuts
         * it and reconnects at the position it has reached. It asks the source over JDBC first,
         * so that the log tells a broken connection from a source that is gone. A value of 0
         * switches the check off.
         */
        public long silenceTimeout = 60_000L;

        /**
         * Databases to include; empty means all of them.
         */
        public List<String> includeDatabases = new ArrayList<>();

        /**
         * Databases to exclude.
         */
        public List<String> excludeDatabases = new ArrayList<>();

        /**
         * Tables to include; both the {@code db.table} and the {@code table} form are supported,
         * {@code *} is a wildcard.
         */
        public List<String> includeTables = new ArrayList<>();

        /**
         * Tables to exclude.
         */
        public List<String> excludeTables = new ArrayList<>();

        /**
         * Message key generation strategy: {@code PK} / {@code ALL} / {@code NONE}.
         */
        public String keyStrategy = "PK";

        /**
         * Extra parameters for the JDBC metadata connection.
         */
        public String jdbcParams =
                "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8";

        /**
         * What the capture does with a JSON column that the source writes as a difference:
         * {@code diff} / {@code reject}.
         *
         * <p>The source that runs with {@code binlog_row_value_options=PARTIAL_JSON} (MySQL
         * 8.0.21 and newer) writes the UPDATE as the "partial" event of the binlog, and a JSON
         * column of it can carry the difference between the old and the new document instead of
         * the document itself. With {@code diff} the difference is decoded and applied to the
         * document of the image before the change; with {@code reject} the row is refused and
         * the capture blocks on it.
         */
        public String partialJson = "diff";

        /**
         * The limit of the size of a transaction (bytes); 0 means no limit.
         *
         * <p>The capture buffers a whole transaction in memory (the rows of a transaction are
         * either all visible or all invisible on the sink side), so a transaction that is bigger
         * than the heap of the capture cannot be read. The capture stops on such a transaction
         * (it does not publish it and it does not move the position past it) and says how big it
         * is, instead of dying with an {@code OutOfMemoryError}.
         *
         * <p>The size is estimated, it does not have to be exact.
         */
        public long maxTransactionBytes = 0L;
    }

    /**
     * MQ related configuration.
     *
     * <p>Only the options that are the same for every implementation are bound here; the options
     * of an implementation are read from the namespace {@code cdc.capture.mq.options}, so that
     * every implementation can have its own keys (see {@link #toMqContext}).
     */
    @Configuration
    @BindProps(prefix = "cdc.capture.mq")
    public static class Mq {

        /**
         * The key of the type of the message queue in the configuration: the guidance of a
         * missing type names it, so that the operator knows what to set.
         */
        public static final String TYPE_KEY = "cdc.capture.mq.type";

        /**
         * The implementation of the message queue: {@code kafka}, {@code redis} or any other
         * implementation of the Java SPI ({@code rocketmq}, ...).
         *
         * <p>No implementation is built in: they are all add-on jars, they have to be put into the
         * {@code lib/} directory of the capture. The type is therefore required.
         */
        public String type = "";

        /**
         * Environment, which decides the topic naming: {@code PROD} / {@code TEST}.
         */
        public String env = "PROD";
    }

    /**
     * High availability related configuration.
     *
     * <p>When it is enabled, every replica of the same job competes for a lock (the advisory lock
     * of a JDBC database with {@code jdbc}, the ephemeral nodes of an ensemble with the other
     * implementations); the winner captures the stream, the others stay in standby and take over
     * when the winner disappears.
     */
    @Configuration
    @BindProps(prefix = "cdc.capture.ha")
    public static class Ha {

        /**
         * Whether the leader election is enabled.
         *
         * <p>{@code null} means <b>auto</b>: the HA mode is on when an election backend is
         * configured ({@link #elector} is not empty), because asking for an election is asking for
         * the replicas of a job to elect one leader among them. {@code true} forces the mode on
         * (the advisory lock of the source MySQL is used when no backend is configured), {@code
         * false} forces it off.
         *
         * <p>It requires a <b>shared</b> offset storage: the standby has to see the offset of the
         * leader it replaces, a local file would leave it with a stale (or missing) position.
         */
        public Boolean enabled = null;

        /**
         * The leader election: {@code jdbc} (the advisory lock of a JDBC database) or any other
         * implementation of the SPI (zookeeper, etcd, redis, ...).
         *
         * <p>Empty means "no election": the HA mode is off, unless {@link #enabled} forces it on.
         */
        public String elector = "";

        /**
         * Name of the lock; empty means {@code cdc-capture:<host>:<port>} of the source.
         */
        public String lockName = "";

        /**
         * How often a standby tries to take the lock (milliseconds).
         */
        public long retryInterval = 5_000L;

        /**
         * How often the leader verifies that it still holds the lock (milliseconds).
         *
         * <p>This is also the upper bound of the window in which a leader that has lost the
         * leadership may still deliver messages: the duplicates are removed by the idempotent
         * upsert of the consumer.
         */
        public long leaseCheckInterval = 5_000L;

        /**
         * Whether the HA mode is on.
         *
         * <p>The election backend is the switch: configuring one ({@link #elector} is not empty)
         * means "the replicas of this job elect one leader among them", so the mode is on. An
         * explicit {@link #enabled} always wins.
         *
         * @return true when the process has to compete for the leadership
         */
        public boolean haEnabled() {
            if (enabled != null) {
                return enabled;
            }
            return elector != null && !elector.isBlank();
        }

        /**
         * The election backend of the HA mode.
         *
         * @return the type of the election; the advisory lock of the source MySQL when no backend
         *         is configured
         */
        public String effectiveElector() {
            String type = elector == null ? null : elector.trim();
            return type == null || type.isEmpty() ? "jdbc" : type;
        }
    }

    /**
     * MySQL connection and capture parameters.
     */
    public MySql mysql = new MySql();

    /**
     * MQ related configuration.
     */
    public Mq mq = new Mq();

    /**
     * High availability related configuration.
     */
    public Ha ha = new Ha();

    /**
     * Capacity of the bounded queue between the binlog thread and the publisher thread
     * (unit: transaction batches).
     *
     * <p>The queue is bounded: when it fills up the binlog thread blocks, TCP backpressure reaches
     * MySQL, and the binlog piles up server-side. This is deliberate:
     * <b>slow is fine, losing data is not</b>.
     */
    public int queueSize = 8192;

    /**
     * Whether to persist the consumed offset (resume after a restart).
     */
    public boolean offsetPersist = true;

    /**
     * The identity of the stream: the name under which the offset of this capture is stored and
     * the lock of the election is taken.
     *
     * <p>Empty means {@code <host>:<port>} of the source.
     *
     * <p><b>The address of the source is not a good identity</b>. The source moves (another host,
     * another port, another name for the same database), and the capture would then look for the
     * offset of another stream: it would not find it, and it would start at the current position
     * of the source - the increments of the window would be lost without a trace. Two tasks of the
     * same source would share one offset as well: the second one would continue where the first
     * one stopped, and its own window would be skipped.
     *
     * <p>It is a name for humans, and it is a contract: changing it means <b>another stream</b>
     * (another offset, another lock). When the source of a stream moves, the name stays the same
     * and the offset follows it.
     */
    public String streamId = "";

    /**
     * What the capture does when the offset storage holds <b>no</b> offset for this stream:
     * {@code latest} (the default) or {@code fail}.
     *
     * <p>An empty storage is the first start of a capture, but it is also what a storage that was
     * emptied looks like, and what the storage of another stream looks like. The capture cannot
     * tell the two apart, so the operator says it: the policy is the declaration that the offset
     * of this stream has to be there.
     *
     * <ul>
     *     <li>{@code latest}: the capture starts at the current position of the source, the
     *     increments of the window are <b>lost</b> - which is what a first start wants;</li>
     *     <li>{@code fail}: the capture refuses to start and says that the offset of the stream is
     *     missing: the stream is a known one, and its offset has to be restored (or the stream has
     *     to be renamed).</li>
     * </ul>
     */
    public String offsetMissingPolicy = "latest";

    /**
     * How often the progress of the capture is written to the log (milliseconds), {@code 0}
     * switches the progress log off.
     *
     * <p>The progress line tells an operator that the capture is alive and how far behind it is:
     * the number of the delivered and of the failed records, the size of the queue between the
     * binlog thread and the publisher and the offset of the last delivered batch.
     */
    public long progressLogIntervalMs = 60_000L;

    /**
     * Offset storage: {@code file} (local file, single instance) or {@code jdbc} (a table in a JDBC
     * database, shared by all the replicas of the same job).
     *
     * <p>Any other implementation of the SPI works as well (zookeeper, etcd, redis, ...): they are
     * discovered with the Java SPI, so a jar on the classpath is enough.
     *
     * <p>The options of the implementation are read from {@code cdc.capture.offset-options.*}:
     * <pre>{@code
     * cdc:
     *   capture:
     *     offset-store: jdbc
     *     offset-options:
     *       url: jdbc:postgresql://10.0.0.9:5432/cdc
     *       schema: cdc
     *       table: cdc_offset
     *       auto-create: true
     * }</pre>
     */
    public String offsetStore = "file";

    /**
     * What the capture does when the offset storage holds an offset that cannot be read:
     * {@code fail} (the default), {@code earliest} or {@code latest}.
     *
     * <p>A storage that cannot be read is <b>not</b> an empty storage: an empty one is the first
     * start of a capture, a broken one is a failure that an operator has to look at. The capture
     * does not decide on its own to start at the current position of the source - that would skip
     * every increment that was written in the meantime, and the data would be lost without a
     * trace.
     *
     * <ul>
     *     <li>{@code fail}: the capture refuses to start and says which storage is broken;</li>
     *     <li>{@code earliest}: the capture starts at the oldest binlog file of the source,
     *     everything is replayed (the rows that were delivered already are delivered again);</li>
     *     <li>{@code latest}: the capture starts at the current position of the source, the
     *     increments of the window are <b>lost</b> - which is why it has to be chosen
     *     explicitly.</li>
     * </ul>
     *
     * <p><b>The policy applies to the file offset storage only.</b> The shared storages (a table
     * of a JDBC database, a znode, a Redis hash) hold the offset of the whole group of replicas:
     * starting them at the oldest binlog file would deliver everything again and break the
     * continuity of the failover. A shared storage that cannot be read always fails fast - the
     * capture refuses to start, and in the HA mode the takeover fails and the replica stays a
     * standby.
     */
    public String offsetCorruptPolicy = "fail";

    /**
     * The policy of a corrupted offset storage.
     */
    public enum OffsetCorruptPolicy {

        /**
         * The capture refuses to start.
         */
        FAIL,

        /**
         * The capture starts at the oldest binlog file of the source.
         */
        EARLIEST,

        /**
         * The capture starts at the current position of the source.
         */
        LATEST;

        /**
         * Parses the configured value.
         *
         * @param value the configured value; empty means {@link #FAIL}
         * @return the policy, {@link #FAIL} when the value is not known (the safest one: the
         *         capture does not start on a storage it cannot read)
         */
        public static OffsetCorruptPolicy parse(String value) {
            if (value == null || value.isBlank()) {
                return FAIL;
            }
            try {
                return valueOf(value.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                return FAIL;
            }
        }
    }

    /**
     * The policy of a corrupted offset storage.
     *
     * @return the policy that is applied when the offset storage cannot be read
     */
    public OffsetCorruptPolicy effectiveOffsetCorruptPolicy() {
        return OffsetCorruptPolicy.parse(offsetCorruptPolicy);
    }

    /**
     * The policy of an offset storage that holds no offset for the stream.
     */
    public enum OffsetMissingPolicy {

        /**
         * The capture starts at the current position of the source.
         */
        LATEST,

        /**
         * The capture refuses to start.
         */
        FAIL;

        /**
         * Parses the configured value.
         *
         * @param value the configured value; empty means {@link #LATEST}
         * @return the policy, {@link #LATEST} when the value is not known (the first start of a
         *         capture is the common case, and it must not be broken by a typo)
         */
        public static OffsetMissingPolicy parse(String value) {
            if (value == null || value.isBlank()) {
                return LATEST;
            }
            try {
                return valueOf(value.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                return LATEST;
            }
        }
    }

    /**
     * The policy of an offset storage that holds no offset for the stream.
     *
     * @return the policy that is applied when the offset storage holds no offset
     */
    public OffsetMissingPolicy effectiveOffsetMissingPolicy() {
        return OffsetMissingPolicy.parse(offsetMissingPolicy);
    }

    /**
     * What the capture does when the binlog file of its start position is not on the source any
     * more: {@code fail} (the default), {@code earliest} or {@code latest}.
     *
     * <p>The source purges its binlog files (the retention of {@code binlog_expire_logs_seconds},
     * a {@code PURGE BINARY LOGS}, a {@code RESET MASTER}). The increments that were written after
     * the start position are then not on the source any more, and the capture cannot read them:
     * the connector asks for a file that does not exist and fails, over and over again.
     *
     * <ul>
     *     <li>{@code fail}: the capture refuses to start and says that the binlog of the start
     *     position has been purged - the window has to be loaded again (a snapshot of the source)
     *     before the capture goes on;</li>
     *     <li>{@code earliest}: the capture starts at the oldest binlog file the source still has:
     *     the capture goes on, the increments of the window are <b>lost</b>;</li>
     *     <li>{@code latest}: the capture starts at the current position of the source: the capture
     *     goes on, the increments of the window are <b>lost</b>.</li>
     * </ul>
     *
     * <p>The policy applies to the file/pos mode: in the GTID mode the position is a set of
     * transactions and not a file.
     */
    public String purgedBinlogPolicy = "fail";

    /**
     * The policy of a start position that the source does not have any more.
     */
    public enum PurgedBinlogPolicy {

        /**
         * The capture refuses to start.
         */
        FAIL,

        /**
         * The capture starts at the oldest binlog file of the source.
         */
        EARLIEST,

        /**
         * The capture starts at the current position of the source.
         */
        LATEST;

        /**
         * Parses the configured value.
         *
         * @param value the configured value; empty means {@link #FAIL}
         * @return the policy, {@link #FAIL} when the value is not known (the safest one: the
         *         capture does not start on a position it cannot read)
         */
        public static PurgedBinlogPolicy parse(String value) {
            if (value == null || value.isBlank()) {
                return FAIL;
            }
            try {
                return valueOf(value.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                return FAIL;
            }
        }
    }

    /**
     * The policy of a start position that the source does not have any more.
     *
     * @return the policy that is applied when the binlog file of the start position has been purged
     */
    public PurgedBinlogPolicy effectivePurgedBinlogPolicy() {
        return PurgedBinlogPolicy.parse(purgedBinlogPolicy);
    }

    /**
     * Converts to the capture kernel configuration.
     *
     * @return the capture kernel configuration
     */
    public MySqlSourceConfig toSourceConfig() {
        MySqlSourceConfig c = new MySqlSourceConfig();
        c.setHost(mysql.host);
        c.setPort(mysql.port);
        c.setUsername(mysql.username);
        c.setPassword(mysql.password);
        c.setServerId(mysql.serverId);
        c.setBinlogFilename(mysql.binlogFilename);
        c.setBinlogPosition(mysql.binlogPosition);
        c.setGtidSet(mysql.gtidSet);
        c.setConnectTimeout(mysql.connectTimeout);
        c.setKeepAlive(mysql.keepAlive);
        c.setHeartbeatInterval(mysql.heartbeatInterval);
        c.setSilenceTimeout(mysql.silenceTimeout);
        c.setIncludeDatabases(toSet(mysql.includeDatabases));
        c.setExcludeDatabases(toSet(mysql.excludeDatabases));
        c.setIncludeTables(toSet(mysql.includeTables));
        c.setExcludeTables(toSet(mysql.excludeTables));
        c.setKeyStrategy(parseKeyStrategy(mysql.keyStrategy));
        c.setJdbcParams(mysql.jdbcParams);
        c.setPartialJson(parsePartialJson(mysql.partialJson));
        c.setMaxTransactionBytes(mysql.maxTransactionBytes);
        return c;
    }

    /**
     * Converts to the context of the MQ implementation.
     *
     * <p>The options of the implementation are read from the namespace
     * {@code cdc.capture.mq.options.*}; every implementation only reads the keys it knows.
     *
     * @param options the options of the implementation
     * @return the context of the producer
     */
    public MqContext toMqContext(SpiOptions options) {
        return new MqContext(mq.type, Env.parse(mq.env), "", List.of(), "", options);
    }

    private static Set<String> toSet(List<String> values) {
        Set<String> set = new LinkedHashSet<>();
        if (values == null) {
            return set;
        }
        for (String v : values) {
            if (v != null && !v.isBlank()) {
                set.add(v.trim());
            }
        }
        return set;
    }

    private static MySqlSourceConfig.KeyStrategy parseKeyStrategy(String value) {
        if (value == null || value.isBlank()) {
            return MySqlSourceConfig.KeyStrategy.PK;
        }
        try {
            return MySqlSourceConfig.KeyStrategy.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return MySqlSourceConfig.KeyStrategy.PK;
        }
    }

    /**
     * The mode of the JSON columns that the source writes as a difference.
     *
     * <p>An unknown value falls back to the default: the capture service writes a warning about
     * it when it starts (it reads the option of the configuration once).
     *
     * @param value the value of the option
     * @return the mode
     */
    private static PartialJsonMode parsePartialJson(String value) {
        try {
            return PartialJsonMode.parse(value);
        } catch (IllegalArgumentException e) {
            return PartialJsonMode.DIFF;
        }
    }
}
