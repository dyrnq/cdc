package com.dyrnq.cdc.sink.es;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the Elasticsearch landing.
 *
 * <p>They are read from the namespace {@code cdc.sink.sink.options.*} of the configuration:
 *
 * <table border="1">
 *   <caption>The options</caption>
 *   <tr><th>Option</th><th>Default</th><th>Meaning</th></tr>
 *   <tr><td>{@code hosts}</td><td>{@code http://127.0.0.1:9200}</td><td>the hosts of the cluster,
 *       comma separated</td></tr>
 *   <tr><td>{@code username} / {@code password}</td><td>-</td><td>the credentials</td></tr>
 *   <tr><td>{@code index-pattern}</td><td>{@code {db}.{table}}</td><td>the name of the index of a
 *       table; the placeholders {@code {db}} and {@code {table}} are replaced</td></tr>
 *   <tr><td>{@code index-disambiguation}</td><td>{@code auto}</td><td>how the name of an index
 *       tells two tables of the source apart: {@code auto} (the name of the index carries the
 *       identity of the table when the name of the table does not survive the normalization as
 *       it is), {@code always} (it always carries it) or {@code never} (it never does)</td></tr>
 *   <tr><td>{@code include-meta}</td><td>true</td><td>whether the metadata of the change is added
 *       to the document (the object {@code __cdc})</td></tr>
 *   <tr><td>{@code include-f-ts}</td><td>false</td><td>whether the column {@code f_ts} (the
 *       timestamp of the materialization) is written to the document</td></tr>
 *   <tr><td>{@code auto-create}</td><td>true</td><td>whether an index that does not exist is
 *       created (with the mapping of the schema)</td></tr>
 *   <tr><td>{@code decimal-handling}</td><td>{@code scaled-float}</td><td>how a decimal of the
 *       source is carried: {@code scaled-float} (a number of Elasticsearch) or {@code string}
 *       (the text of its digits)</td></tr>
 *   <tr><td>{@code bulk-size}</td><td>500</td><td>the number of actions of one bulk request</td></tr>
 *   <tr><td>{@code timeout-ms}</td><td>30000</td><td>the timeout of a request</td></tr>
 *   <tr><td>{@code connect-timeout-ms}</td><td>10000</td><td>the timeout of the connection</td></tr>
 *   <tr><td>{@code ssl}</td><td>false</td><td>whether the hosts without a scheme speak
 *       HTTPS</td></tr>
 *   <tr><td>{@code trust-cert}</td><td>false</td><td>whether the certificate of the server is
 *       trusted (the TLS is not verified)</td></tr>
 *   <tr><td>{@code ca-cert}</td><td>-</td><td>the path of the certificate of the authority</td></tr>
 * </table>
 */
public final class EsSinkOptions {

    /**
     * The name of the object that holds the metadata of the change.
     */
    public static final String META_FIELD = "__cdc";

    /**
     * The name of the field that holds the timestamp of the materialization.
     *
     * <p>The value comes from the technical name of the protocol ({@code __cdc_f_ts}), so that a
     * column of the source can be named {@code f_ts} without taking the place of the timestamp.
     */
    public static final String FTS_FIELD = "f_ts";

    /**
     * The longest name an index of Elasticsearch can have.
     */
    private static final int MAX_INDEX_LENGTH = 255;

    /**
     * The number of the hexadecimal characters of the digest that identifies a table.
     *
     * <p>64 bits: two tables of a source never get the same digest (the probability of it is
     * far below the one of a hardware failure).
     */
    private static final int DIGEST_LENGTH = 16;

    private final List<String> hosts;

    private final String username;

    private final String password;

    private final String indexPattern;

    private final EsIndexDisambiguation disambiguation;

    private final boolean includeMeta;

    private final boolean includeFts;

    private final boolean autoCreate;

    private final EsDecimal decimalHandling;

    private final boolean ssl;

    private final boolean trustCert;

    private final String caCert;

    private final int bulkSize;

    private final int timeoutMs;

    private final int connectTimeoutMs;

    /**
     * The name of the index of every table of the source.
     *
     * <p>The name of the index is asked for every change, and the digest of the identity of the
     * table is computed every time: the names are kept, so that they are computed once.
     */
    private final Map<String, String> indices = new ConcurrentHashMap<>();

    private EsSinkOptions(
            List<String> hosts,
            String username,
            String password,
            String indexPattern,
            EsIndexDisambiguation disambiguation,
            boolean includeMeta,
            boolean includeFts,
            boolean autoCreate,
            EsDecimal decimalHandling,
            boolean ssl,
            boolean trustCert,
            String caCert,
            int bulkSize,
            int timeoutMs,
            int connectTimeoutMs) {
        this.hosts = hosts;
        this.username = username;
        this.password = password;
        this.indexPattern = indexPattern;
        this.disambiguation = disambiguation;
        this.includeMeta = includeMeta;
        this.includeFts = includeFts;
        this.autoCreate = autoCreate;
        this.decimalHandling = decimalHandling;
        this.ssl = ssl;
        this.trustCert = trustCert;
        this.caCert = caCert;
        this.bulkSize = bulkSize;
        this.timeoutMs = timeoutMs;
        this.connectTimeoutMs = connectTimeoutMs;
    }

    /**
     * Reads the options of the landing.
     *
     * @param options the options of the namespace {@code cdc.sink.sink.options}
     * @return the options
     * @throws IllegalArgumentException when a required option is missing or an option is wrong
     */
    public static EsSinkOptions from(SpiOptions options) {
        String hosts = options.get("hosts", "http://127.0.0.1:9200").trim();
        if (hosts.isEmpty()) {
            throw new IllegalArgumentException("The option 'hosts' of the Elasticsearch landing is required");
        }
        String pattern = options.get("index-pattern", "{db}.{table}").trim();
        if (pattern.isEmpty()) {
            throw new IllegalArgumentException(
                    "The option 'index-pattern' of the Elasticsearch landing cannot be empty");
        }
        return new EsSinkOptions(
                splitHosts(hosts),
                options.get("username", ""),
                options.get("password", ""),
                pattern,
                EsIndexDisambiguation.of(options.get("index-disambiguation", "auto")),
                options.getBoolean("include-meta", true),
                options.getBoolean("include-f-ts", false),
                options.getBoolean("auto-create", true),
                EsDecimal.of(options.get("decimal-handling", EsDecimal.SCALED_FLOAT.option())),
                options.getBoolean("ssl", false),
                options.getBoolean("trust-cert", false),
                options.get("ca-cert", "").trim(),
                Math.max(1, options.getInt("bulk-size", 500)),
                Math.max(0, options.getInt("timeout-ms", 30_000)),
                Math.max(0, options.getInt("connect-timeout-ms", 10_000)));
    }

    /**
     * Splits the list of the hosts.
     *
     * @param value the comma separated hosts
     * @return the hosts
     */
    private static List<String> splitHosts(String value) {
        List<String> out = new ArrayList<>();
        for (String part : value.split(",")) {
            String host = part.trim();
            if (!host.isEmpty()) {
                out.add(host);
            }
        }
        return out;
    }

    /**
     * The hosts of the cluster, with their scheme.
     *
     * @return the hosts
     */
    public List<String> hosts() {
        return hosts;
    }

    /**
     * The host of the cluster, with its scheme.
     *
     * @param host the host, as it is written in the options
     * @return the host
     */
    public String host(String host) {
        String text = host.trim();
        if (text.startsWith("http://") || text.startsWith("https://")) {
            return text;
        }
        return (ssl ? "https://" : "http://") + text;
    }

    /**
     * @return the user of the credentials, empty when there is none
     */
    public String username() {
        return username;
    }

    /**
     * @return the password of the credentials, empty when there is none
     */
    public String password() {
        return password;
    }

    /**
     * @return whether the cluster asks for credentials
     */
    public boolean hasCredentials() {
        return !username.isEmpty();
    }

    /**
     * @return the pattern of the names of the indices
     */
    public String indexPattern() {
        return indexPattern;
    }

    /**
     * @return how the name of an index tells two tables of the source apart
     */
    public EsIndexDisambiguation disambiguation() {
        return disambiguation;
    }

    /**
     * The name of the index of a table.
     *
     * <p>The name of an index cannot hold an upper case letter, so it is put in lower case, and
     * the characters that Elasticsearch does not accept are replaced by an underscore. That is
     * <b>not a one to one mapping</b>: the tables {@code T_Order} and {@code t_order} of the same
     * database get the same name, and so do the tables {@code my order} and {@code my_order}. The
     * rows of two such tables would overwrite each other, because the identifier of a document is
     * the key of the row.
     *
     * <p>The name of the index therefore carries the identity of the table (a digest of the
     * database and of the table) when the name of the table does not survive the normalization
     * as it is. The tables whose name is already the name of an index keep the index they have,
     * so the indices that exist keep receiving their rows.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the name of the index
     */
    public String indexOf(String database, String table) {
        String db = database == null ? "" : database;
        String name = table == null ? "" : table;
        return indices.computeIfAbsent(key(db, name), ignored -> computeIndex(db, name));
    }

    /**
     * The name of the index of a table, computed.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the name of the index
     */
    private String computeIndex(String database, String table) {
        String name = nameOf(database, table);
        String index = sanitize(name);
        switch (disambiguation) {
            case ALWAYS:
                // the name of every index carries the identity of its table
                return withIdentity(index, database, table);
            case NEVER:
                return index;
            case AUTO:
            default:
                // The name of the table does not survive the normalization as it is (an upper
                // case letter, a character that Elasticsearch does not accept): the identity of
                // the table is added to the name of the index, so that two tables never share
                // an index.
                return index.equals(name) ? index : withIdentity(index, database, table);
        }
    }

    /**
     * The key of the identity of a table of the source.
     *
     * <p>The length of the database is part of it, so that the database and the table are told
     * apart: the database {@code a} and the table {@code bc} are not the database {@code ab} and
     * the table {@code c}.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the key
     */
    private static String key(String database, String table) {
        String db = database == null ? "" : database;
        String name = table == null ? "" : table;
        return db.length() + ":" + db + name;
    }

    /**
     * The name of an index, with the identity of the table it belongs to.
     *
     * <p>The identity is a digest of the database and of the table: it is stable (the same table
     * always gets the same index) and it loses nothing (two tables never get the same one).
     *
     * @param index    the name of the index
     * @param database the database of the source
     * @param table    the table of the source
     * @return the name of the index
     */
    private static String withIdentity(String index, String database, String table) {
        String suffix = "-" + identity(database, table);
        if (index.length() + suffix.length() > MAX_INDEX_LENGTH) {
            // the name of an index cannot be longer than that: the beginning of the name is
            // kept, the identity is not lost (it is at the end of the name)
            index = index.substring(0, MAX_INDEX_LENGTH - suffix.length());
        }
        return index + suffix;
    }

    /**
     * The identity of a table of the source: a digest of its database and of its name.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the identity, as a hexadecimal text
     */
    static String identity(String database, String table) {
        String source = key(database, table);
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(source.getBytes(StandardCharsets.UTF_8));
            StringBuilder out = new StringBuilder(DIGEST_LENGTH);
            for (int i = 0; i < DIGEST_LENGTH / 2; i++) {
                out.append(Character.forDigit((hash[i] >> 4) & 0xF, 16));
                out.append(Character.forDigit(hash[i] & 0xF, 16));
            }
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is part of every runtime
            throw new IllegalStateException("The identity of the table cannot be computed", e);
        }
    }

    /**
     * The name of the index of a table, before it is normalized.
     *
     * <p>It is the pattern with the placeholders replaced: it is the name the operator asked
     * for. Two tables whose name is the same here are two tables that the operator put in the
     * same index on purpose.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the name of the index, before it is normalized
     */
    public String nameOf(String database, String table) {
        String name = indexPattern.replace("{db}", database == null ? "" : database);
        return name.replace("{table}", table == null ? "" : table);
    }

    /**
     * The name of an index, with the characters that Elasticsearch does not accept replaced by an
     * underscore.
     *
     * @param name the name
     * @return the name of the index
     */
    public static String sanitize(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        StringBuilder sb = new StringBuilder(lower.length());
        for (int i = 0; i < lower.length(); i++) {
            char c = lower.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.';
            sb.append(allowed ? c : '_');
        }
        String out = sb.toString();
        if (out.isEmpty()) {
            return "cdc";
        }
        // the name of an index cannot begin with these characters
        char first = out.charAt(0);
        if (first == '-' || first == '_' || first == '+') {
            return "c" + out;
        }
        return out;
    }

    /**
     * @return whether the metadata of the change is added to the document
     */
    public boolean includeMeta() {
        return includeMeta;
    }

    /**
     * @return whether the column {@code f_ts} is written to the document
     */
    public boolean includeFts() {
        return includeFts;
    }

    /**
     * @return whether an index that does not exist is created
     */
    public boolean autoCreate() {
        return autoCreate;
    }

    /**
     * How a decimal of the source is carried by the index.
     *
     * @return the choice
     */
    public EsDecimal decimalHandling() {
        return decimalHandling;
    }

    /**
     * @return whether the certificate of the server is trusted
     */
    public boolean trustCert() {
        return trustCert;
    }

    /**
     * @return the path of the certificate of the authority, empty when there is none
     */
    public String caCert() {
        return caCert;
    }

    /**
     * @return the number of actions of one bulk request
     */
    public int bulkSize() {
        return bulkSize;
    }

    /**
     * @return the timeout of a request (milliseconds)
     */
    public int timeoutMs() {
        return timeoutMs;
    }

    /**
     * @return the timeout of the connection (milliseconds)
     */
    public int connectTimeoutMs() {
        return connectTimeoutMs;
    }

    /**
     * @return the options as a text, for the log
     */
    public String describe() {
        return "hosts=" + String.join(",", hosts) + " indexPattern=" + indexPattern + " indexDisambiguation="
                + disambiguation.option() + " includeMeta=" + includeMeta + " autoCreate=" + autoCreate
                + " decimalHandling=" + decimalHandling.option() + " bulkSize=" + bulkSize;
    }
}
