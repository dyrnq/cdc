package com.dyrnq.cdc.sink.es;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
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

    private final List<String> hosts;

    private final String username;

    private final String password;

    private final String indexPattern;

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

    private EsSinkOptions(
            List<String> hosts,
            String username,
            String password,
            String indexPattern,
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
     * The name of the index of a table.
     *
     * <p>The name of an index cannot hold an upper case letter, so it is put in lower case, and
     * the characters that Elasticsearch does not accept are replaced by an underscore.
     *
     * @param database the database of the source
     * @param table    the table of the source
     * @return the name of the index
     */
    public String indexOf(String database, String table) {
        String name = indexPattern.replace("{db}", database == null ? "" : database);
        name = name.replace("{table}", table == null ? "" : table);
        return sanitize(name);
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
        return "hosts=" + String.join(",", hosts) + " indexPattern=" + indexPattern + " includeMeta=" + includeMeta
                + " autoCreate=" + autoCreate + " decimalHandling=" + decimalHandling.option() + " bulkSize="
                + bulkSize;
    }
}
