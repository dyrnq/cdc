package com.dyrnq.cdc.ha.zookeeper;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the ZooKeeper implementations.
 *
 * <p>They are read from the free form option namespaces of the capture
 * ({@code cdc.capture.offset-options.*} and {@code cdc.capture.ha.options.*}), so the same keys
 * mean the same thing in both implementations:
 *
 * <table>
 *     <caption>The options</caption>
 *     <tr><th>key</th><th>default</th><th>meaning</th></tr>
 *     <tr><td>{@code connect}</td><td>{@code 127.0.0.1:2181}</td>
 *         <td>the connection string of the ensemble, comma separated for more than one server</td></tr>
 *     <tr><td>{@code session-timeout-ms}</td><td>{@code 10000}</td>
 *         <td>how long a session survives without a heartbeat; it bounds the failover of the
 *             election: the ephemeral node of a crashed leader disappears when its session
 *             expires</td></tr>
 *     <tr><td>{@code connection-timeout-ms}</td><td>{@code 5000}</td>
 *         <td>how long an operation waits for the connection</td></tr>
 *     <tr><td>{@code retry-base-ms}</td><td>{@code 1000}</td>
 *         <td>the base of the exponential backoff between two attempts</td></tr>
 *     <tr><td>{@code retry-max-attempts}</td><td>{@code 5}</td>
 *         <td>how many times an operation is retried before it fails</td></tr>
 *     <tr><td>{@code username}</td><td>empty</td>
 *         <td>the name of the user of the digest authentication; it has to be set together with
 *             {@code auth}</td></tr>
 *     <tr><td>{@code auth}</td><td>empty</td>
 *         <td>the password of the user; the credential of the digest authentication is
 *             {@code username:auth}</td></tr>
 *     <tr><td>{@code acl}</td><td>derived</td>
 *         <td>the ACL of the nodes of the backend, e.g. {@code auth:cdc:cdrwa}; when it is not
 *             set, the ACL is derived from the credential (the user of the credential gets all the
 *             permissions), and without a credential the nodes are open to everyone</td></tr>
 *     <tr><td>{@code tls}</td><td>{@code false}</td>
 *         <td>whether the connection to the ensemble is encrypted</td></tr>
 *     <tr><td>{@code tls-ca-file}</td><td>the truststore of the JVM</td>
 *         <td>the PEM file of the certificate of the authority</td></tr>
 *     <tr><td>{@code tls-cert-file}</td><td>empty</td>
 *         <td>the PEM file of the certificate of the client, for a mutual TLS</td></tr>
 *     <tr><td>{@code tls-key-file}</td><td>empty</td>
 *         <td>the PEM file of the private key of the client (PKCS#8), for a mutual TLS</td></tr>
 *     <tr><td>{@code tls-verify-hostname}</td><td>{@code true}</td>
 *         <td>whether the name of the host has to match the certificate of the server</td></tr>
 * </table>
 *
 * <p>The session timeout is negotiated with the server: the server clamps it into
 * {@code [2 * tickTime, 20 * tickTime]}, so a value outside of that range is silently adjusted.
 *
 * <p><b>The security of the connection</b>: the digest authentication of ZooKeeper is proved to the
 * server, which turns the credential into the identity of the client. The provider of the digest
 * scheme is built into ZooKeeper since 3.5 and it is enabled by default; an older ensemble needs
 * {@code authProvider.1=org.apache.zookeeper.server.auth.DigestAuthenticationProvider} in its
 * {@code zoo.cfg}. Without it the server cannot bind the nodes to an identity and refuses to
 * create them: the backend reports the failure instead of leaving the nodes open to everyone.
 */
public final class ZkOptions {

    /**
     * The default connection string.
     */
    public static final String DEFAULT_CONNECT = "127.0.0.1:2181";

    /**
     * The default session timeout (ms).
     */
    public static final int DEFAULT_SESSION_TIMEOUT_MS = 10_000;

    /**
     * The default connection timeout (ms).
     */
    public static final int DEFAULT_CONNECTION_TIMEOUT_MS = 5_000;

    /**
     * The default base of the exponential backoff (ms).
     */
    public static final int DEFAULT_RETRY_BASE_MS = 1_000;

    /**
     * The default number of retries of an operation.
     */
    public static final int DEFAULT_RETRY_MAX_ATTEMPTS = 5;

    private final String connect;

    private final int sessionTimeoutMs;

    private final int connectionTimeoutMs;

    private final int retryBaseMs;

    private final int retryMaxAttempts;

    private final String username;

    private final String auth;

    private final String acl;

    private final boolean tls;

    private final String tlsCaFile;

    private final String tlsCertFile;

    private final String tlsKeyFile;

    private final boolean tlsVerifyHostname;

    private ZkOptions(
            String connect,
            int sessionTimeoutMs,
            int connectionTimeoutMs,
            int retryBaseMs,
            int retryMaxAttempts,
            String username,
            String auth,
            String acl,
            boolean tls,
            String tlsCaFile,
            String tlsCertFile,
            String tlsKeyFile,
            boolean tlsVerifyHostname) {
        this.connect = connect;
        this.sessionTimeoutMs = sessionTimeoutMs;
        this.connectionTimeoutMs = connectionTimeoutMs;
        this.retryBaseMs = retryBaseMs;
        this.retryMaxAttempts = retryMaxAttempts;
        this.username = username;
        this.auth = auth;
        this.acl = acl;
        this.tls = tls;
        this.tlsCaFile = tlsCaFile;
        this.tlsCertFile = tlsCertFile;
        this.tlsKeyFile = tlsKeyFile;
        this.tlsVerifyHostname = tlsVerifyHostname;
    }

    /**
     * Reads the options of an implementation.
     *
     * @param options the options of the implementation; {@code null} means "all defaults"
     * @return the options
     * @throws IllegalArgumentException when an option is not usable
     */
    public static ZkOptions from(SpiOptions options) {
        SpiOptions o = options == null ? SpiOptions.of(null) : options;
        String connect = o.get("connect", DEFAULT_CONNECT);
        if (connect == null || connect.isBlank()) {
            connect = DEFAULT_CONNECT;
        }
        int sessionTimeout = positive(o.getInt("session-timeout-ms", DEFAULT_SESSION_TIMEOUT_MS), "session-timeout-ms");
        int connectionTimeout =
                positive(o.getInt("connection-timeout-ms", DEFAULT_CONNECTION_TIMEOUT_MS), "connection-timeout-ms");
        int retryBase = positive(o.getInt("retry-base-ms", DEFAULT_RETRY_BASE_MS), "retry-base-ms");
        int retryAttempts = positive(o.getInt("retry-max-attempts", DEFAULT_RETRY_MAX_ATTEMPTS), "retry-max-attempts");
        String username = trimmed(o.get("username", ""));
        String auth = trimmed(o.get("auth", ""));
        if (username.isEmpty() != auth.isEmpty()) {
            throw new IllegalArgumentException("The options 'username' and 'auth' of the ZooKeeper backend have to be "
                    + "set together: the credential of the digest authentication is 'username:auth', and a "
                    + "half-configured credential would leave the nodes of the backend open to everyone");
        }
        String acl = trimmed(o.get("acl", ""));
        boolean tls = o.getBoolean("tls", false);
        String tlsCaFile = trimmed(o.get("tls-ca-file", ""));
        String tlsCertFile = trimmed(o.get("tls-cert-file", ""));
        String tlsKeyFile = trimmed(o.get("tls-key-file", ""));
        if (tlsCertFile.isEmpty() != tlsKeyFile.isEmpty()) {
            throw new IllegalArgumentException("The options 'tls-cert-file' and 'tls-key-file' of the ZooKeeper "
                    + "backend have to be set together: the certificate of the client is useless without its "
                    + "private key");
        }
        boolean tlsVerifyHostname = o.getBoolean("tls-verify-hostname", true);
        return new ZkOptions(
                connect.trim(),
                sessionTimeout,
                connectionTimeout,
                retryBase,
                retryAttempts,
                username,
                auth,
                acl,
                tls,
                tlsCaFile,
                tlsCertFile,
                tlsKeyFile,
                tlsVerifyHostname);
    }

    /**
     * @return the connection string of the ensemble
     */
    public String connect() {
        return connect;
    }

    /**
     * @return the session timeout (ms)
     */
    public int sessionTimeoutMs() {
        return sessionTimeoutMs;
    }

    /**
     * @return the connection timeout (ms)
     */
    public int connectionTimeoutMs() {
        return connectionTimeoutMs;
    }

    /**
     * @return the base of the exponential backoff (ms)
     */
    public int retryBaseMs() {
        return retryBaseMs;
    }

    /**
     * @return the number of retries of an operation
     */
    public int retryMaxAttempts() {
        return retryMaxAttempts;
    }

    /**
     * @return the name of the user of the digest authentication (empty when there is none)
     */
    public String username() {
        return username;
    }

    /**
     * @return the password of the user of the digest authentication (empty when there is none)
     */
    public String auth() {
        return auth;
    }

    /**
     * @return the credential of the digest authentication ({@code username:password}), or
     *         {@code null} when no credential is configured
     */
    public String credential() {
        if (username == null || username.isEmpty()) {
            return null;
        }
        return username + ":" + auth;
    }

    /**
     * @return the ACL of the nodes of the backend, as it was configured (empty when it has to be
     *         derived from the credential)
     */
    public String acl() {
        return acl;
    }

    /**
     * @return whether the connection to the ensemble is encrypted
     */
    public boolean tls() {
        return tls;
    }

    /**
     * @return the PEM file of the certificate of the authority (empty for the truststore of the
     *         JVM)
     */
    public String tlsCaFile() {
        return tlsCaFile;
    }

    /**
     * @return the PEM file of the certificate of the client (empty when there is none)
     */
    public String tlsCertFile() {
        return tlsCertFile;
    }

    /**
     * @return the PEM file of the private key of the client (empty when there is none)
     */
    public String tlsKeyFile() {
        return tlsKeyFile;
    }

    /**
     * @return whether the name of the host has to match the certificate of the server
     */
    public boolean tlsVerifyHostname() {
        return tlsVerifyHostname;
    }

    private static int positive(int value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException("The option '" + key + "' must be positive, but it is " + value);
        }
        return value;
    }

    private static String trimmed(String value) {
        return value == null ? "" : value.trim();
    }

    @Override
    public String toString() {
        return "connect=" + connect + " sessionTimeoutMs=" + sessionTimeoutMs + " connectionTimeoutMs="
                + connectionTimeoutMs + " retryBaseMs=" + retryBaseMs + " retryMaxAttempts=" + retryMaxAttempts
                + " username=" + (username.isEmpty() ? "" : username) + " auth="
                + (auth.isEmpty() ? "" : "***") + " acl=" + (acl.isEmpty() ? "derived" : acl) + " tls=" + tls
                + " tlsVerifyHostname=" + tlsVerifyHostname;
    }
}
