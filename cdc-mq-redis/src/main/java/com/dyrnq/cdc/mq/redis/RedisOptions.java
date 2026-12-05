package com.dyrnq.cdc.mq.redis;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the Redis Streams implementation.
 *
 * <p>They are read from the options namespace of the application
 * ({@code cdc.capture.mq.options.*} / {@code cdc.sink.mq.options.*}), the keys are the ones
 * below:
 * <ul>
 *     <li>{@code host} — the address of the Redis (default {@code 127.0.0.1})</li>
 *     <li>{@code port} — the port of the Redis (default {@code 6379})</li>
 *     <li>{@code auth} — the password of the {@code AUTH} command (default: none)</li>
 *     <li>{@code username} — the name of the ACL user (default: none)</li>
 *     <li>{@code database} — the database index (default {@code 0})</li>
 *     <li>{@code timeout-ms} — the timeout of a command (default {@code 5000})</li>
 *     <li>{@code key-prefix} — the prefix of the stream keys (default: none, the topic is the
 *         key itself); it isolates the deployments that share one Redis</li>
 *     <li>{@code consumer-name} — the name of the consumer inside the group (default
 *         {@code <group>:<host>:<pid>})</li>
 *     <li>{@code auto-offset-reset} — {@code earliest} (default) or {@code latest}: the id the
 *         consumer group starts at</li>
 *     <li>{@code max-poll-records} — the entries of a single read (default {@code 500})</li>
 *     <li>{@code claim-min-idle-ms} — how long an entry has to be unacknowledged before it is
 *         claimed from a consumer that died (default {@code 30000})</li>
 *     <li>{@code maxlen} — the maximum length of a stream, the oldest entries are dropped
 *         (default {@code 0}: the stream is not trimmed); the entries that a consumer group has
 *         not read yet are kept</li>
 *     <li>{@code maxlen-age-seconds} — how long an entry is kept in a stream, the entries that
 *         are older are dropped (default {@code 0}: they are kept for ever; Redis 6.2 or
 *         newer); the entries that a consumer group has not read yet are kept</li>
 *     <li>{@code registry-ttl-seconds} — how long a topic stays in the registry of the topics
 *         after its last message (default {@code 604800}, a week; {@code 0} keeps it forever)</li>
 *     <li>{@code tls} — the connection is encrypted (default {@code false})</li>
 *     <li>{@code tls-ca-file} — the PEM file of the certificate of the authority that signed the
 *         certificate of the server (default: the truststore of the JVM)</li>
 *     <li>{@code tls-cert-file} / {@code tls-key-file} — the PEM files of the certificate of the
 *         client and of its private key, for a mutual TLS (default: none)</li>
 *     <li>{@code tls-verify-hostname} — the name of the host has to match the certificate of the
 *         server (default {@code true})</li>
 * </ul>
 */
public class RedisOptions {

    /**
     * The default address of the Redis.
     */
    public static final String DEFAULT_HOST = "127.0.0.1";

    /**
     * The default port of the Redis.
     */
    public static final int DEFAULT_PORT = 6379;

    /**
     * The name of the sorted set that holds the topics that have been published.
     *
     * <p>Redis has no topic registry: the sorted set is what the producer writes the topic into
     * and what the consumer reads the topics of a subscription pattern from. The score of a topic
     * is the time of its last message, so that the topics that are not published any more can be
     * cleaned up.
     */
    public static final String TOPIC_REGISTRY = "cdc:topics";

    /**
     * The default maximum length of a stream.
     *
     * <p>Zero: the streams are <b>not</b> trimmed. A stream that is not trimmed grows until Redis
     * runs out of memory, so a deployment that cannot afford it has to set a bound. The bound is
     * a dangerous one though: the entries that a consumer group has not read yet are kept, so a
     * sink that is further behind holds the stream above its cap — the producer says so instead
     * of dropping the messages it had not consumed yet.
     */
    public static final long DEFAULT_MAX_LEN = 0L;

    /**
     * The default time a topic stays in the registry after its last message (seconds).
     */
    public static final long DEFAULT_REGISTRY_TTL_SECONDS = 604_800L;

    private final SpiOptions options;

    /**
     * @param options the raw options of the implementation
     */
    public RedisOptions(SpiOptions options) {
        this.options = options == null ? SpiOptions.of(null) : options;
    }

    /**
     * @return the address of the Redis
     */
    public String host() {
        return options.getAny(DEFAULT_HOST, "host");
    }

    /**
     * @return the port of the Redis
     */
    public int port() {
        return options.getInt("port", DEFAULT_PORT);
    }

    /**
     * @return the password of the {@code AUTH} command, empty when there is none
     */
    public String auth() {
        return options.getAny("", "auth", "auth-password");
    }

    /**
     * @return the name of the ACL user, empty when there is none
     */
    public String username() {
        return options.getAny("", "username");
    }

    /**
     * @return the database index
     */
    public int database() {
        return options.getInt("database", 0);
    }

    /**
     * @return the timeout of a command (milliseconds)
     */
    public int timeoutMs() {
        return options.getInt("timeout-ms", 5000);
    }

    /**
     * @return the prefix of the stream keys, empty when there is none
     */
    public String keyPrefix() {
        return options.getAny("", "key-prefix", "keyPrefix");
    }

    /**
     * The name of the consumer inside the group.
     *
     * @param groupId the consumer group
     * @return the name of the consumer
     */
    public String consumerName(String groupId) {
        String configured = options.getAny("", "consumer-name", "consumerName");
        if (!configured.isBlank()) {
            return configured;
        }
        // The name has to be unique per process: the pending entries of a consumer that died
        // belong to it, and they are only handed over to another consumer by a claim.
        String group = groupId == null || groupId.isBlank() ? "cdc-sink" : groupId;
        String host;
        try {
            host = java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown";
        }
        return group + ":" + host + ":" + ProcessHandle.current().pid();
    }

    /**
     * @return the initial position strategy ({@code earliest} or {@code latest})
     */
    public String autoOffsetReset() {
        return options.getAny("earliest", "auto-offset-reset", "autoOffsetReset");
    }

    /**
     * @return the entries of a single read
     */
    public int maxPollRecords() {
        return options.getInt("max-poll-records", 500);
    }

    /**
     * @return how long an entry has to be unacknowledged before it is claimed (milliseconds)
     *
     *     <p>An entry that is still pending belongs to the consumer that took it. When it has
     *     been waiting for longer than this time, another consumer claims it, so that the
     *     messages of a consumer that died are not stuck in the pending list for ever. The time
     *     has to be larger than the time the landing of a batch takes: a consumer that is busy
     *     landing its batch holds entries that are waiting, and they are taken over when the
     *     threshold is too small (the same change is then landed twice, the semantics are
     *     at-least-once).
     */
    public long claimMinIdleMs() {
        return options.getLong("claim-min-idle-ms", 30_000L);
    }

    /**
     * @return the maximum length of a stream, 0 when the stream is not trimmed
     *
     *     <p>The trimming never drops an entry that a consumer group has not read yet: the bound
     *     of the trimming is the oldest entry that a group has not consumed (the pending ones and
     *     the ones that were never delivered). A sink that is far behind therefore holds the
     *     stream above its cap, and the producer says so — the messages of a sink that is
     *     catching up are not lost without a trace.
     */
    public long maxLen() {
        return options.getLong("maxlen", DEFAULT_MAX_LEN);
    }

    /**
     * @return how long an entry is kept in a stream (seconds), 0 when the entries are kept for
     *     ever
     *
     *     <p>The trimming by age drops the entries that are older than the window, and only the
     *     ones that every consumer group has read: the bound of the trimming is the oldest entry
     *     that a group has not consumed, so a sink that is catching up does not lose the messages
     *     it had not consumed yet. It needs Redis 6.2 or newer (the {@code MINID} of
     *     {@code XTRIM}); an older server answers with an error, which is logged and ignored.
     */
    public long maxLenAgeSeconds() {
        return options.getLong("maxlen-age-seconds", 0L);
    }

    /**
     * @return how long a topic stays in the registry after its last message (milliseconds), 0 when
     *     it stays forever
     */
    public long registryTtlMs() {
        long seconds = options.getLong("registry-ttl-seconds", DEFAULT_REGISTRY_TTL_SECONDS);
        return seconds <= 0 ? 0L : seconds * 1000L;
    }

    /**
     * @return whether the connection is encrypted
     */
    public boolean tls() {
        return options.getBoolean("tls", false);
    }

    /**
     * @return the PEM file of the certificate of the authority, empty when the truststore of the
     *     JVM is used
     */
    public String tlsCaFile() {
        return options.getAny("", "tls-ca-file", "tlsCaFile");
    }

    /**
     * @return the PEM file of the certificate of the client, empty when there is none
     */
    public String tlsCertFile() {
        return options.getAny("", "tls-cert-file", "tlsCertFile");
    }

    /**
     * @return the PEM file of the private key of the client, empty when there is none
     */
    public String tlsKeyFile() {
        return options.getAny("", "tls-key-file", "tlsKeyFile");
    }

    /**
     * @return whether the name of the host has to match the certificate of the server
     */
    public boolean tlsVerifyHostname() {
        return options.getBoolean("tls-verify-hostname", true);
    }

    /**
     * The key of the stream that holds the messages of a topic.
     *
     * @param topic the CDC topic
     * @return the key of the stream
     */
    public String streamKey(String topic) {
        return keyPrefix() + topic;
    }

    /**
     * The CDC topic a stream belongs to.
     *
     * @param streamKey the key of the stream
     * @return the CDC topic
     */
    public String topicOf(String streamKey) {
        String prefix = keyPrefix();
        if (!prefix.isEmpty() && streamKey.startsWith(prefix)) {
            return streamKey.substring(prefix.length());
        }
        return streamKey;
    }

    /**
     * @return the key of the sorted set that holds the published topics
     */
    public String registryKey() {
        return keyPrefix() + TOPIC_REGISTRY;
    }
}
