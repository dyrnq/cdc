package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of the options of the Redis Streams implementation; they do not need a Redis.
 */
class RedisOptionsTest {

    @Test
    @DisplayName("the defaults point at the local Redis")
    void theDefaults() {
        RedisOptions options = new RedisOptions(SpiOptions.of(Map.of()));
        assertEquals("127.0.0.1", options.host());
        assertEquals(6379, options.port());
        assertEquals("", options.auth());
        assertEquals("", options.username());
        assertEquals(0, options.database());
        assertEquals(5000, options.timeoutMs());
        assertEquals("", options.keyPrefix());
        assertEquals("earliest", options.autoOffsetReset());
        assertEquals(500, options.maxPollRecords());
        assertEquals(30000L, options.claimMinIdleMs());
        // the streams are not trimmed by default: a bound that is set without knowing the lag of
        // the sink drops the entries that were not consumed yet
        assertEquals(0L, options.maxLen());
        // the entries are kept for ever by default
        assertEquals(0L, options.maxLenAgeSeconds());
        assertEquals(604800000L, options.registryTtlMs());
        assertEquals(false, options.tls());
        assertEquals(true, options.tlsVerifyHostname());
        assertEquals("", options.tlsCaFile());
    }

    @Test
    @DisplayName("the options are read from the namespace of the implementation")
    void theOptionsAreRead() {
        Map<String, String> values = new HashMap<>();
        values.put("host", "10.0.0.9");
        values.put("port", "6380");
        values.put("auth", "s3cret");
        values.put("username", "cdc");
        values.put("database", "3");
        values.put("timeout-ms", "1500");
        values.put("key-prefix", "e2e-42:");
        values.put("consumer-name", "sink-1");
        values.put("auto-offset-reset", "latest");
        values.put("max-poll-records", "10");
        values.put("claim-min-idle-ms", "1000");
        values.put("maxlen", "10000");
        values.put("maxlen-age-seconds", "86400");
        values.put("registry-ttl-seconds", "3600");
        values.put("tls", "true");
        values.put("tls-ca-file", "/etc/cdc/ca.pem");
        values.put("tls-cert-file", "/etc/cdc/client.pem");
        values.put("tls-key-file", "/etc/cdc/client.key");
        values.put("tls-verify-hostname", "false");

        RedisOptions options = new RedisOptions(SpiOptions.of(values));
        assertEquals("10.0.0.9", options.host());
        assertEquals(6380, options.port());
        assertEquals("s3cret", options.auth());
        assertEquals("cdc", options.username());
        assertEquals(3, options.database());
        assertEquals(1500, options.timeoutMs());
        assertEquals("e2e-42:", options.keyPrefix());
        assertEquals("sink-1", options.consumerName("cdc-sink"));
        assertEquals("latest", options.autoOffsetReset());
        assertEquals(10, options.maxPollRecords());
        assertEquals(1000L, options.claimMinIdleMs());
        assertEquals(10000L, options.maxLen());
        assertEquals(86400L, options.maxLenAgeSeconds());
        assertEquals(3600000L, options.registryTtlMs());
        assertEquals(true, options.tls());
        assertEquals("/etc/cdc/ca.pem", options.tlsCaFile());
        assertEquals("/etc/cdc/client.pem", options.tlsCertFile());
        assertEquals("/etc/cdc/client.key", options.tlsKeyFile());
        assertEquals(false, options.tlsVerifyHostname());
    }

    @Test
    @DisplayName("the stream key of a topic carries the prefix of the deployment")
    void theStreamKeyCarriesThePrefix() {
        RedisOptions options = new RedisOptions(SpiOptions.of(Map.of("key-prefix", "e2e-42:")));
        assertEquals("e2e-42:flink.demo.t_order", options.streamKey("flink.demo.t_order"));
        assertEquals("flink.demo.t_order", options.topicOf("e2e-42:flink.demo.t_order"));
        assertEquals("e2e-42:cdc:topics", options.registryKey());
    }

    @Test
    @DisplayName("without a prefix the topic is the key itself")
    void withoutAPrefixTheTopicIsTheKey() {
        RedisOptions options = new RedisOptions(SpiOptions.of(Map.of()));
        assertEquals("flink.demo.t_order", options.streamKey("flink.demo.t_order"));
        assertEquals("flink.demo.t_order", options.topicOf("flink.demo.t_order"));
        assertEquals("cdc:topics", options.registryKey());
    }

    @Test
    @DisplayName("the name of the consumer is unique per process")
    void theNameOfTheConsumerIsUniquePerProcess() {
        RedisOptions options = new RedisOptions(SpiOptions.of(Map.of()));
        String name = options.consumerName("cdc-sink");
        assertTrue(name.startsWith("cdc-sink:"), "the name does not carry the group: " + name);
        assertTrue(name.endsWith(":" + ProcessHandle.current().pid()), "the name does not carry the pid: " + name);
    }

    @Test
    @DisplayName("a port that is not a number is refused")
    void aPortThatIsNotANumberIsRefused() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new RedisOptions(SpiOptions.of(Map.of("port", "not-a-port"))).port());
    }

    @Test
    @DisplayName("the implementation is registered under the type redis")
    void theTypeOfTheImplementation() {
        assertEquals("redis", new RedisMqProvider().type());
    }
}
