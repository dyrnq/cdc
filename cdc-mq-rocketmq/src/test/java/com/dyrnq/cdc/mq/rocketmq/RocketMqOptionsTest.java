package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of {@link RocketMqOptions}: the defaults and the reading of the options namespace.
 */
class RocketMqOptionsTest {

    @Test
    @DisplayName("The defaults are used when the option is not set")
    void defaults() {
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of()));
        assertEquals("127.0.0.1:9876", options.namesrv());
        assertEquals("cdc-capture", options.producerGroup("cdc-capture"));
        assertEquals("-", options.topicSeparator());
        assertEquals("earliest", options.consumeFromWhere());
        assertEquals(1, options.consumeThreadMin());
        // one thread by default: the order of the changes of a row depends on it
        assertEquals(1, options.consumeThreadMax());
        assertEquals(32, options.pullBatchSize());
        assertEquals(16, options.maxReconsumeTimes());
        assertEquals("*", options.subExpression());
        assertEquals(600_000L, options.ackTimeoutMs());
        assertEquals(10_000, options.inboxCapacity());
    }

    @Test
    @DisplayName("The options of the namespace are read")
    void values() {
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of(
                "namesrv", "10.0.0.1:9876",
                "producer-group", "cdc-x",
                "topic-separator", "_",
                "consume-from-where", "latest",
                "consume-thread-max", "8",
                "pull-batch-size", "64",
                "ack-timeout-ms", "1000")));
        assertEquals("10.0.0.1:9876", options.namesrv());
        assertEquals("cdc-x", options.producerGroup("cdc-capture"));
        assertEquals("_", options.topicSeparator());
        assertEquals("latest", options.consumeFromWhere());
        assertEquals(8, options.consumeThreadMax());
        assertEquals(64, options.pullBatchSize());
        assertEquals(1000L, options.ackTimeoutMs());
    }

    @Test
    @DisplayName("The options that are not understood are ignored")
    void unknownOptionsAreIgnored() {
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of(
                "bootstrap-servers", "127.0.0.1:9092",
                "key-prefix", "e2e:")));
        assertEquals("127.0.0.1:9876", options.namesrv());
        assertEquals("-", options.topicSeparator());
    }

    @Test
    @DisplayName("A namespace of the configuration is read raw")
    void namespace() {
        java.util.Properties properties = new java.util.Properties();
        properties.setProperty("cdc.sink.mq.options.namesrv", "10.0.0.2:9876");
        properties.setProperty("cdc.sink.mq.options.ack-timeout-ms", "5000");
        properties.setProperty("cdc.sink.mq.type", "rocketmq");
        SpiOptions options = SpiOptions.namespace(properties, "cdc.sink.mq.options");
        RocketMqOptions rocket = new RocketMqOptions(options);
        assertEquals("10.0.0.2:9876", rocket.namesrv());
        assertEquals(5000L, rocket.ackTimeoutMs());
        assertFalse(options.has("type"));
        assertTrue(options.has("namesrv"));
    }

    @Test
    @DisplayName("The instance name carries the pid of the process")
    void theInstanceNameCarriesThePid() {
        // The broker kicks the client that shows up with the id of a client that is already
        // there: two replicas of the same job on one host would fight over that entry of the
        // registry of the broker without the pid.
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of()));
        String name = options.instanceName("cdc-capture");
        assertTrue(name.startsWith("cdc-capture-"), "the name does not carry the base: " + name);
        assertTrue(name.endsWith("-" + ProcessHandle.current().pid()), "the name does not carry the pid: " + name);
    }

    @Test
    @DisplayName("The TLS and the ACL of the broker are read")
    void theTlsAndTheAclAreRead() {
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of(
                "tls", "true",
                "acl-access-key", "AK",
                "acl-secret-key", "SK",
                "acl-hook-class", "com.example.MyHook")));
        assertTrue(options.tls());
        assertEquals("AK", options.aclAccessKey());
        assertEquals("SK", options.aclSecretKey());
        assertEquals("com.example.MyHook", options.aclHookClass());
    }

    @Test
    @DisplayName("The TLS and the ACL of the broker are off by default")
    void theTlsAndTheAclAreOffByDefault() {
        RocketMqOptions options = new RocketMqOptions(SpiOptions.of(Map.of()));
        assertFalse(options.tls());
        assertEquals("", options.aclAccessKey());
        assertEquals("", options.aclSecretKey());
        assertEquals("", options.aclHookClass());
    }
}
