package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorContext;
import com.dyrnq.cdc.spi.ha.LeaderElectorFactory;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqFactory;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreFactory;

/**
 * Unit tests of the discovery of the SPI implementations.
 *
 * <p>They check that the implementations of the capture are found with the Java SPI (the service
 * files of {@code META-INF/services}) and that an implementation can be created through the
 * factory.
 */
class SpiDiscoveryTest {

    private static OffsetStoreContext storeContext(Map<String, String> options) {
        return new OffsetStoreContext(
                "spi-test:3306",
                "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true",
                "root",
                "root",
                SpiOptions.of(options));
    }

    @Test
    @DisplayName("the offset stores of the classpath are discovered")
    void offsetStoresAreDiscovered() {
        assertTrue(
                OffsetStoreFactory.types().contains("file"),
                "the file offset store was not discovered: " + OffsetStoreFactory.types());
        assertTrue(
                OffsetStoreFactory.types().contains("jdbc"),
                "the jdbc offset store was not discovered: " + OffsetStoreFactory.types());
        assertTrue(
                OffsetStoreFactory.types().contains("zookeeper"),
                "the zookeeper offset store was not discovered: " + OffsetStoreFactory.types());
        assertTrue(
                OffsetStoreFactory.types().contains("redis"),
                "the redis offset store was not discovered: " + OffsetStoreFactory.types());
    }

    @Test
    @DisplayName("the leader electors of the classpath are discovered")
    void leaderElectorsAreDiscovered() {
        assertTrue(
                LeaderElectorFactory.types().contains("jdbc"),
                "the jdbc leader election was not discovered: " + LeaderElectorFactory.types());
        assertTrue(
                LeaderElectorFactory.types().contains("zookeeper"),
                "the zookeeper leader election was not discovered: " + LeaderElectorFactory.types());
        assertTrue(
                LeaderElectorFactory.types().contains("redis"),
                "the redis leader election was not discovered: " + LeaderElectorFactory.types());
    }

    @Test
    @DisplayName("the offset store of a type is created through the SPI")
    void createsTheOffsetStore() {
        OffsetStore store = OffsetStoreFactory.create("file", storeContext(Map.of("path", "./target/spi-test.json")));
        assertEquals("file", store.type());
        // a local file is not shared: the HA mode cannot use it
        assertFalse(store.shared());
    }

    @Test
    @DisplayName("the options of the implementation are handed over")
    void handsOverTheOptions() {
        OffsetStore store = OffsetStoreFactory.create("jdbc", storeContext(Map.of("schema", "cdc_test")));
        assertEquals("jdbc", store.type());
        // the table of the source MySQL is shared by all the replicas
        assertTrue(store.shared());
    }

    @Test
    @DisplayName("the leader election of a type is created through the SPI")
    void createsTheLeaderElector() {
        LeaderElectorContext context = new LeaderElectorContext(
                "spi-test:3306",
                "spi-test-lock",
                "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true",
                "root",
                "root",
                SpiOptions.of(null));
        LeaderElector elector = LeaderElectorFactory.create("jdbc", context);
        assertEquals("jdbc", elector.type());
        assertFalse(elector.isLeader());
    }

    @Test
    @DisplayName("an unknown type is rejected with the list of the known ones")
    void unknownTypeIsRejected() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> OffsetStoreFactory.create("nope", storeContext(null)));
        assertTrue(e.getMessage().contains("nope"), e.getMessage());
        assertTrue(e.getMessage().contains("file"), e.getMessage());
    }

    @Test
    @DisplayName("the message queues of the classpath are discovered")
    void messageQueuesAreDiscovered() {
        assertTrue(MqFactory.types().contains("redis"), "the Redis MQ was not discovered: " + MqFactory.types());
        assertTrue(MqFactory.types().contains("kafka"), "the Kafka MQ was not discovered: " + MqFactory.types());
        assertTrue(MqFactory.types().contains("rocketmq"), "the RocketMQ MQ was not discovered: " + MqFactory.types());
    }

    @Test
    @DisplayName("the producer of a type is created through the SPI")
    void createsTheProducer() {
        MqContext context = new MqContext(
                "redis", Env.PROD, "", java.util.List.of(), "", SpiOptions.of(Map.of("key-prefix", "spi-test:")));
        MqProducer producer = MqFactory.createProducer("redis", context);
        assertNotNull(producer);
        try {
            producer.close();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    @DisplayName("an unknown message queue is rejected with the list of the known ones")
    void unknownMessageQueueIsRejected() {
        MqContext context = new MqContext("nope", Env.PROD, "", java.util.List.of(), "", SpiOptions.of(null));
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> MqFactory.createProducer("nope", context));
        assertTrue(e.getMessage().contains("nope"), e.getMessage());
        assertTrue(e.getMessage().contains("the known ones are"), e.getMessage());
        assertTrue(e.getMessage().contains("redis"), e.getMessage());
    }

    @Test
    @DisplayName("a message queue that is not configured is rejected with the guidance that tells what to set")
    void aMissingMessageQueueIsRejected() {
        MqContext context = new MqContext("", Env.PROD, "", java.util.List.of(), "", SpiOptions.of(null));
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> MqFactory.createProducer("", context, CaptureConfig.Mq.TYPE_KEY));
        String message = e.getMessage();
        // the key that is empty
        assertTrue(message.contains("cdc.capture.mq.type"), message);
        // the file in which the key is set
        assertTrue(message.contains("conf/app.yml"), message);
        // the snippet of the file
        assertTrue(message.contains("cdc:\n  capture:\n    mq:\n      type: "), message);
        // the command line
        assertTrue(message.contains("--cdc.capture.mq.type="), message);
        // the types that the classpath holds
        assertTrue(message.contains("redis"), message);
        assertTrue(message.contains("kafka"), message);
        // the two sides of the pipeline must agree
        assertTrue(message.contains("the same queue"), message);
        assertTrue(message.contains("the same broker"), message);
        assertTrue(message.contains("cdc.capture.mq.env"), message);
        assertTrue(message.contains("cdc.sink.mq.env"), message);
        // the add-ons are in the lib/ directory of the distribution: the guidance does not tell the
        // operator to put them there, it tells the operator to name the type
        assertFalse(message.contains("has to be put into the lib/"), message);
    }

    @Test
    @DisplayName(
            "a message queue that is not configured is rejected with the hint of the add-on jar when the classpath holds none")
    void aMissingMessageQueueWithoutImplementationIsRejected() {
        MqContext context = new MqContext("", Env.PROD, "", java.util.List.of(), "", SpiOptions.of(null));
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> MqFactory.createProducer("", context));
        String message = e.getMessage();
        // the keys of the two applications are named, the caller does not know which one holds it
        assertTrue(message.contains("cdc.capture.mq.type"), message);
        assertTrue(message.contains("cdc.sink.mq.type"), message);
        assertTrue(message.contains("--cdc.capture.mq.type="), message);
    }
}
