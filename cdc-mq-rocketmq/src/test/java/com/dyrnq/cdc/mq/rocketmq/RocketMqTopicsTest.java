package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of {@link RocketMqTopics}, the mapping between the CDC topic names and the RocketMQ
 * ones.
 */
class RocketMqTopicsTest {

    @Test
    @DisplayName("The dots of a topic name are replaced by the separator")
    void physical() {
        assertEquals("flink-demo-t_order", RocketMqTopics.physical("flink.demo.t_order", "-"));
        assertEquals("flink-demo-ddl", RocketMqTopics.physical("flink.demo.ddl", "-"));
        assertEquals("flink_demo_t_order", RocketMqTopics.physical("flink.demo.t_order", "_"));
        // the default separator
        assertEquals("flink-demo-t_order", RocketMqTopics.physical("flink.demo.t_order", null));
    }

    @Test
    @DisplayName("The name of a topic of the broker is mapped back to the CDC one")
    void logical() {
        assertEquals("flink.demo.t_order", RocketMqTopics.logical("flink-demo-t_order", "-"));
        assertEquals("flink.demo.ddl", RocketMqTopics.logical("flink-demo-ddl", "-"));
        // The mapping is lossy: a separator inside the name of a table is turned into a dot as well
        assertEquals("flink.demo.t.order", RocketMqTopics.logical("flink-demo-t-order", "-"));
    }

    @Test
    @DisplayName("The topics of the broker are matched against the pattern of the CDC topic space")
    void matches() {
        assertTrue(RocketMqTopics.matches("^flink\\..*", "flink-demo-t_order", "-"));
        assertTrue(RocketMqTopics.matches("^flink\\..*", "flink-demo-ddl", "-"));
        assertFalse(RocketMqTopics.matches("^flink\\..*", "TBW102", "-"));
        assertFalse(RocketMqTopics.matches("^flink\\..*", "other-topic", "-"));
        // an empty pattern matches everything
        assertTrue(RocketMqTopics.matches("", "other-topic", "-"));
        // A pattern that names the table matches a topic whose table holds the separator as
        // well: the pattern is translated into the naming of the broker
        assertTrue(RocketMqTopics.matches("^flink\\.mydb\\.t-order$", "flink-mydb-t-order", "-"));
        assertTrue(RocketMqTopics.matches("^flink\\.mydb\\.t_order$", "flink-mydb-t_order", "-"));
        assertFalse(RocketMqTopics.matches("^flink\\.other\\..*", "flink-mydb-t_order", "-"));
    }

    @Test
    @DisplayName("The names RocketMQ accepts do not contain a dot")
    void theNameIsAcceptedByTheBroker() {
        String physical = RocketMqTopics.physical("flink.demo.t_order", "-");
        assertTrue(physical.matches("[%|a-zA-Z0-9_-]+"), "the topic name of the broker must be accepted: " + physical);
    }
}
