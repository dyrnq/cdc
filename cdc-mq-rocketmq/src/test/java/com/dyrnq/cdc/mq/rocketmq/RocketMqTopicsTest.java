package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of {@link RocketMqTopics}, the mapping between the CDC topic names and the RocketMQ
 * ones.
 *
 * <p>The mapping has to be injective: two tables of the source must never end up on the same
 * physical topic, or the changes of a table the sink did not subscribe to are landed as well.
 */
class RocketMqTopicsTest {

    /**
     * The CDC topic names that are easy to confuse: their names hold the separator or a dot, so
     * the plain replacement of the dots would put them on the same physical topic.
     */
    private static final List<String> CDC_TOPICS = List.of(
            "flink.demo.t_order",
            "flink.demo.t-order",
            "flink.demo.t.order",
            "flink.demo-t.order",
            "flink.demo.t_order.extra",
            "flink.demo.my order",
            "flink.demo.50%",
            "flink.demo.a_b",
            "flink.demo.ddl",
            "flink.test.demo.t_order");

    @Test
    @DisplayName("The dots of a topic name are replaced by the separator")
    void physical() {
        assertEquals("flink-demo-t_order", RocketMqTopics.physical("flink.demo.t_order", "-"));
        assertEquals("flink-demo-ddl", RocketMqTopics.physical("flink.demo.ddl", "-"));
        // the default separator
        assertEquals("flink-demo-t_order", RocketMqTopics.physical("flink.demo.t_order", null));
    }

    @Test
    @DisplayName("The separator inside a name is escaped, so that it is not taken for a dot")
    void theSeparatorInsideANameIsEscaped() {
        assertEquals("flink-demo-t%Sorder", RocketMqTopics.physical("flink.demo.t-order", "-"));
        // a character the broker does not accept is escaped as well
        assertEquals("flink-demo-my%20order", RocketMqTopics.physical("flink.demo.my order", "-"));
        assertEquals("flink-demo-50%25", RocketMqTopics.physical("flink.demo.50%", "-"));
        // the separator is the one that is configured: with an underscore, the underscore of the
        // table is the one that has to be escaped
        assertEquals("flink_demo_t%Sorder", RocketMqTopics.physical("flink.demo.t_order", "_"));
        assertEquals("flink_demo_t-order", RocketMqTopics.physical("flink.demo.t-order", "_"));
    }

    @Test
    @DisplayName("Two tables of the source do not share a physical topic")
    void twoTablesDoNotShareAPhysicalTopic() {
        String first = RocketMqTopics.physical("flink.demo.t-order", "-");
        String second = RocketMqTopics.physical("flink.demo-t.order", "-");

        assertNotEquals(first, second, "the two tables must not end up on the same topic");
        // the plain replacement of the dots would have put them on the same topic
        assertEquals("flink-demo-t-order", first.replace("%S", "-"));
        assertEquals("flink-demo-t-order", second.replace("%S", "-"));
    }

    @Test
    @DisplayName("Every CDC topic has its own physical topic")
    void theMappingIsInjective() {
        Set<String> physical = new HashSet<>();
        for (String cdcTopic : CDC_TOPICS) {
            assertTrue(
                    physical.add(RocketMqTopics.physical(cdcTopic, "-")),
                    "the topic " + cdcTopic + " is not alone on its physical topic");
        }
    }

    @Test
    @DisplayName("The physical topic is mapped back to the CDC one")
    void theMappingIsReversible() {
        for (String cdcTopic : CDC_TOPICS) {
            String physical = RocketMqTopics.physical(cdcTopic, "-");
            assertEquals(
                    cdcTopic,
                    RocketMqTopics.logical(physical, "-"),
                    "the topic " + cdcTopic + " is not mapped back exactly");
        }
    }

    @Test
    @DisplayName("The name of a topic of the broker is mapped back to the CDC one")
    void logical() {
        assertEquals("flink.demo.t_order", RocketMqTopics.logical("flink-demo-t_order", "-"));
        assertEquals("flink.demo.ddl", RocketMqTopics.logical("flink-demo-ddl", "-"));
        assertEquals("flink.demo.t-order", RocketMqTopics.logical("flink-demo-t%Sorder", "-"));
        assertEquals("flink.demo.my order", RocketMqTopics.logical("flink-demo-my%20order", "-"));
        // The mapping of a name that was written by an older version is the one it always was:
        // the separator simply becomes a dot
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
        // A pattern that names the table matches its topic
        assertTrue(RocketMqTopics.matches("^flink\\.mydb\\.t_order$", "flink-mydb-t_order", "-"));
        assertTrue(RocketMqTopics.matches("^flink\\.mydb\\.t-order$", "flink-mydb-t%Sorder", "-"));
        assertFalse(RocketMqTopics.matches("^flink\\.other\\..*", "flink-mydb-t_order", "-"));
        // The pattern of a table does not match the topic of another table that used to share
        // its physical name
        assertFalse(RocketMqTopics.matches("^flink\\.mydb\\.t-order$", "flink-mydb-t-order", "-"));
    }

    @Test
    @DisplayName("The names RocketMQ accepts do not contain a dot")
    void theNameIsAcceptedByTheBroker() {
        for (String cdcTopic : CDC_TOPICS) {
            String physical = RocketMqTopics.physical(cdcTopic, "-");
            assertTrue(
                    physical.matches("[%|a-zA-Z0-9_-]+"), "the topic name of the broker must be accepted: " + physical);
        }
    }

    @Test
    @DisplayName("A separator the broker does not accept is refused")
    void anInvalidSeparatorIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> RocketMqTopics.physical("flink.demo.t_order", "."));
        assertThrows(IllegalArgumentException.class, () -> RocketMqTopics.physical("flink.demo.t_order", "%"));
        assertThrows(IllegalArgumentException.class, () -> RocketMqTopics.separator("a b"));
    }
}
