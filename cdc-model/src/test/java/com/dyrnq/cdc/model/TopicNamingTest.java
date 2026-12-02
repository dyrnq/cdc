package com.dyrnq.cdc.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/**
 * The topic naming rule is part of the wire contract: it must not change.
 */
class TopicNamingTest {

    @Test
    void prodTopicHasNoEnvSegment() {
        assertEquals("flink.demo.t_order", TopicNaming.topic(Env.PROD, "demo", "t_order"));
        assertEquals("flink.demo.t_order", TopicNaming.topicOf("PROD", "demo", "t_order"));
        assertEquals("flink.demo.t_order", TopicNaming.topicOf("prod", "demo", "t_order"));
    }

    @Test
    void nonProdTopicCarriesLowercaseEnv() {
        assertEquals("flink.test.demo.t_order", TopicNaming.topic(Env.TEST, "demo", "t_order"));
        assertEquals("flink.test.demo.t_order", TopicNaming.topicOf("TEST", "demo", "t_order"));
    }

    @Test
    void unknownEnvFallsBackToProd() {
        assertEquals("flink.demo.t_order", TopicNaming.topicOf("staging", "demo", "t_order"));
        assertEquals("flink.demo.t_order", TopicNaming.topicOf(null, "demo", "t_order"));
        assertEquals("flink.demo.t_order", TopicNaming.topicOf("", "demo", "t_order"));
    }

    @Test
    void opTypeCodesMatchTheContract() {
        assertEquals(0, OpType.INSERT.code());
        assertEquals(1, OpType.UPDATE_BEFORE.code());
        assertEquals(2, OpType.UPDATE_AFTER.code());
        assertEquals(3, OpType.DELETE.code());
        assertEquals(4, OpType.DDL.code());
    }

    @Test
    void updateBeforeIsNotProduced() {
        assertEquals(false, OpType.UPDATE_BEFORE.isProduced());
        assertEquals(true, OpType.UPDATE_AFTER.isProduced());
    }
}
