package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The answers of the pipeline of the Redis Streams producer.
 *
 * <p>The client of Redis does not throw the error of a command of a pipeline: it catches it and
 * puts the exception into the list of the answers. A failed XADD is therefore invisible unless
 * the answers are looked at one by one - and a message that was not written must fail the batch,
 * because the offset of the capture is written right after the flush.
 *
 * <p>A failure that a retry cannot fix (the credentials are refused, the key of the stream holds
 * another type) is told apart from the ordinary ones: the capture stops the delivery instead of
 * retrying the batch for ever.
 */
class RedisMqProducerTest {

    @Test
    @DisplayName("a failed XADD fails the batch, even when the other commands answer")
    void aFailedXaddFailsTheBatch() {
        // the first command of the pipeline fails, the second one answers
        List<Object> responses = List.of(
                new JedisDataException("WRONGTYPE Operation against a key holding the wrong kind of value"),
                new StreamEntryID(1700000000000L, 0));

        IllegalStateException e =
                assertThrows(IllegalStateException.class, () -> RedisMqProducer.checkWrites(2, responses));
        assertTrue(e.getMessage().contains("was not written"), e.getMessage());
        assertTrue(e.getMessage().contains("WRONGTYPE"), e.getMessage());
    }

    @Test
    @DisplayName("the failure names the message that was not written")
    void theFailureNamesTheMessageThatWasNotWritten() {
        List<Object> responses = List.of(
                new JedisDataException("WRONGTYPE Operation against a key holding the wrong kind of value"),
                new StreamEntryID(1700000000000L, 0));

        RedisWriteException e =
                assertThrows(RedisWriteException.class, () -> RedisMqProducer.checkWrites(2, responses));
        assertEquals(0, e.index(), "the failed message is not the first one of the batch");
        assertTrue(e.getMessage().contains("WRONGTYPE"), e.getMessage());
    }

    @Test
    @DisplayName("an answer that is not the id of an entry fails the batch")
    void anAnswerThatIsNotTheIdOfAnEntryFailsTheBatch() {
        IllegalStateException e =
                assertThrows(IllegalStateException.class, () -> RedisMqProducer.checkWrites(1, List.<Object>of(42L)));
        assertTrue(e.getMessage().contains("was not written"), e.getMessage());
    }

    @Test
    @DisplayName("a pipeline that answered less than the number of the messages fails the batch")
    void aPipelineThatAnsweredLessFailsTheBatch() {
        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> RedisMqProducer.checkWrites(2, List.of(new StreamEntryID(1700000000000L, 0))));
        assertTrue(e.getMessage().contains("was not written"), e.getMessage());
    }

    @Test
    @DisplayName("a batch that was written is accepted")
    void aBatchThatWasWrittenIsAccepted() {
        assertDoesNotThrow(() -> RedisMqProducer.checkWrites(
                2, List.of(new StreamEntryID(1700000000000L, 0), new StreamEntryID(1700000000000L, 1))));
    }

    @Test
    @DisplayName("a Redis that is not there is an ordinary failure")
    void aRedisThatIsNotThereIsAnOrdinaryFailure() {
        // a port where nothing listens: the connection is refused. The failure is not one that a
        // retry cannot fix, so the batch is retried like it always was.
        RedisOptions options = new RedisOptions(SpiOptions.of(Map.of("host", "127.0.0.1", "port", "1")));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic("flink.demo.t_order");
            message.setKey("42");
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);

            RuntimeException e = assertThrows(RuntimeException.class, producer::flush);
            assertTrue(
                    e instanceof IllegalStateException,
                    "the failure of a server that is not there is not the ordinary one: " + e);
            assertFalse(
                    e instanceof UndeliverableMessageException,
                    "a server that is not there was taken for a permanent failure: " + e.getMessage());
        }
    }
}
