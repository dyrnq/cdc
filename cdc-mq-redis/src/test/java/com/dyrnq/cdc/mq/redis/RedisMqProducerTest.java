package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The answers of the pipeline of the Redis Streams producer.
 *
 * <p>The client of Redis does not throw the error of a command of a pipeline: it catches it and
 * puts the exception into the list of the answers. A failed XADD is therefore invisible unless
 * the answers are looked at one by one - and a message that was not written must fail the batch,
 * because the offset of the capture is written right after the flush.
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
}
