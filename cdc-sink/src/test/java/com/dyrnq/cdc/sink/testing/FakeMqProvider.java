package com.dyrnq.cdc.sink.testing;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.MqProvider;

/**
 * A queue of the tests: it hands over the messages that the test prepared and it counts the
 * commits.
 *
 * <p>It is registered with the Java SPI in the resources of the tests, so that the sink can be
 * started without a broker.
 */
public class FakeMqProvider implements MqProvider {

    /**
     * The type of the implementation in the configuration.
     */
    public static final String TYPE = "fake-mq";

    /**
     * The messages the consumer hands over; the consumer gives them only once, so that a batch
     * that was landed is not landed again.
     */
    private static volatile List<MqMessage> messages = List.of();

    /**
     * The consumer of the last creation; the test reads its counters.
     */
    private static volatile FakeConsumer last;

    /**
     * Prepares the messages of the queue.
     *
     * @param batch the messages
     */
    public static void messages(List<MqMessage> batch) {
        messages = batch == null ? List.of() : List.copyOf(batch);
    }

    /**
     * Resets the state of the fake.
     *
     * <p>The fakes are shared by the tests of the module: a test that leaves messages behind
     * would break the test that runs after it.
     */
    public static void reset() {
        messages = List.of();
    }

    /**
     * @return the consumer of the last creation, {@code null} when the sink was not started
     */
    public static FakeConsumer consumer() {
        return last;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public MqProducer createProducer(MqContext context) {
        throw new UnsupportedOperationException("The queue of the tests has no producer");
    }

    @Override
    public MqConsumer createConsumer(MqContext context) {
        FakeConsumer consumer = new FakeConsumer(messages);
        last = consumer;
        return consumer;
    }

    /**
     * The consumer of the tests.
     */
    public static class FakeConsumer implements MqConsumer {

        /**
         * The messages that wait to be handed over.
         */
        private final List<MqMessage> pending;

        /**
         * The number of the polls.
         */
        private final AtomicInteger polls = new AtomicInteger();

        /**
         * The number of the commits: it tells whether the sink moved on past the batch.
         */
        private final AtomicInteger commits = new AtomicInteger();

        /**
         * The number of the maintenances of the subscription.
         */
        private final AtomicInteger maintains = new AtomicInteger();

        FakeConsumer(List<MqMessage> batch) {
            this.pending = new ArrayList<>(batch);
        }

        /**
         * @return the number of the polls
         */
        public int polls() {
            return polls.get();
        }

        /**
         * @return the number of the commits
         */
        public int commits() {
            return commits.get();
        }

        /**
         * @return the number of the maintenances of the subscription
         */
        public int maintains() {
            return maintains.get();
        }

        @Override
        public void subscribe(Collection<String> topics) {
            // the topics are not resolved by the queue of the tests
        }

        @Override
        public void subscribeByPattern(String pattern) {
            // the topics are not resolved by the queue of the tests
        }

        @Override
        public List<MqMessage> poll(Duration timeout) {
            polls.incrementAndGet();
            if (pending.isEmpty()) {
                return List.of();
            }
            List<MqMessage> batch = new ArrayList<>(pending);
            pending.clear();
            return batch;
        }

        @Override
        public void commit() {
            commits.incrementAndGet();
        }

        @Override
        public void maintain() {
            maintains.incrementAndGet();
        }

        @Override
        public void close() {
            // nothing to release
        }
    }
}
