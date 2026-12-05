package com.dyrnq.cdc.sink.testing;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * A landing of the tests: it writes the changes and it fails for good on the one whose key the
 * test names.
 *
 * <p>It is registered with the Java SPI in the resources of the tests, so that the sink can be
 * started without a destination.
 */
public class FakeSinkProvider implements SinkProvider {

    /**
     * The type of the implementation in the configuration.
     */
    public static final String TYPE = "fake-sink";

    /**
     * The key of the change that cannot be landed, {@code null} when every change lands.
     */
    private static volatile String brokenKey;

    /**
     * The number of the creations of the landing that fail before it comes up.
     */
    private static volatile int failingCreations;

    /**
     * The message of the wrong configuration of the landing, {@code null} when the configuration
     * is right.
     */
    private static volatile String wrongConfiguration;

    /**
     * The message of the wrong configuration that is only found when the landing is created,
     * {@code null} when there is none.
     */
    private static volatile String wrongConfigurationAtCreation;

    /**
     * Makes the landing fail to come up the first times.
     *
     * @param count the number of the creations that fail
     */
    public static void failsFirstCreations(int count) {
        failingCreations = count;
    }

    /**
     * Resets the state of the fake.
     *
     * <p>The fakes are shared by the tests of the module: a test that leaves a failure behind
     * would break the test that runs after it.
     */
    public static void reset() {
        brokenKey = null;
        failingCreations = 0;
        wrongConfiguration = null;
        wrongConfigurationAtCreation = null;
    }

    /**
     * Makes the options of the landing wrong: the check of the options refuses them.
     *
     * @param message the message of the error, {@code null} when the options are right
     */
    public static void wrongConfiguration(String message) {
        wrongConfiguration = message;
    }

    /**
     * Makes the creation of the landing fail because its configuration is wrong.
     *
     * @param message the message of the error, {@code null} when the configuration is right
     */
    public static void wrongConfigurationAtCreation(String message) {
        wrongConfigurationAtCreation = message;
    }

    /**
     * The landing of the last creation; the test reads what it wrote.
     */
    private static volatile FakeWriter last;

    /**
     * Names the change that cannot be landed.
     *
     * @param key the key of the change, {@code null} when every change lands
     */
    public static void failsOn(String key) {
        brokenKey = key;
    }

    /**
     * @return the landing of the last creation, {@code null} when the sink was not started
     */
    public static FakeWriter writer() {
        return last;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public SinkWriter createWriter(SinkContext context) {
        if (wrongConfigurationAtCreation != null) {
            // the configuration of the landing is wrong: it will never come up
            throw new IllegalArgumentException(wrongConfigurationAtCreation);
        }
        if (failingCreations > 0) {
            // the destination cannot be reached: the landing does not come up
            failingCreations--;
            throw new IllegalStateException("the destination cannot be reached (the test)");
        }
        FakeWriter writer = new FakeWriter(context, brokenKey);
        last = writer;
        return writer;
    }

    @Override
    public void validate(SinkContext context) {
        if (wrongConfiguration != null) {
            throw new IllegalArgumentException(wrongConfiguration);
        }
    }

    /**
     * The landing of the tests.
     */
    public static class FakeWriter implements SinkWriter {

        /**
         * The key of the change that cannot be landed.
         */
        private final String brokenKey;

        /**
         * The report of the changes that were skipped.
         */
        private final SkippedRecordHandler skipped;

        /**
         * The changes that were landed.
         */
        private final List<SinkRecord> landed = new ArrayList<>();

        /**
         * The number of the calls of the landing.
         */
        private final AtomicInteger calls = new AtomicInteger();

        FakeWriter(SinkContext context, String brokenKey) {
            this.brokenKey = brokenKey;
            this.skipped = context.skipped();
        }

        /**
         * @return the keys of the changes that were landed
         */
        public List<String> landed() {
            List<String> keys = new ArrayList<>();
            for (SinkRecord record : landed) {
                keys.add(record.key());
            }
            return keys;
        }

        /**
         * @return the number of the calls of the landing
         */
        public int calls() {
            return calls.get();
        }

        /**
         * @return the report of the changes that were skipped, {@code null} when there is none
         */
        public SkippedRecordHandler skipped() {
            return skipped;
        }

        @Override
        public void write(List<SinkRecord> records) {
            calls.incrementAndGet();
            for (SinkRecord record : records) {
                if (brokenKey != null && brokenKey.equals(record.key())) {
                    // the change does not fit the destination: it will never land
                    throw new NonRetryableException(
                            record, "the change cannot be landed: the value is too long for the column");
                }
                landed.add(record);
            }
        }

        @Override
        public void flush() {
            // the landing of the tests writes synchronously
        }

        @Override
        public void close() {
            // nothing to release
        }
    }
}
