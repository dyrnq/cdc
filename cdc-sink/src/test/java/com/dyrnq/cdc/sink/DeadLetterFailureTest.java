package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.sink.testing.FakeMqProvider;
import com.dyrnq.cdc.sink.testing.FakeSinkProvider;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * Tests of the dead letter that cannot be written.
 *
 * <p>The dead letter is the last copy of a change that the sink drops: when it cannot be written,
 * the change must not be dropped either. The batch waits instead, so that the offset is not
 * committed and the change is not lost.
 */
class DeadLetterFailureTest {

    /**
     * The time the tests wait for the sink to do something (milliseconds).
     */
    private static final long TIMEOUT_MS = 10_000L;

    /**
     * The fakes are shared by the tests of the module: the state does not leave this class.
     */
    @AfterEach
    void resetTheFakes() {
        FakeSinkProvider.reset();
        FakeMqProvider.reset();
    }

    /**
     * @param key the key of the change
     * @return a message that carries the change
     */
    private static MqMessage message(String key) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.TS, "1700000000000");
        String body = "{\"op\":0,\"row\":{\"id\":" + key + ",\"__cdc_f_ts\":1700000000000}}";
        return new MqMessage("flink.demo.t_order", key, body.getBytes(StandardCharsets.UTF_8), headers);
    }

    /**
     * @return the batch of the tests: three changes, the second one cannot be landed
     */
    private static List<MqMessage> batch() {
        List<MqMessage> batch = new ArrayList<>();
        batch.add(message("1"));
        batch.add(message("2"));
        batch.add(message("3"));
        return batch;
    }

    /**
     * Creates a path that cannot be a directory: a file is in the way of the dead letter, so that
     * every write to it fails.
     *
     * @param dir the directory of the test
     * @return the path of the file
     * @throws Exception when the file cannot be created
     */
    private static Path blocked(Path dir) throws Exception {
        Path file = dir.resolve("not-a-directory");
        Files.writeString(file, "the dead letter cannot be written here", StandardCharsets.UTF_8);
        return file;
    }

    /**
     * Starts a sink that consumes the batch of the tests.
     *
     * @param policy the policy of the changes that cannot be landed
     * @param dir    the path of the dead letter
     * @return the sink
     */
    private static SinkService service(String policy, Path dir) {
        SinkConfig config = new SinkConfig();
        config.mq.type = FakeMqProvider.TYPE;
        config.mq.groupId = "cdc-sink-test";
        config.mq.topics = List.of("flink.demo.t_order");
        config.sink.type = FakeSinkProvider.TYPE;
        config.landingPolicy = policy;
        config.deadLetterDir = dir.toString();
        config.retryBackoffMs = 10L;
        config.progressLogIntervalMs = 0L;
        SinkService service = new SinkService();
        service.setConfig(config);
        return service;
    }

    /**
     * Waits for a condition.
     *
     * @param condition the condition
     * @throws InterruptedException when the wait is interrupted
     */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
    }

    /**
     * Reads a counter of the status of the sink.
     *
     * @param service the sink
     * @param name    the name of the counter
     * @return the value of the counter
     */
    private static long counter(SinkService service, String name) {
        Object counters = service.status().get("counters");
        assertTrue(counters instanceof Map, "the status has no counters: " + counters);
        Object value = ((Map<?, ?>) counters).get(name);
        return value instanceof Number n ? n.longValue() : -1L;
    }

    @Test
    @DisplayName("a poison message that cannot be written to the dead letter blocks the batch")
    void aPoisonMessageThatCannotBeWrittenBlocksTheBatch(@TempDir Path dir) throws Exception {
        SinkConfig config = new SinkConfig();
        config.poisonPolicy = "skip";
        config.deadLetterDir = blocked(dir).toString();
        DeadLetter deadLetter = new DeadLetter(config.deadLetterDir);
        MessageDecoder decoder = new MessageDecoder(config, deadLetter);

        PoisonMessageException e =
                assertThrows(PoisonMessageException.class, () -> decoder.decode(List.of(message("this is not json"))));

        assertTrue(e.getMessage().contains("the dead letter cannot be written"), e.getMessage());
        assertEquals(0, decoder.poisoned(), "the message was counted as skipped although it was not written");
        assertEquals(1L, deadLetter.failures(), "the failure of the dead letter was not counted");
    }

    @Test
    @DisplayName("a change that cannot be written to the dead letter is not dropped")
    void aChangeThatCannotBeWrittenIsNotDropped(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        FakeSinkProvider.failsOn("2");
        // the landing of the tests is shared by the tests: the one of this test is the one that
        // is created when the sink starts
        FakeSinkProvider.FakeWriter before = FakeSinkProvider.writer();
        SinkService service = service("skip", blocked(dir));
        try {
            service.startConsuming();

            // the dead letter cannot be written: the failure is counted
            await(() -> counter(service, "deadLetterFailures") > 0);
            // and the batch is retried in place: the change is not dropped
            await(() -> FakeSinkProvider.writer() != null
                    && FakeSinkProvider.writer() != before
                    && FakeSinkProvider.writer().calls() >= 2);

            assertTrue(
                    FakeSinkProvider.writer() != null
                            && FakeSinkProvider.writer() != before
                            && FakeSinkProvider.writer().calls() >= 2,
                    "the batch was not retried: " + FakeSinkProvider.writer());
            assertEquals(
                    0,
                    FakeMqProvider.consumer().commits(),
                    "the offset was committed although the change was not written to the dead letter");
            assertEquals(0L, counter(service, "skipped"), "the change was counted as skipped");
        } finally {
            service.stop();
        }
    }
}
