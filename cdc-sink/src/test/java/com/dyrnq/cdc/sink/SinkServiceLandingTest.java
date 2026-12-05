package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.sink.testing.FakeMqProvider;
import com.dyrnq.cdc.sink.testing.FakeSinkProvider;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * Tests of the landing of the sink: what happens to a change that cannot be landed.
 *
 * <p>The queue and the landing are the fakes of the tests (they are registered with the Java SPI
 * in the resources of the tests), so that the sink can be started without a broker and without a
 * destination.
 */
class SinkServiceLandingTest {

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
     * Starts a sink that consumes the batch of the tests.
     *
     * @param policy the policy of the changes that cannot be landed
     * @param dir    the directory of the dead letter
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
     * @param dir the directory of the dead letter
     * @return the names of the files of the dead letter
     * @throws Exception when the directory cannot be read
     */
    private static List<String> deadLetters(Path dir) throws Exception {
        if (!Files.exists(dir)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(dir)) {
            List<String> names = new ArrayList<>();
            files.forEach(f -> names.add(f.getFileName().toString()));
            return names;
        }
    }

    @Test
    @DisplayName("a change that cannot be landed waits for an operator when the policy is block")
    void theBatchWaitsWhenThePolicyIsBlock(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        FakeSinkProvider.failsOn("2");
        SinkService service = service("block", dir);
        try {
            service.startConsuming();

            // the batch is retried in place: the landing is called again and again
            await(() -> FakeSinkProvider.writer() != null
                    && FakeSinkProvider.writer().calls() >= 3);

            assertTrue(
                    FakeSinkProvider.writer().calls() >= 3,
                    "the batch was not retried: " + FakeSinkProvider.writer().calls() + " calls");
            assertEquals(
                    0,
                    FakeMqProvider.consumer().commits(),
                    "the offset was committed although the batch was not landed");
            assertTrue(deadLetters(dir).isEmpty(), "a change was written to the dead letter although it waits");
            assertEquals(0L, counter(service, "skipped"), "a change was counted as skipped");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("a change that cannot be landed goes to the dead letter when the policy is skip")
    void theChangeGoesToTheDeadLetterWhenThePolicyIsSkip(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        FakeSinkProvider.failsOn("2");
        SinkService service = service("skip", dir);
        try {
            service.startConsuming();

            await(() -> FakeMqProvider.consumer() != null
                    && FakeMqProvider.consumer().commits() > 0);

            // the offset moved on past the change that could not be landed
            assertEquals(1, FakeMqProvider.consumer().commits(), "the offset was not committed");
            // the change that fits was landed, the one that does not was not
            List<String> landed = FakeSinkProvider.writer().landed();
            assertTrue(landed.contains("1"), "the first change was not landed: " + landed);
            assertTrue(landed.contains("3"), "the last change was not landed: " + landed);
            assertFalse(landed.contains("2"), "the change that cannot be landed was written: " + landed);
            // the change is in the dead letter, so that it is not lost
            List<String> files = deadLetters(dir);
            assertEquals(1, files.size(), "the dead letter holds " + files.size() + " files");
            String content = Files.readString(dir.resolve(files.get(0)), StandardCharsets.UTF_8);
            assertTrue(content.contains("\"kind\" : \"record\""), "the dead letter is not a change: " + content);
            assertTrue(content.contains("\"key\" : \"2\""), "the dead letter carries the wrong change: " + content);
            assertTrue(content.contains("too long"), "the dead letter does not tell the reason: " + content);
            // and it is counted
            assertEquals(1L, counter(service, "skipped"), "the change was not counted as skipped");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("an unknown policy waits for an operator, like the policy block")
    void anUnknownPolicyBlocks(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        FakeSinkProvider.failsOn("2");
        SinkService service = service("nonsense", dir);
        try {
            service.startConsuming();

            await(() -> FakeSinkProvider.writer() != null
                    && FakeSinkProvider.writer().calls() >= 3);

            assertEquals(
                    0,
                    FakeMqProvider.consumer().commits(),
                    "the offset was committed although the batch was not landed");
        } finally {
            service.stop();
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
}
