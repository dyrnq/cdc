package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.sink.log.LogSinkWriter;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqFactory;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkFactory;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * Tests of the landing contract of the sink.
 *
 * <p>They cover the discovery of the implementation with the Java SPI, the creation of the writer
 * through the factory and the format of the lines the built-in {@code log} landing writes (the
 * end-to-end test parses them).
 */
class SinkSpiTest {

    /**
     * @param options the options of the implementation
     * @return the context of the landing
     */
    private static SinkContext context(Map<String, String> options) {
        return new SinkContext("log", "cdc-sink", List.of(), "^flink\\..*", SpiOptions.of(options));
    }

    /**
     * @return a row, in a deterministic order
     */
    private static Map<String, Object> row() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 42);
        row.put("order_no", "A001");
        return row;
    }

    /**
     * An action that is allowed to fail.
     */
    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }

    /**
     * Runs an action and collects the lines the landing wrote to the log.
     *
     * @param action the action
     * @return the lines
     */
    private static List<String> capture(Action action) {
        Logger logger = Logger.getLogger(LogSinkWriter.class.getName());
        List<String> lines = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        boolean parent = logger.getUseParentHandlers();
        logger.setUseParentHandlers(false);
        logger.addHandler(handler);
        try {
            action.run();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        } finally {
            logger.removeHandler(handler);
            logger.setUseParentHandlers(parent);
        }
        return lines;
    }

    @Test
    @DisplayName("the log landing is discovered with the Java SPI")
    void theLogSinkIsDiscovered() {
        assertTrue(SinkFactory.types().contains("log"), "the log landing was not discovered: " + SinkFactory.types());
    }

    @Test
    @DisplayName("an unknown landing is rejected with the list of the known ones")
    void unknownTypeIsRejected() {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> SinkFactory.createWriter("nope", context(Map.of())));
        assertTrue(e.getMessage().contains("nope"), e.getMessage());
        assertTrue(e.getMessage().contains("log"), e.getMessage());
    }

    @Test
    @DisplayName("the writer is created through the SPI")
    void createsTheWriter() {
        SinkWriter writer = SinkFactory.createWriter("log", context(Map.of()));
        assertTrue(writer instanceof LogSinkWriter, "the writer is not the built-in one: " + writer);
    }

    @Test
    @DisplayName("the options of the landing are checked before the writer is created")
    void theOptionsAreChecked() {
        // the log landing has no option that can be wrong
        SinkFactory.validate("log", context(Map.of()));
        // an unknown landing is refused, with the list of the known ones
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> SinkFactory.validate("nope", context(Map.of())));
        assertTrue(e.getMessage().contains("nope"), e.getMessage());
    }

    @Test
    @DisplayName("the change is written in the expected format")
    void theChangeIsWrittenInTheExpectedFormat() throws Exception {
        SinkWriter writer = SinkFactory.createWriter("log", context(Map.of()));
        SinkRecord record =
                new SinkRecord("flink.demo.t_order", "42", OpType.INSERT, "demo", "t_order", "", 1700000000000L, row());

        List<String> lines = capture(() -> writer.write(List.of(record)));

        assertEquals(1, lines.size(), "the landing wrote " + lines.size() + " lines");
        assertEquals(
                "[SINK] topic=flink.demo.t_order op=insert db=demo table=t_order key=42 ts=1700000000000"
                        + " row={\"id\":42,\"order_no\":\"A001\"}",
                lines.get(0));
    }

    @Test
    @DisplayName("the DDL is written with its statement")
    void theDdlIsWrittenWithItsStatement() throws Exception {
        SinkWriter writer = SinkFactory.createWriter("log", context(Map.of()));
        SinkRecord record = new SinkRecord(
                "flink.demo.ddl",
                null,
                OpType.DDL,
                "demo",
                "",
                "CREATE TABLE t_order (id INT)",
                1700000000001L,
                Map.of());

        List<String> lines = capture(() -> writer.write(List.of(record)));

        assertEquals(1, lines.size(), "the landing wrote " + lines.size() + " lines");
        assertEquals(
                "[SINK] topic=flink.demo.ddl op=ddl db=demo table= key=null ts=1700000000001"
                        + " ddl=CREATE TABLE t_order (id INT) row={}",
                lines.get(0));
    }

    @Test
    @DisplayName("the options of the implementation are handed over")
    void theOptionsAreHandedOver() throws Exception {
        SinkWriter writer = SinkFactory.createWriter("log", context(Map.of("log-payload", "false")));
        SinkRecord record =
                new SinkRecord("flink.demo.t_order", "42", OpType.INSERT, "demo", "t_order", "", 1700000000000L, row());

        List<String> lines = capture(() -> writer.write(List.of(record)));

        assertEquals(1, lines.size(), "the landing wrote " + lines.size() + " lines");
        assertFalse(lines.get(0).contains(" row="), "the row was written although the option is off: " + lines.get(0));
        assertTrue(lines.get(0).endsWith("ts=1700000000000"), "the line is truncated: " + lines.get(0));
    }

    @Test
    @DisplayName("a message queue that is not configured is rejected with the guidance that tells what to set")
    void aMissingMessageQueueIsRejected() {
        MqContext context = new MqContext("", Env.PROD, "cdc-sink", List.of(), "^flink\\..*", SpiOptions.of(null));
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> MqFactory.createConsumer("", context, SinkConfig.Mq.TYPE_KEY));
        String message = e.getMessage();
        // the key that is empty
        assertTrue(message.contains("cdc.sink.mq.type"), message);
        // the file in which the key is set
        assertTrue(message.contains("conf/app.yml"), message);
        // the snippet of the file
        assertTrue(message.contains("cdc:\n  sink:\n    mq:\n      type: "), message);
        // the command line
        assertTrue(message.contains("--cdc.sink.mq.type="), message);
        // the types that the classpath holds
        assertTrue(message.contains("redis"), message);
        // the two sides of the pipeline must agree
        assertTrue(message.contains("the same queue"), message);
        assertTrue(message.contains("the same broker"), message);
    }
}
