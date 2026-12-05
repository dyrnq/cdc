package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.sink.jdbc.WriteColumn;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Tests of the rendering of the rows of a batch, one row at a time.
 *
 * <p>The driver of PostgreSQL reads the data of a {@code COPY} from a reader, a piece at a time:
 * the rows are rendered when they are asked for, so that the memory of the landing is the size of
 * one row and not the size of the whole batch.
 */
class CopyReaderTest {

    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("data", ColumnSchema.BLOB, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    private static WriteColumn column(String name) {
        ColumnSchema source = SCHEMA.columns().stream()
                .filter(c -> c.name().equals(name))
                .findFirst()
                .orElse(null);
        return new WriteColumn(name, source, source, false);
    }

    private static List<WriteColumn> columns() {
        return List.of(column("id"), column("name"), column("data"));
    }

    private static SinkRecord record(long id, String name, Object data) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("data", data);
        return new SinkRecord(
                "flink.demo.t_order",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_order",
                "",
                1700000000000L,
                row,
                SCHEMA);
    }

    private static String readAll(CopyReader reader) throws IOException {
        StringBuilder sb = new StringBuilder();
        char[] buffer = new char[64];
        int count;
        while ((count = reader.read(buffer, 0, buffer.length)) >= 0) {
            sb.append(buffer, 0, count);
        }
        return sb.toString();
    }

    @Test
    @DisplayName("the rows are given in the order of the batch")
    void theRowsAreGivenInTheOrderOfTheBatch() throws IOException {
        CopyReader reader = new CopyReader(columns(), List.of(record(1L, "first", null), record(2L, "second", null)));

        assertEquals("1\tfirst\t\\N\n2\tsecond\t\\N\n", readAll(reader));
    }

    @Test
    @DisplayName("the end of the batch is told")
    void theEndOfTheBatchIsTold() throws IOException {
        CopyReader reader = new CopyReader(columns(), List.of(record(1L, "first", null)));

        assertEquals("1\tfirst\t\\N\n", readAll(reader));
        assertEquals(-1, reader.read(new char[8], 0, 8), "the reader did not tell that the batch is over");
    }

    @Test
    @DisplayName("only the rows that are asked for are rendered")
    void onlyTheRowsThatAreAskedForAreRendered() throws IOException {
        CopyReader reader = new CopyReader(
                columns(), List.of(record(1L, "first", null), record(2L, "second", null), record(3L, "third", null)));

        char[] buffer = new char[64];
        int count = reader.read(buffer, 0, buffer.length);
        assertEquals("1\tfirst\t\\N\n", new String(buffer, 0, count));
        assertEquals(1, reader.rendered(), "the rows that were not asked for were rendered");

        readAll(reader);
        assertEquals(3, reader.rendered(), "the rows of the batch were not all rendered");
    }

    @Test
    @DisplayName("the rows are rendered when they are asked for")
    void theRowsAreRenderedWhenTheyAreAskedFor() throws IOException {
        // The second row does not fit: its value is not base64. The row is rendered when the
        // driver asks for it, so the first row is given before the failure shows up.
        CopyReader reader =
                new CopyReader(columns(), List.of(record(1L, "first", null), record(2L, "second", "not base64")));

        char[] buffer = new char[64];
        int count = reader.read(buffer, 0, buffer.length);
        assertEquals("1\tfirst\t\\N\n", new String(buffer, 0, count), "the first row was not given");

        IOException failure = assertThrows(IOException.class, () -> readAll(reader));
        assertTrue(failure.getMessage().contains("does not fit"), failure.getMessage());
    }
}
