package com.dyrnq.cdc.spi.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.OpType;

/**
 * Tests of the change that is handed over to a landing implementation.
 */
class SinkRecordTest {

    @Test
    @DisplayName("the summary names the topic, the change, the source and the key")
    void theSummaryDescribesTheChange() {
        SinkRecord record = new SinkRecord(
                "flink.demo.t_order", "42", OpType.UPDATE_AFTER, "demo", "t_order", "", 1700000000000L, Map.of());

        assertEquals(
                "topic=flink.demo.t_order op=update_after db=demo table=t_order key=42 ts=1700000000000",
                record.summary());
    }

    @Test
    @DisplayName("the summary of a DDL carries the statement")
    void theSummaryOfADdlCarriesTheStatement() {
        SinkRecord record = new SinkRecord(
                "flink.demo.ddl",
                null,
                OpType.DDL,
                "demo",
                "",
                "CREATE TABLE t_order (id INT)",
                1700000000001L,
                Map.of());

        String summary = record.summary();
        assertTrue(summary.contains(" op=ddl "), summary);
        assertTrue(summary.endsWith(" ddl=CREATE TABLE t_order (id INT)"), summary);
        assertTrue(record.isDdl(), "the change is not recognized as a DDL");
    }

    @Test
    @DisplayName("the name of the change does not depend on the locale")
    void theNameOfTheChangeDoesNotDependOnTheLocale() {
        Locale before = Locale.getDefault();
        try {
            // in a Turkish locale the lower case of "INSERT" is not "insert"
            Locale.setDefault(Locale.forLanguageTag("tr"));
            SinkRecord record =
                    new SinkRecord("flink.demo.t_order", "42", OpType.INSERT, "demo", "t_order", "", 1L, Map.of());
            assertTrue(record.summary().contains(" op=insert "), record.summary());
        } finally {
            Locale.setDefault(before);
        }
    }

    @Test
    @DisplayName("the row of a change cannot be modified by an implementation")
    void theRowCannotBeModified() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 42);
        SinkRecord record = new SinkRecord("flink.demo.t_order", "42", OpType.INSERT, "demo", "t_order", "", 1L, row);

        assertFalse(record.row().isEmpty(), "the row of the change is empty");
        try {
            record.row().put("id", 43);
            fail("the row of a change is modifiable");
        } catch (UnsupportedOperationException expected) {
            // the row of a change is read only
        }
    }
}
