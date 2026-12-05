package com.dyrnq.cdc.mq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.MessageBody;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * The body serialization must be byte-for-byte stable: it is the wire contract.
 */
class JsonCodecTest {

    private final JsonCodec codec = new JsonCodec();

    @Test
    void encodesBodyWithExactFieldOrder() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("order_no", "A001");
        row.put("amount", new BigDecimal("12345.6789"));
        row.put("qty", 3);
        row.put("note", null);

        MessageBody body = new MessageBody(OpType.UPDATE_AFTER.code(), row);
        String json = new String(codec.encode(body), StandardCharsets.UTF_8);

        assertEquals(
                "{\"op\":2,\"row\":{\"id\":1,\"order_no\":\"A001\",\"amount\":12345.6789,"
                        + "\"qty\":3,\"note\":null}}",
                json);
    }

    @Test
    void decimalNeverUsesScientificNotation() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("amount", new BigDecimal("100.00"));
        row.put("tiny", new BigDecimal("0.00000001"));

        String json = new String(codec.encode(new MessageBody((byte) 0, row)), StandardCharsets.UTF_8);

        assertTrue(json.contains("\"amount\":100.00"), json);
        assertTrue(json.contains("\"tiny\":0.00000001"), json);
        assertTrue(!json.contains("E+"), json);
    }

    @Test
    void nullColumnKeepsItsKey() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("a", null);
        row.put("b", "x");

        String json = new String(codec.encode(new MessageBody((byte) 0, row)), StandardCharsets.UTF_8);

        assertEquals("{\"op\":0,\"row\":{\"a\":null,\"b\":\"x\"}}", json);
    }

    @Test
    void decodesBodyBackToModel() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("amount", new BigDecimal("12345.6789"));
        byte[] bytes = codec.encode(new MessageBody(OpType.INSERT.code(), row));

        MessageBody back = codec.decode(bytes);

        assertEquals(OpType.INSERT.code(), back.getOp());
        assertEquals(1, back.getRow().get("id"));
        assertEquals(new BigDecimal("12345.6789"), back.getRow().get("amount"));
    }

    @Test
    void recordBecomesMessageWithHeadersAndTrailingTs() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("order_no", "A001");

        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.setRow(row);
        record.setKey("1");
        record.setOffset(new BinlogOffset("mysql-bin.000007", 45678L, "", 1700000000L));
        record.setTs(1700000000123L);

        MqMessage msg = codec.encode(record, Env.PROD);

        assertEquals("flink.demo.t_order", msg.getTopic());
        assertEquals("1", msg.getKey());
        assertEquals("demo", msg.header(CdcHeaders.DB));
        assertEquals("t_order", msg.header(CdcHeaders.TABLE));
        assertEquals("0", msg.header(CdcHeaders.OP));
        assertEquals("", msg.header(CdcHeaders.GTID));
        assertEquals("1700000000123", msg.header(CdcHeaders.TS));
        assertTrue(
                msg.header(CdcHeaders.OFFSET).contains("\"file\":\"mysql-bin.000007\""), msg.header(CdcHeaders.OFFSET));
        assertTrue(msg.header(CdcHeaders.OFFSET).contains("\"position\":45678"), msg.header(CdcHeaders.OFFSET));
        assertNull(msg.header(CdcHeaders.DDL));

        String json = new String(msg.getValue(), StandardCharsets.UTF_8);
        assertTrue(json.startsWith("{\"op\":0,\"row\":{\"id\":1,\"order_no\":\"A001\",\"__cdc_f_ts\":"), json);
        assertTrue(json.endsWith("}}"), json);
    }

    @Test
    void aColumnOfTheSourceNamedFtsKeepsItsValue() throws Exception {
        // The timestamp of the materialization has a technical name: it never takes the place
        // of a column of the source.
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("f_ts", 1700000000123L);

        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.setRow(row);
        record.setKey("1");

        MqMessage msg = codec.encode(record, Env.PROD);

        MessageBody body = codec.decode(msg.getValue());
        assertEquals(1700000000123L, body.getRow().get("f_ts"), "the value of the column of the source is gone");
        assertNotNull(body.getRow().get("__cdc_f_ts"), "the timestamp of the materialization is missing");
    }

    @Test
    void aColumnOfTheSourceNamedTheTechnicalNameKeepsItsValue() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("__cdc_f_ts", 1700000000123L);

        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.setRow(row);
        record.setKey("1");

        MqMessage msg = codec.encode(record, Env.PROD);

        MessageBody body = codec.decode(msg.getValue());
        assertEquals(1700000000123L, body.getRow().get("__cdc_f_ts"), "the value of the column of the source is gone");
    }

    @Test
    void ddlRecordCarriesDdlHeader() throws Exception {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.DDL);
        record.setDdl("ALTER TABLE t_order ADD COLUMN extra VARCHAR(32)");

        MqMessage msg = codec.encode(record, Env.TEST);

        assertEquals("flink.test.demo.t_order", msg.getTopic());
        assertEquals("ALTER TABLE t_order ADD COLUMN extra VARCHAR(32)", msg.header(CdcHeaders.DDL));
        assertEquals("4", msg.header(CdcHeaders.OP));
        assertNotNull(msg.getValue());
    }

    @Test
    void encodesTheImageBeforeTheChange() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 2);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1);

        MessageBody body = new MessageBody(OpType.UPDATE_AFTER.code(), row, before, "1");
        String json = new String(codec.encode(body), StandardCharsets.UTF_8);

        assertEquals("{\"op\":2,\"row\":{\"id\":2},\"before\":{\"id\":1},\"before_key\":\"1\"}", json);
    }

    @Test
    void aChangeWithoutAnImageBeforeItCarriesNoBeforeField() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 2);

        String json = new String(codec.encode(new MessageBody(OpType.INSERT.code(), row)), StandardCharsets.UTF_8);

        assertEquals("{\"op\":0,\"row\":{\"id\":2}}", json);
    }

    @Test
    void decodesTheImageBeforeTheChangeBackToModel() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 2);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1);
        before.put("name", "first");

        MessageBody body = new MessageBody(OpType.UPDATE_AFTER.code(), row, before, "1");

        MessageBody back = codec.decode(codec.encode(body));

        assertEquals(1, back.getBefore().get("id"));
        assertEquals("first", back.getBefore().get("name"));
        assertEquals("1", back.getBeforeKey());
    }

    @Test
    void anUpdateCarriesTheImageBeforeTheChangeInItsBody() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 2);
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1);

        CdcRecord record = new CdcRecord("demo", "t_order", OpType.UPDATE_AFTER);
        record.setRow(row);
        record.setKey("2");
        record.setBefore(before);
        record.setBeforeKey("1");

        MqMessage msg = codec.encode(record, Env.PROD);

        String json = new String(msg.getValue(), StandardCharsets.UTF_8);
        // the image before the change carries no __cdc_f_ts: it is the state of the row before the
        // change, not a row of its own
        assertTrue(json.contains("\"before\":{\"id\":1}"), json);
        assertTrue(json.contains("\"before_key\":\"1\""), json);
    }
}
