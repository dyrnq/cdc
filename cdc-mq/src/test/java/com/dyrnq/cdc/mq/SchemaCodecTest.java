package com.dyrnq.cdc.mq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * The schema header: it carries the types of the columns and the primary key, the piece of
 * metadata the body cannot carry.
 */
class SchemaCodecTest {

    private final SchemaCodec codec = new SchemaCodec();

    @Test
    void encodesTheColumnsAndThePrimaryKey() {
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                        new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
                List.of("id"));

        String json = codec.encode(schema);

        assertNotNull(json);
        assertTrue(json.contains("\"name\":\"id\",\"type\":\"BIGINT\""), json);
        assertTrue(json.contains("\"nullable\":false"), json);
        assertTrue(json.contains("\"primaryKey\":true"), json);
        assertTrue(json.contains("\"precision\":10,\"scale\":2"), json);
        assertTrue(json.contains("\"fsp\":3"), json);
        assertTrue(json.contains("\"primaryKeys\":[\"id\"]"), json);
    }

    @Test
    void decodesBackToTheSameSchema() {
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, true),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
                List.of("id"));

        TableSchemaInfo back = codec.decode(codec.encode(schema));

        assertNotNull(back);
        assertEquals(2, back.columns().size());
        assertEquals("id", back.columns().get(0).name());
        assertEquals(ColumnSchema.BIGINT, back.columns().get(0).type());
        assertTrue(back.columns().get(0).primaryKey());
        assertTrue(back.columns().get(0).unsigned());
        assertFalse(back.columns().get(0).nullable());
        assertEquals(64, back.columns().get(1).length());
        assertEquals(List.of("id"), back.primaryKeys());
    }

    @Test
    void aMissingOrBrokenHeaderIsNoSchema() {
        assertNull(codec.decode(null));
        assertNull(codec.decode(""));
        assertNull(codec.decode("not json"));
        assertNull(codec.encode(null));
        assertNull(codec.encode(TableSchemaInfo.empty()));
    }

    @Test
    void theRecordCarriesTheSchemaInTheHeader() throws Exception {
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.setRow(new java.util.LinkedHashMap<>(java.util.Map.of("id", 1)));
        record.setSchema(schema);

        MqMessage message = new JsonCodec().encode(record, Env.PROD);

        assertNotNull(message.header(CdcHeaders.SCHEMA));
        assertTrue(
                message.header(CdcHeaders.SCHEMA).contains("\"type\":\"BIGINT\""), message.header(CdcHeaders.SCHEMA));
    }

    @Test
    void aDdlRecordCarriesNoSchema() throws Exception {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.DDL);
        record.setDdl("ALTER TABLE t_order ADD COLUMN extra VARCHAR(32)");
        record.setSchema(new TableSchemaInfo(
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id")));

        MqMessage message = new JsonCodec().encode(record, Env.PROD);

        assertNull(message.header(CdcHeaders.SCHEMA));
    }
}
