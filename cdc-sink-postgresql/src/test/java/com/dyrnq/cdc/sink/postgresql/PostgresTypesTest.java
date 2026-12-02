package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the mapping of the types of MySQL to the types of PostgreSQL.
 */
class PostgresTypesTest {

    @Test
    @DisplayName("the integers are mapped")
    void theIntegers() {
        assertEquals("SMALLINT", PostgresTypes.of("tinyint"));
        assertEquals("SMALLINT", PostgresTypes.of("smallint"));
        assertEquals("INTEGER", PostgresTypes.of("int(11)"));
        assertEquals("INTEGER", PostgresTypes.of("mediumint"));
        assertEquals("BIGINT", PostgresTypes.of("bigint(20)"));
        assertEquals("SMALLINT", PostgresTypes.of("year"));
    }

    @Test
    @DisplayName("a boolean is a TINYINT(1)")
    void aBoolean() {
        assertEquals("BOOLEAN", PostgresTypes.of("tinyint(1)"));
    }

    @Test
    @DisplayName("an unsigned integer does not fit into a signed one")
    void anUnsignedInteger() {
        assertEquals("NUMERIC(20,0)", PostgresTypes.of("bigint(20) unsigned"));
        assertEquals("NUMERIC(10,0)", PostgresTypes.of("int(10) unsigned"));
        assertEquals("NUMERIC(8,0)", PostgresTypes.of("mediumint(8) unsigned"));
        assertEquals("NUMERIC(5,0)", PostgresTypes.of("smallint(5) unsigned"));
        // an unsigned TINYINT holds 255: a SMALLINT is enough
        assertEquals("SMALLINT", PostgresTypes.of("tinyint(3) unsigned"));
    }

    @Test
    @DisplayName("the decimals keep their precision")
    void theDecimals() {
        assertEquals("NUMERIC(10,2)", PostgresTypes.of("decimal(10,2)"));
        assertEquals("NUMERIC(10,0)", PostgresTypes.of("decimal"));
    }

    @Test
    @DisplayName("the texts keep their length")
    void theTexts() {
        assertEquals("CHAR(10)", PostgresTypes.of("char(10)"));
        assertEquals("VARCHAR(64)", PostgresTypes.of("varchar(64)"));
        assertEquals("VARCHAR(255)", PostgresTypes.of("varchar"));
        assertEquals("TEXT", PostgresTypes.of("text"));
        assertEquals("TEXT", PostgresTypes.of("longtext"));
        assertEquals("TEXT", PostgresTypes.of("enum('a','b')"));
        assertEquals("TEXT", PostgresTypes.of("set('a','b')"));
    }

    @Test
    @DisplayName("the binary values are bytea")
    void theBinaryValues() {
        assertEquals("BYTEA", PostgresTypes.of("blob"));
        assertEquals("BYTEA", PostgresTypes.of("varbinary(16)"));
        assertEquals("BYTEA", PostgresTypes.of("bit(8)"));
    }

    @Test
    @DisplayName("a JSON document is a JSONB")
    void aJsonDocument() {
        assertEquals("JSONB", PostgresTypes.of("json"));
    }

    @Test
    @DisplayName("the temporal types keep their fractional seconds")
    void theTemporalTypes() {
        assertEquals("DATE", PostgresTypes.of("date"));
        assertEquals("TIMESTAMP", PostgresTypes.of("datetime"));
        assertEquals("TIMESTAMP(3)", PostgresTypes.of("datetime(3)"));
        assertEquals("TIMESTAMP(6)", PostgresTypes.of("timestamp(6)"));
        assertEquals("TIME", PostgresTypes.of("time"));
        assertEquals("TIME(6)", PostgresTypes.of("time(6)"));
    }

    @Test
    @DisplayName("an unknown type is a text")
    void anUnknownType() {
        assertEquals("TEXT", PostgresTypes.of("geometry"));
        assertEquals("TEXT", PostgresTypes.of(""));
    }
}
