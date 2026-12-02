package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Tests of the mapping of the type families of the source to the types of the destination.
 */
class TypeMapperTest {

    private final TypeMapper mysql = new MysqlTypeMapper();

    private final TypeMapper postgres = new PostgresTypeMapper();

    private final TypeMapper standard = new StandardTypeMapper();

    private static ColumnSchema column(String type) {
        return new ColumnSchema("c", type, 0, 0, 0, 0, true, false, false);
    }

    private static ColumnSchema sized(String type, int length) {
        return new ColumnSchema("c", type, length, 0, 0, 0, true, false, false);
    }

    private static ColumnSchema precise(String type, int precision, int scale) {
        return new ColumnSchema("c", type, 0, precision, scale, 0, true, false, false);
    }

    private static ColumnSchema temporal(String type, int fsp) {
        return new ColumnSchema("c", type, 0, 0, 0, fsp, true, false, false);
    }

    @Test
    @DisplayName("the integers keep their size")
    void theIntegers() {
        assertEquals("TINYINT", mysql.typeOf(column(ColumnSchema.TINYINT)));
        assertEquals("SMALLINT", mysql.typeOf(column(ColumnSchema.SMALLINT)));
        assertEquals("INT", mysql.typeOf(column(ColumnSchema.INT)));
        assertEquals("BIGINT", mysql.typeOf(column(ColumnSchema.BIGINT)));
        assertEquals("INTEGER", postgres.typeOf(column(ColumnSchema.INT)));
        assertEquals("BIGINT", postgres.typeOf(column(ColumnSchema.BIGINT)));
    }

    @Test
    @DisplayName("an unsigned BIGINT does not fit into a signed one")
    void theUnsignedBigInt() {
        ColumnSchema unsigned = new ColumnSchema("c", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, true);
        assertEquals("BIGINT UNSIGNED", mysql.typeOf(unsigned));
        assertEquals("NUMERIC(20,0)", postgres.typeOf(unsigned));
        assertEquals("DECIMAL(20,0)", standard.typeOf(unsigned));
    }

    @Test
    @DisplayName("an unsigned INT does not fit into a signed one")
    void theUnsignedInt() {
        ColumnSchema unsigned = new ColumnSchema("c", ColumnSchema.INT, 0, 0, 0, 0, true, false, true);
        assertEquals("INT UNSIGNED", mysql.typeOf(unsigned));
        assertEquals("NUMERIC(10,0)", postgres.typeOf(unsigned));
        assertEquals("DECIMAL(10,0)", standard.typeOf(unsigned));
    }

    @Test
    @DisplayName("the decimals keep their precision")
    void theDecimals() {
        assertEquals("DECIMAL(10,2)", mysql.typeOf(precise(ColumnSchema.DECIMAL, 10, 2)));
        assertEquals("NUMERIC(10,2)", postgres.typeOf(precise(ColumnSchema.DECIMAL, 10, 2)));
        assertEquals("DECIMAL(10,0)", mysql.typeOf(precise(ColumnSchema.DECIMAL, 10, 0)));
        // a column without a precision gets the default one
        assertEquals("DECIMAL(10,0)", mysql.typeOf(column(ColumnSchema.DECIMAL)));
    }

    @Test
    @DisplayName("the texts keep their length")
    void theTexts() {
        assertEquals("VARCHAR(64)", mysql.typeOf(sized(ColumnSchema.VARCHAR, 64)));
        assertEquals("VARCHAR(255)", mysql.typeOf(column(ColumnSchema.VARCHAR)));
        assertEquals("CHAR(10)", mysql.typeOf(sized(ColumnSchema.CHAR, 10)));
        assertEquals("TEXT", mysql.typeOf(column(ColumnSchema.TEXT)));
        // the value of an enumeration is the label, so it is a text
        assertEquals("TEXT", mysql.typeOf(column(ColumnSchema.ENUM)));
        assertEquals("TEXT", postgres.typeOf(column(ColumnSchema.SET)));
    }

    @Test
    @DisplayName("the binary types and the JSON have a type of their own")
    void theBinaryTypes() {
        assertEquals("BLOB", mysql.typeOf(column(ColumnSchema.BLOB)));
        assertEquals("BYTEA", postgres.typeOf(column(ColumnSchema.BLOB)));
        assertEquals("JSON", mysql.typeOf(column(ColumnSchema.JSON)));
        assertEquals("JSONB", postgres.typeOf(column(ColumnSchema.JSON)));
        assertEquals("TEXT", standard.typeOf(column(ColumnSchema.JSON)));
    }

    @Test
    @DisplayName("the temporal types keep their fractional seconds")
    void theTemporalTypes() {
        assertEquals("DATE", mysql.typeOf(column(ColumnSchema.DATE)));
        assertEquals("DATETIME", mysql.typeOf(temporal(ColumnSchema.DATETIME, 0)));
        assertEquals("DATETIME(3)", mysql.typeOf(temporal(ColumnSchema.DATETIME, 3)));
        assertEquals("TIMESTAMP(6)", postgres.typeOf(temporal(ColumnSchema.DATETIME, 6)));
        assertEquals("TIME(3)", mysql.typeOf(temporal(ColumnSchema.TIME, 3)));
    }

    @Test
    @DisplayName("the year is a small number")
    void theYear() {
        assertEquals("YEAR", mysql.typeOf(column(ColumnSchema.YEAR)));
        assertEquals("SMALLINT", postgres.typeOf(column(ColumnSchema.YEAR)));
    }
}
