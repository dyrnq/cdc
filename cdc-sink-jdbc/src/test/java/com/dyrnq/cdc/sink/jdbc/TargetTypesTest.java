package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Tests of the normalization of the type of a column of the destination.
 */
class TargetTypesTest {

    @Test
    @DisplayName("the family of a type is found in its name")
    void theFamilyOfAType() {
        assertEquals(ColumnSchema.INT, TargetTypes.family("INT", Types.INTEGER));
        assertEquals(ColumnSchema.BIGINT, TargetTypes.family("BIGINT", Types.BIGINT));
        assertEquals(ColumnSchema.VARCHAR, TargetTypes.family("VARCHAR", Types.VARCHAR));
    }

    @Test
    @DisplayName("an unsigned column has the family of its signed counterpart")
    void anUnsignedColumnHasTheFamilyOfItsSignedCounterpart() {
        assertEquals(ColumnSchema.INT, TargetTypes.family("INT UNSIGNED", Types.INTEGER));
        assertEquals(ColumnSchema.TINYINT, TargetTypes.family("TINYINT UNSIGNED", Types.TINYINT));
        assertEquals(ColumnSchema.SMALLINT, TargetTypes.family("SMALLINT UNSIGNED", Types.SMALLINT));
        assertEquals(ColumnSchema.BIGINT, TargetTypes.family("BIGINT UNSIGNED", Types.BIGINT));
    }

    @Test
    @DisplayName("the name of the type is read whatever its case and its spaces are")
    void theNameOfTheTypeIsNormalized() {
        assertEquals(ColumnSchema.INT, TargetTypes.family(" int unsigned ", Types.INTEGER));
        assertEquals(ColumnSchema.VARCHAR, TargetTypes.family("VARCHAR", Types.VARCHAR));
    }

    @Test
    @DisplayName("a type that is not known falls back to the JDBC type")
    void anUnknownTypeFallsBackToTheJdbcType() {
        assertEquals(ColumnSchema.INT, TargetTypes.family("A TYPE THAT NOBODY KNOWS", Types.INTEGER));
        assertEquals(ColumnSchema.UNKNOWN, TargetTypes.family("A TYPE THAT NOBODY KNOWS", Types.OTHER));
        assertEquals(ColumnSchema.UNKNOWN, TargetTypes.family(null, Types.OTHER));
    }

    @Test
    @DisplayName("a boolean has its own family")
    void aBooleanHasItsOwnFamily() {
        // a boolean is not a number: the sink has to bind the value as a boolean, otherwise the
        // database refuses it
        assertEquals(ColumnSchema.BOOLEAN, TargetTypes.family("bool", Types.BIT));
        assertEquals(ColumnSchema.BOOLEAN, TargetTypes.family("boolean", Types.BOOLEAN));
    }

    @Test
    @DisplayName("a column of the VECTOR type of MySQL 9 is a binary column")
    void aVectorColumnIsABinaryColumn() {
        // the connector does not know the type: the name decides it
        assertEquals(ColumnSchema.BLOB, TargetTypes.family("VECTOR", Types.LONGVARBINARY));
        assertEquals(ColumnSchema.BLOB, TargetTypes.family("vector", Types.OTHER));
    }
}
