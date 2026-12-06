package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Unit tests of {@link ColumnTypes}.
 *
 * <p>The family of a column is what the sinks map to the type of their own destination, so a
 * family that is wrong is a landing that is wrong: a column that is read as a text when it holds
 * bytes is a column that is mangled on the way.
 */
class ColumnTypesTest {

    /**
     * A column of the given name and JDBC type.
     */
    private static ColumnMeta column(String typeName, int jdbcType) {
        ColumnMeta column = new ColumnMeta();
        column.setTypeName(typeName);
        column.setJdbcType(jdbcType);
        return column;
    }

    @Test
    @DisplayName("the VECTOR type of MySQL 9 is a binary column")
    void vectorIsBinary() {
        // The name decides it: the connector does not know the type, and it reports it as
        // LONGVARBINARY or as OTHER, depending on its version.
        assertEquals(ColumnSchema.BLOB, ColumnTypes.family(column("VECTOR", Types.LONGVARBINARY)));
        assertEquals(ColumnSchema.BLOB, ColumnTypes.family(column("vector", Types.OTHER)));
        assertEquals(ColumnSchema.BLOB, ColumnTypes.family(column("VECTOR(3)", Types.OTHER)));
        assertEquals(ColumnSchema.BLOB, ColumnTypes.family(column(" VECTOR ", Types.OTHER)));
    }

    @Test
    @DisplayName("the other families are not changed")
    void theOtherFamilies() {
        assertEquals(ColumnSchema.INT, ColumnTypes.family(column("INT", Types.INTEGER)));
        assertEquals(ColumnSchema.BIGINT, ColumnTypes.family(column("BIGINT UNSIGNED", Types.BIGINT)));
        assertEquals(ColumnSchema.VARCHAR, ColumnTypes.family(column("VARCHAR", Types.VARCHAR)));
        assertEquals(ColumnSchema.TEXT, ColumnTypes.family(column("TEXT", Types.LONGVARCHAR)));
        assertEquals(ColumnSchema.BLOB, ColumnTypes.family(column("BLOB", Types.LONGVARBINARY)));
        assertEquals(ColumnSchema.JSON, ColumnTypes.family(column("JSON", Types.LONGVARCHAR)));
        assertEquals(ColumnSchema.GEOMETRY, ColumnTypes.family(column("GEOMETRY", Types.BINARY)));
        assertEquals(ColumnSchema.UNKNOWN, ColumnTypes.family(column("A TYPE THAT NOBODY KNOWS", Types.OTHER)));
        assertEquals(ColumnSchema.UNKNOWN, ColumnTypes.family(null));
    }
}
