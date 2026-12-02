package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Tests of the evolution of the schema of the destination.
 *
 * <p>They check the rules of the policy: a column that is missing is added, a column that is too
 * narrow is widened when it can be done without losing anything, and a column whose type cannot be
 * changed safely is left alone.
 */
class SchemaEvolutionTest {

    private static ColumnSchema column(String name, String type, int length, int precision, int scale, int fsp) {
        return new ColumnSchema(name, type, length, precision, scale, fsp, true, false, false);
    }

    @Test
    @DisplayName("a text that is too short is widened")
    void aTextThatIsTooShortIsWidened() {
        ColumnSchema target = column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0);
        ColumnSchema source = column("name", ColumnSchema.VARCHAR, 128, 0, 0, 0);
        ColumnSchema widened = SchemaEvolution.widening(target, source);
        assertEquals(128, widened.length());
        assertEquals(ColumnSchema.VARCHAR, widened.type());
    }

    @Test
    @DisplayName("a text that is long enough is left alone")
    void aTextThatIsLongEnoughIsLeftAlone() {
        ColumnSchema target = column("name", ColumnSchema.VARCHAR, 128, 0, 0, 0);
        ColumnSchema source = column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0);
        assertNull(SchemaEvolution.widening(target, source));
    }

    @Test
    @DisplayName("an integer is widened into a bigger one")
    void anIntegerIsWidened() {
        ColumnSchema target = column("id", ColumnSchema.INT, 0, 0, 0, 0);
        ColumnSchema source = column("id", ColumnSchema.BIGINT, 0, 0, 0, 0);
        assertEquals(
                ColumnSchema.BIGINT, SchemaEvolution.widening(target, source).type());
    }

    @Test
    @DisplayName("an integer is not narrowed")
    void anIntegerIsNotNarrowed() {
        ColumnSchema target = column("id", ColumnSchema.BIGINT, 0, 0, 0, 0);
        ColumnSchema source = column("id", ColumnSchema.INT, 0, 0, 0, 0);
        assertNull(SchemaEvolution.widening(target, source));
    }

    @Test
    @DisplayName("an unsigned integer needs a wider type")
    void anUnsignedInteger() {
        ColumnSchema target = new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false);
        ColumnSchema source = new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, true);
        assertEquals(
                ColumnSchema.BIGINT, SchemaEvolution.widening(target, source).type());
    }

    @Test
    @DisplayName("an unsigned integer of the same family is widened too")
    void anUnsignedIntegerOfTheSameFamily() {
        ColumnSchema target = new ColumnSchema("id", ColumnSchema.INT, 0, 0, 0, 0, true, false, false);
        ColumnSchema source = new ColumnSchema("id", ColumnSchema.INT, 0, 0, 0, 0, true, false, true);
        ColumnSchema widened = SchemaEvolution.widening(target, source);
        assertEquals(ColumnSchema.INT, widened.type());
        assertTrue(widened.unsigned());
    }

    @Test
    @DisplayName("a decimal with more digits is widened")
    void aDecimalWithMoreDigits() {
        ColumnSchema target = column("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0);
        ColumnSchema source = column("amount", ColumnSchema.DECIMAL, 0, 12, 3, 0);
        ColumnSchema widened = SchemaEvolution.widening(target, source);
        assertEquals(12, widened.precision());
        assertEquals(3, widened.scale());
    }

    @Test
    @DisplayName("a datetime with more fractional seconds is widened")
    void aDatetimeWithMoreFractionalSeconds() {
        ColumnSchema target = column("created_at", ColumnSchema.DATETIME, 0, 0, 0, 0);
        ColumnSchema source = column("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3);
        assertEquals(3, SchemaEvolution.widening(target, source).fsp());
    }

    @Test
    @DisplayName("a datetime with the same fractional seconds is left alone")
    void aDatetimeWithTheSameFractionalSeconds() {
        ColumnSchema target = column("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3);
        ColumnSchema source = column("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3);
        assertNull(SchemaEvolution.widening(target, source));
    }

    @Test
    @DisplayName("a type that cannot be changed safely is left alone")
    void aTypeThatCannotBeChanged() {
        ColumnSchema target = column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0);
        ColumnSchema source = column("name", ColumnSchema.INT, 0, 0, 0, 0);
        assertNull(SchemaEvolution.widening(target, source));
    }

    @Test
    @DisplayName("a value that fits is not changed")
    void aValueThatFits() {
        assertTrue(SchemaEvolution.fits(
                column("name", ColumnSchema.TEXT, 0, 0, 0, 0), column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0)));
        assertTrue(SchemaEvolution.fits(
                column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0), column("name", ColumnSchema.CHAR, 32, 0, 0, 0)));
        assertTrue(SchemaEvolution.fits(
                column("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0), column("amount", ColumnSchema.INT, 0, 0, 0, 0)));
        assertTrue(SchemaEvolution.fits(
                column("amount", ColumnSchema.DOUBLE, 0, 0, 0, 0), column("amount", ColumnSchema.FLOAT, 0, 0, 0, 0)));
    }

    @Test
    @DisplayName("a value that does not fit is reported")
    void aValueThatDoesNotFit() {
        assertFalse(SchemaEvolution.fits(
                column("name", ColumnSchema.VARCHAR, 32, 0, 0, 0), column("name", ColumnSchema.CHAR, 64, 0, 0, 0)));
        assertFalse(SchemaEvolution.fits(
                column("name", ColumnSchema.VARCHAR, 64, 0, 0, 0), column("name", ColumnSchema.INT, 0, 0, 0, 0)));
    }

    @Test
    @DisplayName("the fractional seconds are read out of the metadata")
    void theFractionalSecondsAreRead() {
        // MySQL does not report the fractional seconds: they are read out of the length of the
        // value (19 characters for a DATETIME, 8 for a TIME, plus a dot and the digits)
        assertEquals(3, DestTable.temporalPrecision(ColumnSchema.DATETIME, 23, 0, true));
        assertEquals(6, DestTable.temporalPrecision(ColumnSchema.DATETIME, 26, 0, true));
        assertEquals(0, DestTable.temporalPrecision(ColumnSchema.DATETIME, 19, 0, true));
        assertEquals(3, DestTable.temporalPrecision(ColumnSchema.TIME, 12, 0, true));
        assertEquals(0, DestTable.temporalPrecision(ColumnSchema.TIME, 8, 0, true));
        // the other databases report them
        assertEquals(3, DestTable.temporalPrecision(ColumnSchema.DATETIME, 26, 3, false));
        assertEquals(0, DestTable.temporalPrecision(ColumnSchema.DATETIME, 19, 0, false));
    }
}
