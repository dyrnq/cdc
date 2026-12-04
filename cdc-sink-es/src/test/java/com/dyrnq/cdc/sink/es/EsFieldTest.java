package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the way a field of an index carries a value: a value that the field cannot carry is
 * refused, never written with a loss.
 */
class EsFieldTest {

    private static final BigDecimal HUNDRED = new BigDecimal("100");

    private static final BigDecimal TEN_THOUSAND = new BigDecimal("10000");

    @Test
    @DisplayName("the biggest unsigned integer fits in an unsigned long")
    void theBiggestUnsignedInteger() {
        EsField field = EsField.of("unsigned_long");
        assertTrue(field.carriesExactly(new BigInteger("18446744073709551615")));
        assertTrue(field.carriesExactly(BigInteger.ZERO));
        assertFalse(field.carriesExactly(new BigInteger("18446744073709551616")));
        assertFalse(field.carriesExactly(-1L));
    }

    @Test
    @DisplayName("a value that does not fit in a signed long is refused")
    void aValueThatDoesNotFitInALong() {
        EsField field = EsField.of("long");
        assertTrue(field.carriesExactly(Long.MAX_VALUE));
        assertTrue(field.carriesExactly(Long.MIN_VALUE));
        assertFalse(field.carriesExactly(new BigInteger("9223372036854775808")));
        assertFalse(field.carriesExactly(1.5d));
    }

    @Test
    @DisplayName("a decimal that fits in the scale of the field is carried")
    void aDecimalThatFits() {
        EsField field = EsField.scaledFloat(HUNDRED);
        assertTrue(field.carriesExactly(new BigDecimal("10.50")));
        assertTrue(field.carriesExactly(new BigDecimal("-10.5")));
        assertTrue(field.carriesExactly(new BigDecimal("0")));
        assertNull(field.failure(new BigDecimal("10.50")));
    }

    @Test
    @DisplayName("a decimal with more decimals than the scale of the field is refused")
    void aDecimalWithTooManyDecimals() {
        EsField field = EsField.scaledFloat(HUNDRED);
        String failure = field.failure(new BigDecimal("10.555"));
        assertNotNull(failure, "the value has to be refused");
        assertTrue(failure.contains("10.555"), failure);
    }

    @Test
    @DisplayName("a decimal that the cluster rounds is refused")
    void aDecimalThatTheClusterRounds() {
        EsField field = EsField.scaledFloat(TEN_THOUSAND);
        // The cluster multiplies the value by the scaling factor in a floating point number: the
        // multiplication rounds and the cluster keeps 691545668936.4937 instead of what was
        // written.
        String failure = field.failure(new BigDecimal("691545668936.4936"));
        assertNotNull(failure, "the value has to be refused");
        assertTrue(failure.contains("cannot be carried"), failure);
        assertTrue(failure.contains("691545668936.4937"), failure);
    }

    @Test
    @DisplayName("a decimal that does not fit in the number of the cluster is refused")
    void aDecimalThatIsTooBig() {
        EsField field = EsField.scaledFloat(TEN_THOUSAND);
        // the scaled value does not fit in the integer of the cluster: it is saturated
        String failure = field.failure(new BigDecimal("1000000000000000000"));
        assertNotNull(failure, "the value has to be refused");
        assertTrue(failure.contains("cannot be carried"), failure);
    }

    @Test
    @DisplayName("a decimal that does not fit in a floating point number is refused")
    void aDecimalThatDoesNotFitInADouble() {
        EsField field = EsField.of("double");
        assertTrue(field.carriesExactly(new BigDecimal("10.50")));
        assertTrue(field.carriesExactly(new BigDecimal("0.1")));
        String failure = field.failure(new BigDecimal("12345678901234567890.1234"));
        assertNotNull(failure, "the value has to be refused");
        assertTrue(failure.contains("without a loss"), failure);
    }

    @Test
    @DisplayName("a text carries every digit of a value")
    void aTextCarriesEveryDigit() {
        EsField field = EsField.text();
        assertTrue(field.isText());
        assertTrue(field.carriesExactly(new BigDecimal("12345678901234567890.1234")));
        assertTrue(field.carriesExactly(new BigInteger("18446744073709551615")));
        assertNull(field.failure(new BigDecimal("12345678901234567890.1234")));
    }

    @Test
    @DisplayName("a value that is not a number is refused by a field that carries a number")
    void aValueThatIsNotANumber() {
        EsField field = EsField.of("long");
        String failure = field.failure("not a number");
        assertNotNull(failure, "the value has to be refused");
        assertTrue(failure.contains("not a number"), failure);
    }

    @Test
    @DisplayName("a null value is carried by every field")
    void aNullValue() {
        assertTrue(EsField.of("long").carriesExactly(null));
        assertTrue(EsField.scaledFloat(HUNDRED).carriesExactly(null));
        assertTrue(EsField.text().carriesExactly(null));
    }

    @Test
    @DisplayName("a type that is not a number is not checked")
    void aTypeThatIsNotANumber() {
        EsField field = EsField.of("date");
        assertFalse(field.isNumeric());
        assertTrue(field.carriesExactly("2024-01-15T10:20:30.123Z"));
    }
}
