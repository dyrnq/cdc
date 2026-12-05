package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of the mode of the JSON columns that the source writes as a difference.
 *
 * <p>The mode tells the capture what it does with such a column: {@code diff} turns the difference
 * back into a document, {@code reject} refuses the row (the capture blocks on it).
 */
class PartialJsonModeTest {

    @Test
    @DisplayName("the mode is read without regard to the case and to the spaces")
    void readsTheMode() {
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse("diff"));
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse("DIFF"));
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse("  Diff  "));
        assertEquals(PartialJsonMode.REJECT, PartialJsonMode.parse("reject"));
        assertEquals(PartialJsonMode.REJECT, PartialJsonMode.parse("REJECT"));
    }

    @Test
    @DisplayName("an empty mode is the default one")
    void anEmptyModeIsTheDefault() {
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse(null));
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse(""));
        assertEquals(PartialJsonMode.DIFF, PartialJsonMode.parse("   "));
    }

    @Test
    @DisplayName("a mode that is not known is refused")
    void refusesAModeThatIsNotKnown() {
        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> PartialJsonMode.parse("whatever"));

        assertTrue(
                failure.getMessage().contains("diff"),
                "the reason has to tell the modes that exist: " + failure.getMessage());
    }

    @Test
    @DisplayName("a mode that is known is told from a mode that is not")
    void tellsAModeThatIsKnown() {
        assertTrue(PartialJsonMode.isKnown("diff"));
        assertTrue(PartialJsonMode.isKnown("REJECT"));
        assertFalse(PartialJsonMode.isKnown("whatever"));
    }
}
