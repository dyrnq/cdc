package com.dyrnq.cdc.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link SpiOptions}, the options of an SPI implementation.
 */
class SpiOptionsTest {

    private static SpiOptions options() {
        return SpiOptions.of(Map.of(
                "path", "/data/offset.json",
                "auto-create", "true",
                "timeout", "1500",
                "replicas", "3"));
    }

    @Test
    @DisplayName("the value of an option is read")
    void readsTheValue() {
        assertEquals("/data/offset.json", options().get("path"));
        assertEquals("/data/offset.json", options().get("path", "./fallback"));
        assertNull(options().get("missing"));
        assertEquals("./fallback", options().get("missing", "./fallback"));
    }

    @Test
    @DisplayName("the keys keep their spelling")
    void keepsTheSpelling() {
        // the name of an option in the configuration is the name of the key in the code
        assertEquals("true", options().get("auto-create"));
        assertTrue(options().has("auto-create"));
        assertFalse(options().has("autoCreate"));
    }

    @Test
    @DisplayName("the camel case spelling of an option is the option")
    void theCamelCaseSpellingIsTheOption() {
        // the name of an option is written with the dashes, and the camel case spelling of it
        // is the same option
        SpiOptions options = SpiOptions.of(Map.of("autoCreate", "true"));
        assertEquals("true", options.get("auto-create"));
        assertEquals("true", options.get("auto-create", "false"));
        assertTrue(options.getBoolean("auto-create", false));
        assertTrue(options.has("auto-create"));
        assertEquals("true", options.getAny("false", "auto-create"));
    }

    @Test
    @DisplayName("the name with the dashes wins when both are set")
    void theNameWithTheDashesWins() {
        SpiOptions options = SpiOptions.of(Map.of("auto-create", "true", "autoCreate", "false"));
        assertEquals("true", options.get("auto-create"));
        assertTrue(options.getBoolean("auto-create", false));
    }

    @Test
    @DisplayName("an option can be spelled in more than one way")
    void readsAnySpelling() {
        assertEquals("true", options().getAny("false", "auto-create", "autoCreate"));
        assertEquals("false", options().getAny("false", "missing", "alsoMissing"));
    }

    @Test
    @DisplayName("a boolean option is read")
    void readsTheBoolean() {
        assertTrue(options().getBoolean("auto-create", false));
        assertFalse(options().getBoolean("missing", false));
        assertTrue(options().getBoolean("missing", true));
        assertFalse(SpiOptions.of(Map.of("flag", "false")).getBoolean("flag", true));
        assertTrue(SpiOptions.of(Map.of("flag", "yes")).getBoolean("flag", false));
        assertTrue(SpiOptions.of(Map.of("flag", "1")).getBoolean("flag", false));
    }

    @Test
    @DisplayName("a number is read")
    void readsTheNumber() {
        assertEquals(1500, options().getInt("timeout", 0));
        assertEquals(1500L, options().getLong("timeout", 0L));
        assertEquals(3, options().getInt("replicas", 0));
        assertEquals(7, options().getInt("missing", 7));
        assertThrows(IllegalArgumentException.class, () -> options().getInt("path", 0));
    }

    @Test
    @DisplayName("no options at all")
    void empty() {
        SpiOptions empty = SpiOptions.of(null);
        assertTrue(empty.asMap().isEmpty());
        assertEquals("fallback", empty.get("path", "fallback"));
        assertFalse(empty.has("path"));
    }
}
