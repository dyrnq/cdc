package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the options of the PostgreSQL landing.
 */
class PostgresSinkOptionsTest {

    private static SpiOptions options(String... values) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < values.length; i += 2) {
            map.put(values[i], values[i + 1]);
        }
        return SpiOptions.of(map);
    }

    @Test
    @DisplayName("the URL is required")
    void theUrlIsRequired() {
        assertThrows(IllegalArgumentException.class, () -> PostgresSinkOptions.from(options("username", "cdc")));
    }

    @Test
    @DisplayName("the fast path is on by default")
    void theFastPathIsOnByDefault() {
        PostgresSinkOptions options =
                PostgresSinkOptions.from(options("url", "jdbc:postgresql://127.0.0.1:5432/postgres"));
        assertTrue(options.copy());
        assertEquals(2, options.copyThreshold());
    }

    @Test
    @DisplayName("the fast path can be turned off")
    void theFastPathCanBeTurnedOff() {
        PostgresSinkOptions options = PostgresSinkOptions.from(
                options("url", "jdbc:postgresql://127.0.0.1:5432/postgres", "copy", "false", "copy-threshold", "10"));
        assertFalse(options.copy());
        assertEquals(10, options.copyThreshold());
    }

    @Test
    @DisplayName("the options of the generic landing are read")
    void theOptionsOfTheGenericLanding() {
        PostgresSinkOptions options = PostgresSinkOptions.from(options(
                "url",
                "jdbc:postgresql://127.0.0.1:5432/postgres",
                "username",
                "cdc",
                "password",
                "secret",
                "schema",
                "landing",
                "table-suffix",
                "_v2",
                "apply-ddl",
                "true"));
        assertEquals("jdbc:postgresql://127.0.0.1:5432/postgres", options.jdbc().url());
        assertEquals("cdc", options.jdbc().username());
        assertEquals("secret", options.jdbc().password());
        assertEquals("landing", options.jdbc().schema());
        assertEquals("t_order_v2", options.jdbc().tableName("t_order"));
        assertTrue(options.jdbc().applyDdl());
    }
}
