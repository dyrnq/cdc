package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the options of the Elasticsearch landing.
 */
class EsSinkOptionsTest {

    private static SpiOptions options(String... values) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < values.length; i += 2) {
            map.put(values[i], values[i + 1]);
        }
        return SpiOptions.of(map);
    }

    @Test
    @DisplayName("the hosts are read")
    void theHosts() {
        EsSinkOptions options = EsSinkOptions.from(options("hosts", "http://es-1:9200,http://es-2:9200"));
        assertEquals(2, options.hosts().size());
        assertEquals("http://es-1:9200", options.host(options.hosts().get(0)));
    }

    @Test
    @DisplayName("a host without a scheme speaks HTTP")
    void aHostWithoutAScheme() {
        EsSinkOptions options = EsSinkOptions.from(options("hosts", "es-1:9200"));
        assertEquals("http://es-1:9200", options.host(options.hosts().get(0)));
    }

    @Test
    @DisplayName("a host without a scheme speaks HTTPS when the option is on")
    void aHostWithoutASchemeOverSsl() {
        EsSinkOptions options = EsSinkOptions.from(options("hosts", "es-1:9200", "ssl", "true"));
        assertEquals("https://es-1:9200", options.host(options.hosts().get(0)));
    }

    @Test
    @DisplayName("the defaults are the ones of the documentation")
    void theDefaults() {
        EsSinkOptions options = EsSinkOptions.from(options());
        assertEquals("http://127.0.0.1:9200", options.host(options.hosts().get(0)));
        assertEquals("{db}.{table}", options.indexPattern());
        assertTrue(options.includeMeta());
        assertTrue(options.autoCreate());
        assertFalse(options.includeFts());
        assertEquals(500, options.bulkSize());
        assertFalse(options.hasCredentials());
    }

    @Test
    @DisplayName("the credentials are read")
    void theCredentials() {
        EsSinkOptions options = EsSinkOptions.from(options("username", "cdc", "password", "secret"));
        assertTrue(options.hasCredentials());
        assertEquals("cdc", options.username());
        assertEquals("secret", options.password());
    }

    @Test
    @DisplayName("the index of a table is named after the database and the table")
    void theIndexOfATable() {
        EsSinkOptions options = EsSinkOptions.from(options());
        assertEquals("demo.t_order", options.indexOf("demo", "t_order"));
    }

    @Test
    @DisplayName("the pattern of the index can be changed")
    void thePatternOfTheIndex() {
        EsSinkOptions options = EsSinkOptions.from(options("index-pattern", "cdc-{table}"));
        assertEquals("cdc-t_order", options.indexOf("demo", "t_order"));
    }

    @Test
    @DisplayName("the name of an index is in lower case and holds no invalid character")
    void theNameOfAnIndex() {
        EsSinkOptions options = EsSinkOptions.from(options("index-disambiguation", "never"));
        assertEquals("demo.t_order", options.indexOf("Demo", "T_Order"));
        assertEquals("my_db.my_table", options.indexOf("my db", "my table"));
    }

    @Test
    @DisplayName("the name of an index carries the identity of a table whose name is normalized")
    void theNameOfAnIndexCarriesTheIdentityOfANormalizedTable() {
        EsSinkOptions options = EsSinkOptions.from(options());
        assertEquals(
                "demo.t_order-" + EsSinkOptions.identity("Demo", "T_Order"),
                options.indexOf("Demo", "T_Order"),
                "the name of the index does not carry the identity of the table");
        assertEquals(
                "my_db.my_table-" + EsSinkOptions.identity("my db", "my table"),
                options.indexOf("my db", "my table"),
                "the name of the index does not carry the identity of the table");
    }

    @Test
    @DisplayName("two tables that differ by their case do not share an index")
    void twoTablesThatDifferByTheirCase() {
        EsSinkOptions options = EsSinkOptions.from(options());
        String upper = options.indexOf("demo", "T_Order");
        String lower = options.indexOf("demo", "t_order");
        assertNotEquals(
                upper,
                lower,
                "the two tables share an index: the rows of one of them overwrite the rows of the other one");
        assertEquals("demo.t_order", lower, "the table whose name is already the name of an index keeps its index");
        assertTrue(
                upper.startsWith("demo.t_order-"),
                "the name of the index does not carry the name of the table: " + upper);
    }

    @Test
    @DisplayName("two tables that differ by an invalid character do not share an index")
    void twoTablesThatDifferByAnInvalidCharacter() {
        EsSinkOptions options = EsSinkOptions.from(options());
        String spaced = options.indexOf("demo", "my order");
        String underscored = options.indexOf("demo", "my_order");
        assertNotEquals(
                spaced,
                underscored,
                "the two tables share an index: the rows of one of them overwrite the rows of the other one");
        assertEquals(
                "demo.my_order", underscored, "the table whose name is already the name of an index keeps its index");
    }

    @Test
    @DisplayName("the identity of a table is stable")
    void theIdentityOfATableIsStable() {
        EsSinkOptions options = EsSinkOptions.from(options());
        assertEquals(options.indexOf("demo", "T_Order"), options.indexOf("demo", "T_Order"));
        assertEquals(
                "demo.t_order-" + EsSinkOptions.identity("demo", "T_Order"),
                options.indexOf("demo", "T_Order"),
                "the name of the index does not carry the identity of the table");
        assertNotEquals(
                EsSinkOptions.identity("demo", "T_Order"),
                EsSinkOptions.identity("demo", "t_order"),
                "two tables share their identity");
        assertNotEquals(
                EsSinkOptions.identity("a", "bc"),
                EsSinkOptions.identity("ab", "c"),
                "the database and the table are not told apart");
    }

    @Test
    @DisplayName("the name of an index can carry the identity of its table always")
    void theNameOfAnIndexCanCarryTheIdentityAlways() {
        EsSinkOptions options = EsSinkOptions.from(options("index-disambiguation", "always"));
        assertEquals("demo.t_order-" + EsSinkOptions.identity("demo", "t_order"), options.indexOf("demo", "t_order"));
        assertNotEquals(options.indexOf("demo", "t_order"), options.indexOf("other", "t_order"));
    }

    @Test
    @DisplayName("the name of an index can carry the identity of its table never")
    void theNameOfAnIndexCanCarryTheIdentityNever() {
        EsSinkOptions options = EsSinkOptions.from(options("index-disambiguation", "never"));
        assertEquals("demo.t_order", options.indexOf("demo", "T_Order"));
        assertEquals("demo.t_order", options.indexOf("demo", "t_order"));
    }

    @Test
    @DisplayName("a disambiguation that does not exist is refused")
    void aDisambiguationThatDoesNotExist() {
        assertThrows(
                IllegalArgumentException.class, () -> EsSinkOptions.from(options("index-disambiguation", "sometimes")));
    }

    @Test
    @DisplayName("an empty pattern is refused")
    void anEmptyPattern() {
        assertThrows(IllegalArgumentException.class, () -> EsSinkOptions.from(options("index-pattern", " ")));
    }

    @Test
    @DisplayName("a decimal is a number of Elasticsearch by default")
    void theDecimals() {
        EsSinkOptions options = EsSinkOptions.from(options());
        assertEquals(EsDecimal.SCALED_FLOAT, options.decimalHandling());
    }

    @Test
    @DisplayName("the way a decimal is carried can be changed")
    void theWayADecimalIsCarried() {
        EsSinkOptions options = EsSinkOptions.from(options("decimal-handling", "string"));
        assertEquals(EsDecimal.STRING, options.decimalHandling());
    }

    @Test
    @DisplayName("a way of carrying a decimal that does not exist is refused")
    void anUnknownWayOfCarryingADecimal() {
        assertThrows(IllegalArgumentException.class, () -> EsSinkOptions.from(options("decimal-handling", "money")));
    }
}
