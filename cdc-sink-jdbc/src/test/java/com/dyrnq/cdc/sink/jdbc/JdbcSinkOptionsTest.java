package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the options of the JDBC landing.
 */
class JdbcSinkOptionsTest {

    private static SpiOptions options(String... pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return SpiOptions.of(map);
    }

    @Test
    @DisplayName("the url is required")
    void theUrlIsRequired() {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> JdbcSinkOptions.from(options()));
        assertTrue(e.getMessage().contains("url"));
    }

    @Test
    @DisplayName("a url that is not a JDBC url is refused")
    void aUrlThatIsNotAJdbcUrl() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> JdbcSinkOptions.from(options("url", "mysql://127.0.0.1:3306/demo")));
        assertTrue(e.getMessage().contains("JDBC URL"), e.getMessage());
    }

    @Test
    @DisplayName("the defaults are the ones of the documentation")
    void theDefaults() {
        JdbcSinkOptions o = JdbcSinkOptions.from(options("url", "jdbc:mysql://127.0.0.1:3306/demo"));
        assertEquals("jdbc:mysql://127.0.0.1:3306/demo", o.url());
        assertEquals("", o.username());
        assertEquals("", o.password());
        assertEquals("", o.driver());
        assertEquals("", o.schema());
        assertEquals(List.of(), o.keyColumns());
        assertFalse(o.applyDdl());
        assertEquals("fail", o.ddlPolicy());
        assertFalse(o.ddlSkip());
        assertEquals("basic", o.schemaEvolutionPolicy());
        assertTrue(o.schemaEvolution());
        assertEquals("fail", o.errorPolicy());
        assertFalse(o.errorSkip());
        assertEquals(500, o.batchSize());
        assertTrue(o.autoCreate());
        assertFalse(o.includeFts());
        assertEquals(10_000, o.connectTimeoutMs());
    }

    @Test
    @DisplayName("the policies are read")
    void thePolicies() {
        JdbcSinkOptions o = JdbcSinkOptions.from(options(
                "url", "jdbc:postgresql://127.0.0.1:5432/cdc",
                "apply-ddl", "true",
                "ddl-policy", "skip",
                "error-policy", "skip",
                "schema-evolution", "none",
                "auto-create", "false",
                "include-f-ts", "true"));
        assertTrue(o.applyDdl());
        assertEquals("skip", o.ddlPolicy());
        assertTrue(o.ddlSkip());
        assertEquals("skip", o.errorPolicy());
        assertTrue(o.errorSkip());
        assertEquals("none", o.schemaEvolutionPolicy());
        assertFalse(o.schemaEvolution());
        assertFalse(o.autoCreate());
        assertTrue(o.includeFts());
    }

    @Test
    @DisplayName("the key columns are split")
    void theKeyColumnsAreSplit() {
        JdbcSinkOptions o = JdbcSinkOptions.from(options("url", "jdbc:mysql://h/d", "key-columns", " id , name ,"));
        assertEquals(List.of("id", "name"), o.keyColumns());
    }

    @Test
    @DisplayName("the name of the table is mapped")
    void theNameOfTheTableIsMapped() {
        JdbcSinkOptions o =
                JdbcSinkOptions.from(options("url", "jdbc:mysql://h/d", "table-prefix", "cdc_", "table-suffix", "_v2"));
        assertEquals("cdc_t_order_v2", o.tableName("t_order"));
    }

    @Test
    @DisplayName("the schema of the destination is the database of the source by default")
    void theSchemaOfTheDestination() {
        JdbcSinkOptions o = JdbcSinkOptions.from(options("url", "jdbc:mysql://h/d"));
        assertEquals("demo", o.schemaOr("demo"));
        JdbcSinkOptions other = JdbcSinkOptions.from(options("url", "jdbc:mysql://h/d", "schema", "landing"));
        assertEquals("landing", other.schemaOr("demo"));
    }

    @Test
    @DisplayName("the numbers that are wrong are refused")
    void theNumbersThatAreWrong() {
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcSinkOptions.from(options("url", "jdbc:mysql://h/d", "batch-size", "many")));
    }
}
