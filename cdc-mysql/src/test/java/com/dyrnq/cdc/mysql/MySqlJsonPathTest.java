package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of the reader of the path of a change of a JSON document.
 *
 * <p>MySQL writes the path of a change as its own text: a member is {@code .name} (the name is
 * quoted when it is not a plain name: {@code ."my key"}), an element of an array is {@code [3]}.
 */
class MySqlJsonPathTest {

    @Test
    @DisplayName("the path of a change: a member is read")
    void readsAMember() throws IOException {
        MySqlJsonPath path = MySqlJsonPath.parse("$.k1");

        assertEquals(1, path.size());
        assertTrue(path.legs().get(0).isMember(), "the step points at a member");
        assertEquals("k1", path.legs().get(0).member());
        assertEquals("$.k1", path.toString());
    }

    @Test
    @DisplayName("the path of a change: an element of an array is read")
    void readsAnElement() throws IOException {
        MySqlJsonPath path = MySqlJsonPath.parse("$[3]");

        assertEquals(1, path.size());
        assertTrue(!path.legs().get(0).isMember(), "the step points at an element");
        assertEquals(3, path.legs().get(0).index());
        assertEquals("$[3]", path.toString());
    }

    @Test
    @DisplayName("the path of a change: the steps of a path are read")
    void readsTheSteps() throws IOException {
        MySqlJsonPath path = MySqlJsonPath.parse("$.a.b[0].c");

        assertEquals(4, path.size());
        assertEquals("a", path.legs().get(0).member());
        assertEquals("b", path.legs().get(1).member());
        assertEquals(0, path.legs().get(2).index());
        assertEquals("c", path.legs().get(3).member());
    }

    @Test
    @DisplayName("the path of a change: a name that is not a plain name is quoted")
    void readsAQuotedName() throws IOException {
        MySqlJsonPath path = MySqlJsonPath.parse("$.\"my key\"");

        assertEquals(1, path.size());
        assertEquals("my key", path.legs().get(0).member());
    }

    @Test
    @DisplayName("the path of a change: the escaped characters of a name are read")
    void readsAnEscapedName() throws IOException {
        // the name is: a"b
        MySqlJsonPath path = MySqlJsonPath.parse("$.\"a\\\"b\"");

        assertEquals("a\"b", path.legs().get(0).member());
    }

    @Test
    @DisplayName("the path of a change: a control character of a name is read")
    void readsAControlCharacter() throws IOException {
        // the name is: a<newline>b
        MySqlJsonPath path = MySqlJsonPath.parse("$.\"a\\nb\"");

        assertEquals("a\nb", path.legs().get(0).member());
    }

    @Test
    @DisplayName("the path of a change: a path that is not one is refused")
    void refusesAPathThatIsNotOne() {
        assertThrows(IOException.class, () -> MySqlJsonPath.parse("k1"));
        assertThrows(IOException.class, () -> MySqlJsonPath.parse("$.\"unclosed"));
        assertThrows(IOException.class, () -> MySqlJsonPath.parse("$[]"));
        assertThrows(IOException.class, () -> MySqlJsonPath.parse("$."));
    }
}
