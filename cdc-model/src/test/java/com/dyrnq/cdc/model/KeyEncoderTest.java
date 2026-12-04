package com.dyrnq.cdc.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The encoding of the key of a message.
 *
 * <p>The key is the identity of a row: two different rows must never have the same key.
 */
class KeyEncoderTest {

    @Test
    @DisplayName("the key carries the version and the type of its values")
    void theFormat() {
        assertEquals("v2:i1:1", KeyEncoder.encode(List.of(1L)));
        assertEquals("v2:s4:A001s1:s", KeyEncoder.encode(List.of("A001", "s")));
        assertEquals("v2:d7:10.0000", KeyEncoder.encode(List.of(new BigDecimal("10.0000"))));
        assertEquals("v2:n0:", KeyEncoder.encode(java.util.Collections.singletonList(null)));
    }

    @Test
    @DisplayName("the values of a composite key are never mixed up")
    void theValuesAreNeverMixedUp() {
        // the two keys of a plain join are the same ("x|y|z"), the two rows are not
        String first = KeyEncoder.encode(List.of("x|y", "z"));
        String second = KeyEncoder.encode(List.of("x", "y|z"));

        assertNotEquals(first, second, "two different rows must never have the same key");
        assertNotEquals(KeyEncoder.encode(List.of("a", "b|c", "d")), KeyEncoder.encode(List.of("a|b", "c", "d")));
    }

    @Test
    @DisplayName("a NULL is not an empty text")
    void aNullIsNotAnEmptyText() {
        assertNotEquals(
                KeyEncoder.encode(java.util.Collections.singletonList(null)),
                KeyEncoder.encode(List.of("")),
                "a NULL and an empty text must never have the same key");
    }

    @Test
    @DisplayName("the type of a value is part of the key")
    void theTypeIsPartOfTheKey() {
        assertNotEquals(KeyEncoder.encode(List.of(1L)), KeyEncoder.encode(List.of("1")));
        assertNotEquals(KeyEncoder.encode(List.of(1L)), KeyEncoder.encode(List.of(new BigDecimal("1"))));
    }

    @Test
    @DisplayName("the key of a row does not depend on the moment it is published")
    void theKeyIsStable() {
        assertEquals(KeyEncoder.encode(List.of(1L, "A001")), KeyEncoder.encode(List.of(1L, "A001")));
    }

    @Test
    @DisplayName("a key that does not fit takes the digest of its encoding")
    void aKeyThatDoesNotFit() {
        String value = "x".repeat(1000);
        String key = KeyEncoder.encode(List.of(value));

        assertTrue(key.startsWith(KeyEncoder.PREFIX + "h64:"), "the key has to be a digest: " + key);
        assertTrue(key.length() <= KeyEncoder.MAX_BYTES, "the key has to fit: " + key.length());
        // the digest is stable, and it tells two different values apart
        assertEquals(key, KeyEncoder.encode(List.of(value)));
        assertNotEquals(key, KeyEncoder.encode(List.of("x".repeat(999) + "y")));
    }

    @Test
    @DisplayName("a key that fits is not a digest")
    void aKeyThatFits() {
        List<Object> parts = new ArrayList<>();
        parts.add(1L);
        parts.add("A001");
        String key = KeyEncoder.encode(parts);

        assertTrue(key.startsWith(KeyEncoder.PREFIX), "the key has to carry the version: " + key);
        assertFalse(key.contains("h64:"), "the key fits, it must not be a digest: " + key);
    }
}
