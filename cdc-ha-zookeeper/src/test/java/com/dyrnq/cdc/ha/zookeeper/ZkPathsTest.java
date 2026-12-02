package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link ZkPaths}, the layout of the ZooKeeper nodes.
 */
class ZkPathsTest {

    @Test
    @DisplayName("the offset node of a source is built from the identity of the source")
    void defaultOffsetPath() {
        assertEquals("/cdc/10.0.0.9:3306/offset", ZkPaths.defaultOffsetPath("10.0.0.9:3306"));
    }

    @Test
    @DisplayName("the name of the lock is turned into a path")
    void electionPath() {
        assertEquals("/cdc-capture:10.0.0.9:3306", ZkPaths.electionPath("cdc-capture:10.0.0.9:3306"));
        assertEquals("/cdc/election", ZkPaths.electionPath("/cdc/election"));
        assertEquals("/cdc/election", ZkPaths.electionPath("/cdc/election/"));
        assertEquals("/cdc/election", ZkPaths.electionPath("  /cdc/election  "));
    }

    @Test
    @DisplayName("an empty name of the lock is rejected")
    void emptyLockName() {
        assertThrows(IllegalArgumentException.class, () -> ZkPaths.electionPath(""));
        assertThrows(IllegalArgumentException.class, () -> ZkPaths.electionPath(null));
    }

    @Test
    @DisplayName("a segment that would break the path is sanitized")
    void sanitizeSegment() {
        assertEquals("a_b", ZkPaths.segment("a/b"));
        assertEquals("a_b", ZkPaths.segment("a\\b"));
        assertEquals("10.0.0.9:3306", ZkPaths.segment("10.0.0.9:3306"));
        assertEquals("_", ZkPaths.segment("."));
        assertEquals("_", ZkPaths.segment(".."));
        assertEquals("_", ZkPaths.segment(""));
        assertEquals("_", ZkPaths.segment(null));
    }
}
