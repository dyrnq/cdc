package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The GTID set is the position of the GTID mode: the server sends the transactions that are not in
 * it, so it has to hold every executed transaction and nothing else.
 */
class GtidSetTest {

    @Test
    @DisplayName("an empty set is rendered as an empty string")
    void emptySet() {
        GtidSet set = new GtidSet();
        assertTrue(set.isEmpty());
        assertEquals("", set.toSetString());
    }

    @Test
    @DisplayName("a single GTID is rendered as uuid:seq")
    void singleGtid() {
        GtidSet set = new GtidSet();
        set.add("3e11fa47-71ca-11e1-9e33-c80aa9429562:42");
        assertEquals("3e11fa47-71ca-11e1-9e33-c80aa9429562:42", set.toSetString());
        assertTrue(!set.isEmpty());
    }

    @Test
    @DisplayName("the sequence numbers of the same uuid are merged into one interval")
    void mergesTheSequenceNumbers() {
        GtidSet set = new GtidSet();
        set.add("uuid:1");
        set.add("uuid:2");
        set.add("uuid:4");
        assertEquals("uuid:1-2:4", set.toSetString());
        set.add("uuid:3");
        assertEquals("uuid:1-4", set.toSetString());
    }

    @Test
    @DisplayName("a set that is read from the configuration is parsed")
    void parsesASet() {
        GtidSet set = new GtidSet();
        set.add("uuid1:1-5,uuid2:7");
        assertEquals("uuid1:1-5,uuid2:7", set.toSetString());
    }

    @Test
    @DisplayName("the uuids of a set are kept apart")
    void keepsTheUuidsApart() {
        GtidSet set = new GtidSet();
        set.add("uuid1:1");
        set.add("uuid2:1");
        set.add("uuid1:2");
        assertEquals("uuid1:1-2,uuid2:1", set.toSetString());
    }

    @Test
    @DisplayName("a malformed GTID is ignored instead of breaking the capture")
    void ignoresMalformedValues() {
        GtidSet set = new GtidSet();
        set.add("uuid:not-a-number");
        set.add("uuid:1");
        assertEquals("uuid:1", set.toSetString());
    }

    @Test
    @DisplayName("a set that is added to a set is merged into it")
    void mergesTwoSets() {
        GtidSet set = new GtidSet();
        set.add("uuid:1-5");
        set.add("uuid:4-9");
        assertEquals("uuid:1-9", set.toSetString());
    }

    @Test
    @DisplayName("a uuid without a sequence number is rendered as it is")
    void aUuidWithoutASequenceNumber() {
        GtidSet set = new GtidSet();
        set.add("uuid");
        assertEquals("uuid", set.toSetString(), "the whole history of that server");
    }
}
