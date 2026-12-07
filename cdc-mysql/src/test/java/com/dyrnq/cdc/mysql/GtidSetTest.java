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

    @Test
    @DisplayName("a tagged GTID keeps its tag")
    void aTaggedGtidKeepsItsTag() {
        GtidSet set = new GtidSet();
        set.add("uuid:tag:7");
        assertEquals("uuid:tag:7", set.toSetString());
        assertTrue(!set.isEmpty());
    }

    @Test
    @DisplayName("a tagged GTID and an ordinary one are kept apart")
    void aTaggedGtidAndAnOrdinaryOneAreKeptApart() {
        GtidSet set = new GtidSet();
        set.add("uuid:7");
        set.add("uuid:tag:7");
        assertEquals(
                "uuid:7:tag:7",
                set.toSetString(),
                "every tag has its own sequence numbers: the transaction 7 of a tag is not the transaction 7"
                        + " without a tag");
    }

    @Test
    @DisplayName("the sequence numbers of a tag are merged into one interval")
    void mergesTheSequenceNumbersOfATag() {
        GtidSet set = new GtidSet();
        set.add("uuid:tag:1");
        set.add("uuid:tag:2");
        set.add("uuid:tag:4");
        assertEquals("uuid:tag:1-2:4", set.toSetString());
        set.add("uuid:tag:3");
        assertEquals("uuid:tag:1-4", set.toSetString());
    }

    @Test
    @DisplayName("the tags of a uuid are kept apart")
    void keepsTheTagsApart() {
        GtidSet set = new GtidSet();
        set.add("uuid:tag1:1");
        set.add("uuid:tag2:1");
        assertEquals("uuid:tag1:1:tag2:1", set.toSetString());
    }

    @Test
    @DisplayName("a set that holds tags is parsed")
    void parsesASetWithTags() {
        GtidSet set = new GtidSet();
        set.add("uuid1:1-5,uuid2:tag:7");
        assertEquals("uuid1:1-5,uuid2:tag:7", set.toSetString());
    }

    @Test
    @DisplayName("the tag applies to the sequence numbers that follow it")
    void theTagAppliesToTheSequenceNumbersThatFollowIt() {
        GtidSet set = new GtidSet();
        set.add("uuid:1-5:tag:7");
        assertEquals(
                "uuid:1-5:tag:7",
                set.toSetString(),
                "the transactions 1 to 5 have no tag, the transaction 7 has the tag");
    }

    @Test
    @DisplayName("a tag is put in lower case, like MySQL does")
    void theTagIsPutInLowerCase() {
        GtidSet set = new GtidSet();
        set.add("uuid:MyTag:7");
        assertEquals("uuid:mytag:7", set.toSetString());
    }

    @Test
    @DisplayName("a set that holds tags survives the round trip")
    void aSetWithTagsSurvivesTheRoundTrip() {
        GtidSet set = new GtidSet();
        set.add("uuid:1-5:tag:7");
        GtidSet again = new GtidSet();
        again.add(set.toSetString());
        assertEquals(
                "uuid:1-5:tag:7",
                again.toSetString(),
                "the set the capture asks the server for holds the tagged transaction: the server does not send it"
                        + " again");
    }

    @Test
    @DisplayName("a part of a set that is neither a tag nor a number is ignored")
    void ignoresAPartThatIsNeitherATagNorANumber() {
        GtidSet set = new GtidSet();
        set.add("uuid:not-a-number");
        set.add("uuid:1");
        assertEquals("uuid:1", set.toSetString());
    }
}
