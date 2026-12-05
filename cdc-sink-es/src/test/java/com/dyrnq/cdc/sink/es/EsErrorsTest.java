package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the classification of the errors of Elasticsearch.
 *
 * <p>The classification tells the failures that will never succeed (the document does not fit
 * the mapping of the index) from the ones that may succeed later (the cluster is busy). An error
 * that is not known is a transient one: it is better to wait than to drop a change.
 */
class EsErrorsTest {

    @Test
    @DisplayName("a document that does not fit the mapping is a permanent failure")
    void aDocumentThatDoesNotFitTheMapping() {
        assertTrue(
                EsErrors.isPermanent(
                        "document_parsing_exception",
                        "[1:22] failed to parse field [created_at] of type [date] in document with id '2'"),
                "a document that cannot be parsed is broken for good");
        assertTrue(
                EsErrors.isPermanent(
                        "mapper_parsing_exception", "object mapping for [a] tried to parse field [b] as object"),
                "a document that does not fit the mapping is broken for good");
    }

    @Test
    @DisplayName("a value that does not fit a field is a permanent failure")
    void aValueThatDoesNotFitAField() {
        assertTrue(
                EsErrors.isPermanent(
                        "illegal_argument_exception",
                        "failed to parse field [created_at] of type [date] with value [not a date]"),
                "a value that does not fit the type of the field is broken for good");
    }

    @Test
    @DisplayName("an illegal argument that is not about a field is a transient failure")
    void anIllegalArgumentThatIsNotAboutAField() {
        assertFalse(
                EsErrors.isPermanent("illegal_argument_exception", "argument [index] is not supported"),
                "an illegal argument that is not about the document may succeed later");
    }

    @Test
    @DisplayName("the failures of the cluster are transient ones")
    void theFailuresOfTheCluster() {
        assertFalse(EsErrors.isPermanent("es_rejected_execution_exception", "the queue of the cluster is full"));
        assertFalse(EsErrors.isPermanent("cluster_block_exception", "blocked by: read-only-allow-delete"));
        assertFalse(EsErrors.isPermanent("unavailable_shards_exception", "no shard is available"));
        assertFalse(EsErrors.isPermanent("version_conflict_engine_exception", "the document has changed"));
        assertFalse(EsErrors.isPermanent("too_many_requests", "the cluster is busy"));
    }

    @Test
    @DisplayName("an error that is not known is a transient failure")
    void anErrorThatIsNotKnown() {
        assertFalse(
                EsErrors.isPermanent("an_error_of_a_version_nobody_knows", "something new"),
                "an unknown error has to be treated as a transient one");
        assertFalse(EsErrors.isPermanent(null, "no type at all"), "an error without a type is a transient one");
    }
}
