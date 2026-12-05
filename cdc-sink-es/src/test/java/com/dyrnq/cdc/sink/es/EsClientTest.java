package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the reading of the answer of a bulk request of Elasticsearch.
 *
 * <p>The answer holds one item per action, in the order of the actions: the number of the item is
 * the number of the action, so that the change that failed is known.
 */
class EsClientTest {

    @Test
    @DisplayName("a bulk that succeeds has no failure")
    void aBulkThatSucceeds() throws Exception {
        String answer = "{\"took\":30,\"errors\":false,\"items\":["
                + "{\"index\":{\"_index\":\"t_order\",\"_id\":\"1\",\"status\":201}},"
                + "{\"index\":{\"_index\":\"t_order\",\"_id\":\"2\",\"status\":201}}]}";
        assertTrue(EsClient.failures(answer).isEmpty(), "the bulk holds a failure");
    }

    @Test
    @DisplayName("the failures of the items carry the number of the item")
    void theFailuresOfTheItems() throws Exception {
        String answer = "{\"took\":30,\"errors\":true,\"items\":["
                + "{\"index\":{\"_index\":\"t_order\",\"_id\":\"1\",\"status\":201}},"
                + "{\"index\":{\"_index\":\"t_order\",\"_id\":\"2\",\"status\":400,\"error\":{"
                + "\"type\":\"document_parsing_exception\",\"reason\":\"failed to parse field [created_at]\"}}},"
                + "{\"index\":{\"_index\":\"t_order\",\"_id\":\"3\",\"status\":201}}]}";
        List<EsBulkFailure> failures = EsClient.failures(answer);
        assertEquals(1, failures.size(), "the number of the failures is not right");
        assertEquals(1, failures.get(0).item(), "the number of the item is not right");
        assertEquals("document_parsing_exception", failures.get(0).type());
        assertTrue(failures.get(0).permanent(), "a document that cannot be parsed is broken for good");
    }

    @Test
    @DisplayName("a delete that is refused is a failure too")
    void aDeleteThatIsRefused() throws Exception {
        String answer = "{\"errors\":true,\"items\":["
                + "{\"delete\":{\"_index\":\"t_order\",\"_id\":\"1\",\"status\":400,\"error\":{"
                + "\"type\":\"illegal_argument_exception\",\"reason\":\"argument [x] is not supported\"}}}]}";
        List<EsBulkFailure> failures = EsClient.failures(answer);
        assertEquals(1, failures.size(), "the number of the failures is not right");
        assertEquals(0, failures.get(0).item(), "the number of the item is not right");
        assertEquals("illegal_argument_exception", failures.get(0).type());
        assertFalse(failures.get(0).permanent(), "an illegal argument that is not about a field is transient");
    }

    @Test
    @DisplayName("a document that is not there is not a failure")
    void aDocumentThatIsNotThere() throws Exception {
        // The delete of a document that does not exist is answered with a 404 and no error: the
        // row is not there any more, which is what the delete wanted.
        String answer = "{\"errors\":false,\"items\":["
                + "{\"delete\":{\"_index\":\"t_order\",\"_id\":\"1\",\"status\":404,\"result\":\"not_found\"}}]}";
        assertTrue(EsClient.failures(answer).isEmpty(), "the delete of a document that is not there is not a failure");
    }

    @Test
    @DisplayName("an empty answer holds no failure")
    void anEmptyAnswer() throws Exception {
        assertTrue(EsClient.failures("").isEmpty(), "an empty answer holds a failure");
        assertTrue(EsClient.failures(null).isEmpty(), "an empty answer holds a failure");
    }
}
