package com.dyrnq.cdc.sink.es;

import java.io.IOException;
import java.util.List;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * The cluster of Elasticsearch: what the landing needs from it.
 *
 * <p>It is an interface so that the landing can be tested without a cluster: the tests of the
 * landing check what it sends to the cluster (the mapping it writes for a column that the
 * source gained, the values it refuses before sending them), and a cluster that is not there
 * would tell nothing about it.
 */
public interface EsCluster extends AutoCloseable {

    /**
     * Whether an index exists.
     *
     * @param index the name of the index
     * @return whether the index exists
     * @throws IOException when the cluster cannot be reached
     */
    boolean exists(String index) throws IOException;

    /**
     * The mapping of an index.
     *
     * @param index the name of the index
     * @return the mapping, as the cluster answers it
     * @throws IOException when the cluster cannot be reached
     */
    JsonNode mapping(String index) throws IOException;

    /**
     * Creates an index with its mapping.
     *
     * @param index the name of the index
     * @param body  the body of the request (the mapping)
     * @throws IOException when the index cannot be created
     */
    void create(String index, String body) throws IOException;

    /**
     * Adds the columns that the mapping of an index does not have.
     *
     * @param index the name of the index
     * @param body  the body of the request (the properties of the columns)
     * @throws IOException when the mapping cannot be updated
     */
    void updateMapping(String index, String body) throws IOException;

    /**
     * Sends a bulk request.
     *
     * @param body the body of the request (the NDJSON of the actions)
     * @return the failures of the items, empty when every item was accepted
     * @throws IOException when the request cannot be sent
     */
    List<EsBulkFailure> bulk(String body) throws IOException;

    @Override
    void close() throws IOException;
}
