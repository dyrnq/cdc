package com.dyrnq.cdc.sink.es;

/**
 * The failure of one item of a bulk request of Elasticsearch.
 *
 * <p>A bulk answers item by item: the request itself can succeed while some of the documents are
 * refused. The failure carries the number of the item, the type of the error (the way
 * Elasticsearch names it) and the reason of the refusal.
 *
 * <p>The number of the item is the number of the action in the request: the actions keep the
 * order of the changes, so the change that failed is known.
 *
 * @param item   the number of the item in the request
 * @param type   the type of the error, the way Elasticsearch names it
 * @param reason why the item was refused
 */
public record EsBulkFailure(int item, String type, String reason) {

    /**
     * Whether the failure is a permanent one: the document will never be accepted as it is.
     *
     * @return whether the failure is permanent
     */
    public boolean permanent() {
        return EsErrors.isPermanent(type, reason);
    }
}
