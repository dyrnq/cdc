package com.dyrnq.cdc.sink.es;

import java.util.Set;

/**
 * The errors of Elasticsearch, and which of them are permanent.
 *
 * <p>The names of the errors are the ones of Elasticsearch itself: they are a convention of the
 * cluster and they change with its version. The rule is therefore <b>conservative</b>: an error
 * that is not known to be permanent is a transient one. The batch is then retried and nothing is
 * lost: it is better to wait than to drop a change that the cluster would have accepted.
 *
 * <p>The permanent errors are the ones that are about the document itself: the cluster will never
 * accept it as it is. A value that does not fit the type of a field (a date that is not a date)
 * is such an error too, as long as the error names the field it is about.
 */
final class EsErrors {

    /**
     * The errors that are about the document itself: the cluster will never accept it as it is.
     */
    private static final Set<String> PERMANENT = Set.of("mapper_parsing_exception", "document_parsing_exception");

    /**
     * The error of an argument the cluster does not accept.
     */
    private static final String ILLEGAL_ARGUMENT = "illegal_argument_exception";

    private EsErrors() {}

    /**
     * Whether the error is a permanent one.
     *
     * @param type   the type of the error, the way Elasticsearch names it
     * @param reason why the item was refused
     * @return whether the failure is permanent
     */
    static boolean isPermanent(String type, String reason) {
        if (type == null) {
            return false;
        }
        if (PERMANENT.contains(type)) {
            return true;
        }
        // An illegal argument is permanent when it is about a field of the document: the value
        // does not fit the type of the field (a date that is not a date), and it will not fit it
        // on the next attempt either. When it is about the request itself, it is transient: the
        // request may succeed later.
        return ILLEGAL_ARGUMENT.equals(type) && namesField(reason);
    }

    /**
     * Whether the reason of the error names a field of the document.
     *
     * @param reason why the item was refused
     * @return whether the reason names a field
     */
    private static boolean namesField(String reason) {
        return reason != null && reason.contains("field [");
    }
}
