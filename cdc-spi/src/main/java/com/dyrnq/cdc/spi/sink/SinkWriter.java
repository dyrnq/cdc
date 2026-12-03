package com.dyrnq.cdc.spi.sink;

import java.util.List;

/**
 * The landing side of the sink: it writes the changes into the destination.
 *
 * <p>This is the extension point of the destination: an implementation for Elasticsearch, a JDBC
 * database, Iceberg, StarRocks, ... only has to implement this interface. The consume loop, the
 * commit of the offsets, the retry and the horizontal concurrency are already in place and do not
 * have to be touched.
 *
 * <h2>The semantics</h2>
 *
 * <p><b>The batch</b>: the sink polls a batch of messages and hands it over in one call. An
 * implementation that writes one by one is fine, an implementation that writes the whole batch in
 * one statement (a bulk request) is faster. The order of the records inside the batch is the
 * order of the binlog.
 *
 * <p><b>At-least-once</b>: the offset of the consumer is committed only after {@link #write} has
 * returned without an error. A crash in between replays the batch, so an implementation has to be
 * <b>idempotent</b>: the natural way is an upsert by the primary key ({@link SinkRecord#key()}).
 *
 * <p><b>A failure is a failure of the whole batch</b>: when {@link #write} throws, the sink
 * retries the same batch in place (with a backoff) and does not commit the offset. An
 * implementation that landed a part of the batch before the failure therefore sees that part
 * twice — which is exactly why it has to be idempotent.
 *
 * <p><b>A failure that is permanent</b>: an implementation that can tell that a change will never
 * land (a value that is too long for the column, a constraint that is broken, a column that does
 * not exist) throws {@link NonRetryableException} with the change that cannot be landed. The sink
 * then applies its landing policy: it waits for an operator (the default, nothing is lost) or it
 * writes the change to the dead letter and goes on with the rest of the batch.
 *
 * <p><b>A change that is dropped</b>: an implementation that skips a change on purpose (its own
 * policy says so) reports it to the {@link SkippedRecordHandler} of its {@link SinkContext}, so
 * that the change is written to the dead letter: a change that is dropped has to be found again.
 *
 * <p><b>The DDL</b>: a DDL is a change like any other one ({@link SinkRecord#isDdl()}, the
 * statement is in {@link SinkRecord#ddl()}). An implementation that cannot apply it (a database
 * that does not accept the statement, a destination that only stores rows) can ignore it; an
 * implementation that has to keep the schema in sync with the source has to apply it.
 */
public interface SinkWriter extends AutoCloseable {

    /**
     * Lands a batch of changes.
     *
     * @param records the changes, in the order of the binlog; the list is never empty
     * @throws Exception when the landing fails: the sink retries the batch and does not commit
     *         the offset, so the batch is replayed after a restart
     */
    void write(List<SinkRecord> records) throws Exception;

    /**
     * Flushes the pending writes.
     *
     * <p>It is called when the sink shuts down, after the last batch has been landed. An
     * implementation that writes synchronously has nothing to do.
     *
     * @throws Exception when the flush fails
     */
    default void flush() throws Exception {
        // an implementation that writes synchronously has nothing to flush
    }

    @Override
    default void close() throws Exception {
        // an implementation without a resource has nothing to release
    }
}
