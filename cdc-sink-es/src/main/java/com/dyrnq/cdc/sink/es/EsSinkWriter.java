package com.dyrnq.cdc.sink.es;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The landing of the changes in an Elasticsearch.
 *
 * <p>Every table of the source lands in an index of its own: the name of the index comes from
 * the option {@code index-pattern} ({@code {db}.{table}} by default). The identifier of a
 * document is the key of the message, so the same change always lands on the same document: the
 * landing is idempotent, as the at-least-once semantics of the sink require.
 *
 * <p>The changes of a batch are grouped by index and sent in one bulk request per group (the
 * request is split when it is bigger than the option {@code bulk-size}). A bulk that holds an
 * error fails the whole batch, so the batch is retried and nothing is lost.
 *
 * <p>The DDL of the source is <b>not</b> applied: an index has no table to alter. It is logged,
 * and the mapping of the index comes from the schema of the source instead.
 */
public final class EsSinkWriter implements SinkWriter {

    private static final Logger LOG = Logger.getLogger(EsSinkWriter.class.getName());

    private final EsSinkOptions options;

    private final EsClient client;

    /**
     * The indices that were created (or that were found) by this writer.
     */
    private final Set<String> indices = new HashSet<>();

    /**
     * The last table whose update could not be traced back to the document it replaces.
     *
     * <p>The warning about it is written once per table: the condition does not change from one
     * row to the other.
     */
    private String lastUnknownIdentity = "";

    /**
     * Opens the writer.
     *
     * @param context the context of the landing
     * @throws Exception when the client cannot be opened
     */
    public EsSinkWriter(SinkContext context) throws Exception {
        this.options = EsSinkOptions.from(context.options());
        this.client = new EsClient(options);
        LOG.info("The Elasticsearch landing is opened: " + options.describe());
    }

    @Override
    public void write(List<SinkRecord> records) throws Exception {
        Map<String, List<SinkRecord>> groups = new LinkedHashMap<>();
        for (SinkRecord record : records) {
            if (record.isDdl()) {
                LOG.info("The DDL of the source is not applied to Elasticsearch: " + record.ddl());
                continue;
            }
            if (record.op() == OpType.UPDATE_AFTER && EsDocuments.oldIdOf(record) == null) {
                // The document the update replaces cannot be identified: the document of the
                // destination is not replaced, the change is appended. It has to be said,
                // otherwise the index silently keeps a document that the source does not have
                // any more.
                warnUnknownIdentity(record);
            }
            String index = options.indexOf(record.database(), record.table());
            groups.computeIfAbsent(index, key -> new ArrayList<>()).add(record);
        }
        for (Map.Entry<String, List<SinkRecord>> group : groups.entrySet()) {
            land(group.getKey(), group.getValue());
        }
    }

    /**
     * Says that the document an update replaces could not be identified.
     *
     * @param record the change
     */
    private void warnUnknownIdentity(SinkRecord record) {
        String detail = record.database() + "." + record.table();
        if (detail.equals(lastUnknownIdentity)) {
            return;
        }
        lastUnknownIdentity = detail;
        LOG.warning("The document that the update replaces cannot be identified, so the change is appended and the"
                + " document of the index is not replaced: " + detail
                + ". The capture has to publish the image before the change (binlog_row_image=FULL),"
                + " and that image has to carry every column of the table.");
    }

    /**
     * Lands a group of changes that belong to the same index.
     *
     * @param index   the name of the index
     * @param records the changes, in the order of the binlog
     * @throws Exception when the changes cannot be landed
     */
    private void land(String index, List<SinkRecord> records) throws Exception {
        ensureIndex(index, records.get(0));
        int size = options.bulkSize();
        for (int i = 0; i < records.size(); i += size) {
            List<SinkRecord> chunk = records.subList(i, Math.min(records.size(), i + size));
            StringBuilder body = new StringBuilder(chunk.size() * 256);
            for (SinkRecord record : chunk) {
                EsDocuments.append(body, index, record, options.includeMeta(), options.includeFts());
            }
            client.bulk(body.toString());
        }
    }

    /**
     * Creates the index of a table when it does not exist yet.
     *
     * @param index  the name of the index
     * @param record the first change of the table (it carries the schema)
     * @throws Exception when the index cannot be created
     */
    private void ensureIndex(String index, SinkRecord record) throws Exception {
        if (!options.autoCreate() || indices.contains(index)) {
            return;
        }
        if (client.exists(index)) {
            indices.add(index);
            return;
        }
        String mapping = EsMapping.of(record.schema(), options.includeMeta());
        LOG.info("The index " + index + " does not exist, it is created: " + mapping);
        client.create(index, mapping);
        indices.add(index);
    }

    /**
     * The options of the landing.
     *
     * @return the options
     */
    public EsSinkOptions options() {
        return options;
    }

    @Override
    public void close() throws Exception {
        client.close();
    }
}
