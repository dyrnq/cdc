package com.dyrnq.cdc.sink.es;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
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
 * <p><b>Two tables never share an index</b>: the name of an index is put in lower case and the
 * characters that Elasticsearch does not accept are replaced by an underscore, and that is not a
 * one to one mapping (the tables {@code T_Order} and {@code t_order} get the same name). The
 * name of the index carries therefore the identity of the table when the name of the table does
 * not survive that normalization (the option {@code index-disambiguation}), and the landing
 * refuses to write when two tables land in the same index all the same: the rows of one of them
 * would overwrite the rows of the other one.
 *
 * <p>The changes of a batch are grouped by index and sent in one bulk request per group (the
 * request is split when it is bigger than the option {@code bulk-size}). A bulk that holds an
 * error fails the whole batch, so the batch is retried and nothing is lost.
 *
 * <p><b>The failures of the items of a bulk are told apart</b>: a failure that is permanent (the
 * document does not fit the mapping of the index, a date that is not a date) is the failure of
 * one document, and the change is refused (a {@link NonRetryableException}), so that the policy
 * of the landing of the sink applies (it waits for an operator, or the change goes to the dead
 * letter and the rest of the batch lands). A failure that is not known to be permanent (the
 * cluster is busy, a shard is missing) is a transient one: the batch is retried and nothing is
 * lost.
 *
 * <p>The DDL of the source is <b>not</b> applied: an index has no table to alter. It is logged,
 * and the mapping of the index comes from the schema of the source instead.
 *
 * <p><b>The mapping of an index follows the source</b>: a table that gains a column has a
 * column that the mapping of the index does not know, and the cluster maps it by itself (a
 * decimal becomes a floating point number, and the digits of the value are lost). The columns
 * that the index does not have are added to its mapping, with the types that the creation of
 * the index uses, and the values are checked against the mapping that the cluster has. The
 * columns that the index has are not touched: the type of a field belongs to the index, and
 * the cluster refuses to change it.
 *
 * <p><b>The values are not rounded</b>: a big integer and a decimal are written with every digit
 * of them, and the type of the field of the index says how many of those digits the cluster
 * keeps. A value that the field cannot carry is <b>refused</b> (a
 * {@link NonRetryableException}), never written with a loss: the sink then applies its landing
 * policy (it waits for an operator, or it writes the change to the dead letter).
 */
public final class EsSinkWriter implements SinkWriter {

    private static final Logger LOG = Logger.getLogger(EsSinkWriter.class.getName());

    private final EsSinkOptions options;

    private final EsCluster client;

    /**
     * The indices that were created (or that were found) by this writer.
     */
    private final Set<String> indices = new HashSet<>();

    /**
     * The table of the source that every index belongs to.
     *
     * <p>Two tables of the source that land in the same index overwrite the documents of each
     * other: the identifier of a document is the key of the row, and the rows of two tables can
     * have the same key. The writer keeps the owner of every index it writes to, and refuses to
     * write when another table claims an index that belongs to one.
     */
    private final Map<String, Owner> owners = new HashMap<>();

    /**
     * The fields of the indices, by the name of the index: how the columns of the source are
     * carried by it.
     */
    private final Map<String, Map<String, EsField>> fields = new HashMap<>();

    /**
     * The schema of the source of every index.
     *
     * <p>The fields of an index are the truth about what the cluster does with the values, and
     * that truth changes when the source changes: a table that gains a column has a column that
     * the mapping of the index does not know, and the cluster maps it by itself (a decimal
     * becomes a floating point number, and the digits of the value are lost). The schema is
     * therefore kept, and the fields are read again when it changes.
     */
    private final Map<String, TableSchemaInfo> schemas = new HashMap<>();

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
        this(EsSinkOptions.from(context.options()));
    }

    /**
     * Opens the writer.
     *
     * @param options the options of the landing
     * @throws Exception when the client cannot be opened
     */
    EsSinkWriter(EsSinkOptions options) throws Exception {
        this(options, new EsClient(options));
    }

    /**
     * Opens the writer over a cluster.
     *
     * @param options the options of the landing
     * @param client  the cluster
     */
    EsSinkWriter(EsSinkOptions options, EsCluster client) {
        this.options = options;
        this.client = client;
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
            checkOwner(index, record);
            groups.computeIfAbsent(index, key -> new ArrayList<>()).add(record);
        }
        for (Map.Entry<String, List<SinkRecord>> group : groups.entrySet()) {
            land(group.getKey(), group.getValue());
        }
    }

    /**
     * Checks that the index of a change belongs to the table of the change.
     *
     * <p>Two tables of the source can land in the same index: the name of an index is put in
     * lower case and the characters that Elasticsearch does not accept are replaced by an
     * underscore, and that is not a one to one mapping (the tables {@code T_Order} and
     * {@code t_order} get the same name). The rows of the two tables would overwrite each other,
     * so the landing refuses them: nothing is lost, and the operator is told what to do.
     *
     * <p>Two tables that the operator put in the same index on purpose (the pattern of the
     * index does not tell them apart) are not refused: the operator asked for it.
     *
     * @param index  the name of the index of the change
     * @param record the change
     * @throws NonRetryableException when another table of the source owns the index
     */
    private void checkOwner(String index, SinkRecord record) {
        String source = record.database() + "." + record.table();
        String name = options.nameOf(record.database(), record.table());
        Owner owner = owners.putIfAbsent(index, new Owner(source, name));
        if (owner == null || owner.source().equals(source)) {
            return;
        }
        if (owner.name().equals(name)) {
            // the pattern of the index puts the two tables in the same index on purpose
            return;
        }
        throw new NonRetryableException(
                null,
                "Two tables of the source land in the same index of Elasticsearch, so the rows of one of them"
                        + " overwrite the rows of the other one: the index '" + index + "' is the index of '"
                        + owner.source() + "' and of '" + source + "'. The landing is refused, so that no row is lost."
                        + " Set the option 'index-disambiguation' of the Elasticsearch landing to 'always' (the name"
                        + " of the index then carries the identity of the table), or rename one of the tables of the"
                        + " source.");
    }

    /**
     * The table of the source that owns an index.
     *
     * @param source the table of the source (its database and its name)
     * @param name   the name of the index the operator asked for (the pattern with the
     *               placeholders replaced)
     */
    private record Owner(String source, String name) {}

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
        int size = options.bulkSize();
        for (int i = 0; i < records.size(); i += size) {
            List<SinkRecord> chunk = records.subList(i, Math.min(records.size(), i + size));
            StringBuilder body = new StringBuilder(chunk.size() * 256);
            // The number of the first action of every change: a change can carry two actions
            // (the document of the old identity is removed before the new one is written), so
            // the number of the item of the answer is the number of the action, not of the
            // change.
            List<Integer> actions = new ArrayList<>();
            int count = 0;
            for (SinkRecord record : chunk) {
                // The fields of the index are read for every change: the schema of the source
                // can change in the middle of a batch (a column that the source gained).
                Map<String, EsField> fields = fieldsOf(index, record);
                check(record, fields);
                actions.add(count);
                count += EsDocuments.append(body, index, record, options.includeMeta(), options.includeFts(), fields);
            }
            List<EsBulkFailure> failures = client.bulk(body.toString());
            if (!failures.isEmpty()) {
                throw failure(chunk, actions, failures);
            }
        }
    }

    /**
     * Turns the failures of a bulk into the failure of the landing.
     *
     * <p>A failure that is permanent (the document does not fit the mapping of the index, a date
     * that is not a date) is the failure of one document: the change is refused with a
     * {@link NonRetryableException}, so that the policy of the landing of the sink applies (the
     * change waits for an operator, or it goes to the dead letter and the rest of the batch
     * lands). A failure that is not known to be permanent (the cluster is busy, a shard is
     * missing) is transient: the batch is retried and nothing is lost.
     *
     * @param chunk    the changes of the request
     * @param actions  the number of the first action of every change
     * @param failures the failures of the items
     * @return the failure to throw
     */
    static Exception failure(List<SinkRecord> chunk, List<Integer> actions, List<EsBulkFailure> failures) {
        for (EsBulkFailure failure : failures) {
            if (!failure.permanent()) {
                // one of the failures is not known to be permanent: the batch is retried
                return new java.io.IOException("The bulk request of Elasticsearch failed: " + reasons(failures));
            }
        }
        EsBulkFailure broken = failures.get(0);
        SinkRecord record = recordOf(chunk, actions, broken.item());
        String subject =
                record == null ? "a change" : record.database() + "." + record.table() + " (key " + record.key() + ")";
        return new NonRetryableException(
                record, "The document of " + subject + " cannot be indexed: " + broken.type() + ": " + broken.reason());
    }

    /**
     * The reasons of the failures of a bulk, as a text.
     *
     * @param failures the failures of the items
     * @return the reasons
     */
    private static String reasons(List<EsBulkFailure> failures) {
        List<String> reasons = new ArrayList<>();
        for (EsBulkFailure failure : failures) {
            reasons.add(failure.type() + ": " + failure.reason());
        }
        return String.join(", ", reasons);
    }

    /**
     * The change an item of a bulk belongs to.
     *
     * <p>The actions of a change are contiguous and in the order of the changes, so the change
     * of an item is the last one whose first action comes before the item.
     *
     * @param chunk   the changes of the request
     * @param actions the number of the first action of every change
     * @param item    the number of the item of the answer
     * @return the change the item belongs to, {@code null} when it is not known
     */
    static SinkRecord recordOf(List<SinkRecord> chunk, List<Integer> actions, int item) {
        SinkRecord found = null;
        for (int i = 0; i < chunk.size(); i++) {
            if (actions.get(i) > item) {
                break;
            }
            found = chunk.get(i);
        }
        return found;
    }

    /**
     * The fields of an index: how the columns of the source are carried by it.
     *
     * <p>An index that exists already keeps the mapping it has, so that mapping is the truth
     * about what the cluster does with the values: the values are checked against it. An index
     * that is created by this landing gets the mapping of the schema of the source.
     *
     * <p>The fields are read again when the schema of the source changes: a table that gained a
     * column has a column that the mapping of the index does not know, and the cluster maps it
     * by itself (a decimal becomes a floating point number, and the digits of the value are
     * lost). The mapping of the index is updated with the columns that it does not have, and the
     * values are checked against the mapping that the cluster has.
     *
     * @param index  the name of the index
     * @param record a change of the table (it carries the schema)
     * @return the fields, by the name of the column
     * @throws Exception when the index cannot be read or created
     */
    private Map<String, EsField> fieldsOf(String index, SinkRecord record) throws Exception {
        TableSchemaInfo schema = record.schema();
        Map<String, EsField> known = fields.get(index);
        if (known != null && (schema == null || schema.equals(schemas.get(index)))) {
            // the schema of the source did not change: the fields of the index are still the truth
            return known;
        }
        Map<String, EsField> found = known == null ? open(index, schema) : refresh(index, schema);
        indices.add(index);
        fields.put(index, found);
        schemas.put(index, schema);
        return found;
    }

    /**
     * The fields of an index that this landing meets for the first time.
     *
     * <p>An index that exists already keeps the mapping it has: that mapping is the truth about
     * what the cluster does with the values, and the columns that the source gained are added to
     * it. An index that does not exist is created with the mapping of the schema of the source.
     *
     * @param index  the name of the index
     * @param schema the schema of the source
     * @return the fields, by the name of the column
     * @throws Exception when the index cannot be read or created
     */
    private Map<String, EsField> open(String index, TableSchemaInfo schema) throws Exception {
        if (client.exists(index)) {
            LOG.info("The index " + index + " exists: its mapping is used as it is");
            return refresh(index, schema);
        }
        if (!options.autoCreate()) {
            throw new java.io.IOException("The index " + index + " does not exist and the option 'auto-create' is off");
        }
        String mapping = EsMapping.of(schema, options.includeMeta(), options.decimalHandling());
        LOG.info("The index " + index + " does not exist, it is created: " + mapping);
        client.create(index, mapping);
        return EsMapping.fields(schema, options.decimalHandling());
    }

    /**
     * The fields of an index whose source gained columns.
     *
     * <p>The mapping of the index is updated with the columns that it does not have, with the
     * same types as at the creation of the index: the cluster maps a decimal that it does not
     * know to a floating point number, and the digits of the value are lost. The columns that the
     * index has are not touched: the type of a field belongs to the index, and the cluster
     * refuses to change it.
     *
     * @param index  the name of the index
     * @param schema the schema of the source
     * @return the fields, by the name of the column
     * @throws Exception when the index cannot be read
     */
    private Map<String, EsField> refresh(String index, TableSchemaInfo schema) throws Exception {
        // The mapping of the index is the truth about what the cluster does with the values.
        Map<String, EsField> found = EsMapping.fieldsOf(client.mapping(index));
        List<ColumnSchema> missing = EsMapping.missing(schema, found.keySet());
        if (!missing.isEmpty()) {
            String body = EsMapping.update(missing, options.decimalHandling());
            try {
                client.updateMapping(index, body);
                LOG.info("The mapping of the index " + index + " is updated with the columns of the source: " + body);
                // the mapping of the index is read again: it is the truth
                found = EsMapping.fieldsOf(client.mapping(index));
            } catch (Exception e) {
                // The mapping cannot be updated: the values of the new columns are checked
                // against the types that the cluster gives them, so that a value that the
                // cluster would round is refused.
                LOG.warning("The mapping of the index " + index + " cannot be updated: " + e.getMessage());
            }
        }
        // The columns that the mapping does not have (the update failed): the cluster maps them
        // by itself, and it maps a decimal to a floating point number.
        if (schema != null) {
            for (ColumnSchema column : schema.columns()) {
                found.putIfAbsent(column.name(), EsMapping.dynamicField(column));
            }
        }
        return found;
    }

    /**
     * Checks that the values of a change are carried by the index without a loss.
     *
     * <p>A value that the type of the field cannot carry is refused: the cluster would round
     * it, and a rounded value is a value nobody can trust any more.
     *
     * @param record the change
     * @param fields the fields of the index
     * @throws NonRetryableException when a value of the change cannot be carried
     */
    private void check(SinkRecord record, Map<String, EsField> fields) {
        TableSchemaInfo schema = record.schema();
        if (schema == null) {
            return;
        }
        for (Map.Entry<String, Object> entry : record.row().entrySet()) {
            EsField field = fields.get(entry.getKey());
            if (field == null) {
                continue;
            }
            String failure = field.failure(entry.getValue());
            if (failure != null) {
                throw new NonRetryableException(
                        record,
                        "The column '" + entry.getKey() + "' of " + record.database() + "." + record.table()
                                + " cannot be carried by the field '" + field.type() + "' of the index: " + failure);
            }
        }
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
