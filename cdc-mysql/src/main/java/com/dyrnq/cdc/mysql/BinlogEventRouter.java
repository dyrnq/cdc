package com.dyrnq.cdc.mysql;

import java.io.Serializable;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.KeyEncoder;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XAPrepareEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;

/**
 * Routing from a binlog event to a change record.
 *
 * <p>Responsibilities:
 * <ul>
 *     <li>recognize the transaction boundaries (GTID / BEGIN to XID / COMMIT) and flush the
 *         records of a transaction as a whole;</li>
 *     <li><b>the XA transactions</b>: an XA transaction is spread over the binlog (the rows of
 *         it are written by its branch, it is committed by a later statement). Its rows wait in
 *         a buffer of their own until it is committed, and they are thrown away when it is
 *         rolled back: a rolled back row never reaches the downstream, and the rows of two XA
 *         transactions (or of an XA transaction and of a plain one) are never mixed;</li>
 *     <li>recognize a DDL, produce an {@code op=4} record and invalidate the schema cache of the
 *         corresponding table;</li>
 *     <li><b>schema guard</b>: when the columns of the TABLE_MAP are not the columns of the table
 *         schema in the cache, rebuild the schema from the binlog (the binlog carries the columns
 *         of its own position); if that is not possible, invalidate and reload the schema; if it
 *         still does not match after the reload, the rows of the position <b>cannot be decoded</b>:
 *         they are not consumed (the capture cuts the connection and reads the transaction again,
 *         see {@link UndecodableRowException}), and misaligned data is never emitted either. A
 *         source that does not answer is not a mismatch: the rows cannot be decoded at all, so
 *         they are not consumed either (the capture cuts the connection and reads them again, see
 *         {@link SchemaUnavailableException}).</li>
 *     <li><b>row image guard</b>: when the source does not send the whole row
 *         ({@code binlog_row_image=MINIMAL}), the columns that did not change are not in the image
 *         of the row, and their value is not known. Such a row is <b>not published</b>: the sink
 *         would write the columns that are not in the image as NULL and overwrite the values of
 *         the destination. The row is not consumed either (the capture cuts the connection and
 *         reads the transaction again, see {@link UndecodableRowException}).</li>
 *     <li><b>the key of the message</b>: the identity of the row. It is encoded by
 *         {@link KeyEncoder}, so that two different rows never have the same key (a plain join
 *         of the values of a composite key cannot do that: a value that holds the separator
 *         makes the keys of two rows identical).</li>
 * </ul>
 */
public class BinlogEventRouter {

    private static final Logger LOG = Logger.getLogger(BinlogEventRouter.class.getName());

    /**
     * The number of the columns that are named in the log when a row does not carry the whole
     * image of the row.
     */
    private static final int MAX_DESCRIBED_COLUMNS = 8;

    private final MySqlSourceConfig config;

    private final TableMapRegistry tableMaps;

    private final TableSchemaCache schemaCache;

    private final RowDecoder rowDecoder = new RowDecoder();

    private final TransactionAssembler tx;

    private final AtomicLong schemaMismatch = new AtomicLong();

    /**
     * The rows that could not be decoded.
     *
     * <p>They are not skipped: the capture is blocked on them and reads them again (the offset
     * does not move past them), so this is the number of the attempts, not the number of the
     * lost rows.
     */
    private final AtomicLong blockedRows = new AtomicLong();

    private final AtomicLong recordCount = new AtomicLong();

    /**
     * The schema of the position, per table.
     *
     * <p>It is built when the schema of the source does not match the binlog, and it is the same
     * for every row of that position: it is kept here so that the rows of a table whose schema
     * does not match (a table with an invisible column, for instance) do not build it again and
     * again.
     */
    private final Map<String, PositionSchema> positionSchemas = new ConcurrentHashMap<>();

    private volatile String binlogFile;

    private volatile long lastPosition;

    private volatile long lastEventTs;

    private volatile String currentGtid = "";

    /**
     * The GTIDs of the transactions that have been committed.
     *
     * <p>It is the position of the GTID mode: the server sends the transactions that are not in the
     * set, so the set is what a reconnect has to ask for.
     */
    private final GtidSet executedGtids = new GtidSet();

    /**
     * The GTID of the transaction that is being read.
     *
     * <p>It only enters {@link #executedGtids} when the transaction is committed: a transaction
     * that was interrupted has to be read again after a reconnect.
     */
    private volatile String pendingGtid = "";

    /**
     * The position where the current transaction started (the GTID event, or the BEGIN when there
     * is no GTID event).
     *
     * <p>It is the position a reconnect has to use when the connection breaks in the middle of a
     * transaction: the transaction is read again from its beginning, so that it is not cut in half.
     */
    private volatile String txStartFile;

    private volatile long txStartPosition;

    /**
     * The XA transactions that are not committed yet, by their identity.
     *
     * <p>An XA transaction is spread over the binlog: the rows of it are written by its branch
     * and it is committed (or rolled back) by a later statement. The rows wait in the buffer of
     * the transaction until then, so that a transaction that is rolled back never reaches the
     * downstream, and so that the rows of two XA transactions are never mixed.
     */
    private final Map<String, XaTransaction> xaTransactions = new LinkedHashMap<>();

    /**
     * The identity of the XA transaction whose branch is being written.
     *
     * <p>It is empty when the rows that come belong to a plain transaction.
     */
    private volatile String currentXaKey = "";

    public BinlogEventRouter(MySqlSourceConfig config, TableMapRegistry tableMaps, TableSchemaCache schemaCache) {
        this.config = config;
        this.tableMaps = tableMaps;
        this.schemaCache = schemaCache;
        // The buffer of a transaction holds the whole transaction, so it is the memory of the
        // capture that depends on it: the limit stops the capture on a transaction that is
        // bigger than that (instead of letting it die with an OutOfMemoryError).
        this.tx = new TransactionAssembler(config.getMaxTransactionBytes());
        // The GTIDs of the start set are already executed: they belong to the position from the
        // first event on, so a reconnect asks the server for the transactions that are not in
        // them (and the offset storage carries them too).
        this.executedGtids.add(config.getGtidSet());
    }

    /**
     * Routes one binlog event.
     *
     * @param event the binlog event
     * @return the change records produced by that event (usually 0 or 1)
     * @throws UndecodableRowException when the rows of the event cannot be decoded: they must
     *     not be consumed, so the position does not move past them and the event is read again
     * @throws TransactionTooLargeException when the transaction is bigger than the limit of the
     *     capture: it must not be consumed either, so the position does not move past it
     */
    public List<CdcRecord> route(Event event) {
        List<CdcRecord> out = new ArrayList<>();
        EventHeaderV4 header = (EventHeaderV4) event.getHeader();
        EventType type = header.getEventType();
        // The data of the events such as TABLE_MAP is wrapped by the connector into an
        // EventDataWrapper, the wrapper has to be peeled off first
        EventData data = EventDeserializer.EventDataWrapper.internal(event.getData());
        // The connector's EventHeaderV4Deserializer already multiplied the seconds of the binlog
        // header by 1000, do not multiply again here - otherwise cdc.ts would become microseconds
        long ts = header.getTimestamp();

        try {
            switch (type) {
                case ROTATE:
                    binlogFile = ((RotateEventData) data).getBinlogFilename();
                    break;
                case GTID:
                    // Only tag, do not open a transaction - the reason is in the class comment of
                    // TransactionAssembler
                    currentGtid = ((GtidEventData) data).getGtid();
                    pendingGtid = currentGtid;
                    markTxStart(header);
                    break;
                case GTID_TAGGED:
                    // MySQL 8.4 replaces the GTID event of a tagged transaction (SET
                    // GTID_NEXT='AUTOMATIC:tag') with a GTID_TAGGED event: the transaction is an
                    // ordinary one, only its GTID carries a tag. It is handled like a GTID, so
                    // that the transaction is executed when it is committed (the server must not
                    // send it again after a reconnect).
                    currentGtid = ((GtidTaggedEventData) data).getGtid();
                    pendingGtid = currentGtid;
                    markTxStart(header);
                    break;
                case ANONYMOUS_GTID:
                    // With gtid_mode=OFF, MySQL 8.0 also writes an "anonymous GTID" event
                    // (event type 34).
                    // The connector registers no deserializer for it, so event.getData() is null;
                    // here we only look at the event type.
                    currentGtid = "";
                    pendingGtid = "";
                    markTxStart(header);
                    break;
                case QUERY:
                    handleQuery((QueryEventData) data, header, ts, out);
                    break;
                case XID:
                    out.addAll(commitTransaction());
                    break;
                case XA_PREPARE:
                    handleXaPrepare((XAPrepareEventData) data);
                    break;
                case WRITE_ROWS:
                case EXT_WRITE_ROWS:
                    handleWrite((WriteRowsEventData) data, header, ts, out);
                    break;
                case UPDATE_ROWS:
                case EXT_UPDATE_ROWS:
                case PARTIAL_UPDATE_ROWS_EVENT:
                    handleUpdate((UpdateRowsEventData) data, header, ts, out);
                    break;
                case DELETE_ROWS:
                case EXT_DELETE_ROWS:
                    handleDelete((DeleteRowsEventData) data, header, ts, out);
                    break;
                case TRANSACTION_PAYLOAD:
                    handleTransactionPayload();
                    break;
                default:
                    break;
            }
        } catch (UndecodableRowException e) {
            // The rows of this event cannot be decoded: the transaction is not complete, so the
            // records that were decoded until now are dropped. The position does not move (the
            // line below is not reached), so the transaction is read again from its beginning.
            resetBuffers();
            throw e;
        } catch (CompressedTransactionException e) {
            // The transaction is not complete either: the records that were decoded until now are
            // dropped, and the position does not move (the line below is not reached), so the
            // transaction is read again from its beginning.
            resetBuffers();
            throw e;
        } catch (TransactionTooLargeException e) {
            // The transaction does not fit in the memory of the capture: the records that were
            // decoded until now are dropped, and the position does not move (the line below is
            // not reached), so the transaction is read again from its beginning - as long as it
            // does not fit, it is not consumed.
            resetBuffers();
            throw e;
        }

        lastPosition = header.getNextPosition();
        lastEventTs = ts;
        return out;
    }

    private void handleQuery(QueryEventData query, EventHeaderV4 header, long ts, List<CdcRecord> out) {
        String sql = query.getSql();
        if (sql == null) {
            return;
        }
        String trimmed = sql.trim();
        // The XA statements come first: they are the boundaries of an XA transaction, and they
        // are not the boundaries of a plain transaction
        XaCommand xa = XaCommand.parse(trimmed);
        if (xa != null) {
            handleXa(xa, header, out);
            return;
        }
        if ("BEGIN".equalsIgnoreCase(trimmed)) {
            // Transaction start point: MySQL writes QUERY("BEGIN") for all row transactions
            markTxStart(header);
            out.addAll(tx.begin(currentGtid));
            return;
        }
        if ("COMMIT".equalsIgnoreCase(trimmed)) {
            out.addAll(commitTransaction());
            return;
        }
        if ("ROLLBACK".equalsIgnoreCase(trimmed)) {
            tx.rollback();
            closeTransaction();
            return;
        }
        DdlDetector.Kind kind = DdlDetector.kindOf(sql);
        if (kind == DdlDetector.Kind.NONE) {
            return;
        }
        if (kind == DdlDetector.Kind.OBJECT) {
            // A DDL that names no table (CREATE USER, CREATE VIEW, CREATE TRIGGER, CREATE
            // FUNCTION, CREATE PROCEDURE, CREATE EVENT ...) does not change the structure of a
            // table: it is not published, so that the destination never executes it. It used to
            // be published as a DDL of the database, and the sink applied it to the
            // destination - a CREATE USER of the source created a user of the destination.
            LOG.log(Level.FINE, "the DDL does not change a table, it is not published: " + sql);
            return;
        }

        String[] target = DdlDetector.targetOf(sql);
        if (target == null) {
            // The name of the table could not be read (a DROP INDEX without an ON): the DDL is
            // not published, because a DDL that names no table cannot be rewritten for the
            // destination either.
            LOG.log(Level.FINE, "the target of the DDL cannot be read, it is not published: " + sql);
            return;
        }
        // When the SQL does not name the database, fall back to the current database of the
        // session (the Query event carries db_name)
        String db = target[0] != null ? target[0] : nullSafe(query.getDatabase());
        String table = target[1];

        // A DDL has to go through the database / table filtering as well - otherwise
        // include-databases only filters the row events and the DDL of the other databases is
        // still published to the MQ (this really happened: when only the demo database is
        // captured, the CREATE DATABASE of the other databases ends up in flink.<other db>.ddl)
        if (!acceptDdl(db, table)) {
            return;
        }

        CdcRecord record = new CdcRecord(db, table, OpType.DDL);
        record.setRow(new LinkedHashMap<>());
        record.setDdl(sql);
        record.setGtid(currentGtid);
        record.setTs(ts);
        record.setOffset(new BinlogOffset(binlogFile, header.getPosition(), currentGtid, ts));

        if (tx.isOpen()) {
            // The DDL is inside an explicit transaction (BEGIN; ALTER ...; COMMIT):
            // it is committed together with the transaction
            tx.add(record);
        } else {
            // A DDL is implicitly committed: for a pure DDL MySQL only writes QUERY(DDL),
            // <b>there is no XID event after it</b>,
            // so it has to be produced right here, it cannot be put into the transaction buffer
            // (otherwise the commit point would never be reached and the DDL would be lost)
            out.add(record);
            recordCount.incrementAndGet();
            // The transaction of the DDL is committed too: its GTID belongs to the executed ones
            if (!pendingGtid.isEmpty()) {
                executedGtids.add(pendingGtid);
            }
            closeTransaction();
        }

        // After a DDL the column set of the table may have changed, so the schema cache has to be
        // invalidated, otherwise the rows are silently misaligned
        invalidateSchema(sql, db, table);
    }

    /**
     * Invalidates the schema cache of the tables a DDL changes.
     *
     * <p>A rename may change several tables at a time ({@code RENAME TABLE a TO b, c TO d}): the
     * cache of every table it names has to be invalidated, the old ones and the new ones. The
     * cache of a new name may hold the schema of an older table that had that name, and the rows
     * would then be decoded against the columns of that other table.
     *
     * @param sql   the statement of the DDL
     * @param db    the database of the table of the DDL
     * @param table the table of the DDL
     */
    private void invalidateSchema(String sql, String db, String table) {
        List<DdlDetector.RenameTarget> targets = DdlDetector.renameTargets(sql);
        if (targets.isEmpty()) {
            if (!db.isEmpty() && !table.isEmpty()) {
                schemaCache.invalidate(db, table);
            }
            return;
        }
        for (DdlDetector.RenameTarget target : targets) {
            String oldDb = target.db() != null ? target.db() : db;
            String newDb = target.newDb() != null ? target.newDb() : oldDb;
            if (!oldDb.isEmpty()
                    && target.oldTable() != null
                    && !target.oldTable().isEmpty()) {
                schemaCache.invalidate(oldDb, target.oldTable());
            }
            if (!newDb.isEmpty()
                    && target.newTable() != null
                    && !target.newTable().isEmpty()) {
                schemaCache.invalidate(newDb, target.newTable());
            }
        }
    }

    /**
     * Handles an XA statement of the binlog.
     *
     * <p>The rows of an XA transaction are not published when they are written: they wait in the
     * buffer of the transaction until it is committed ({@code XA COMMIT}), and they are thrown
     * away when it is rolled back ({@code XA ROLLBACK}). Every XA transaction has its own
     * buffer, so the rows of two XA transactions are never mixed, and the rows of an XA
     * transaction are never mixed with the rows of a plain transaction.
     *
     * @param command the statement
     * @param header  the header of the event that carries it
     * @param out     the records the statement produces
     */
    private void handleXa(XaCommand command, EventHeaderV4 header, List<CdcRecord> out) {
        switch (command.verb()) {
            case START:
                startXa(command, header);
                break;
            case END:
                endXa(command);
                break;
            case PREPARE:
                prepareXa(command.key());
                break;
            case COMMIT:
                commitXa(command.key(), out);
                break;
            case ROLLBACK:
                rollbackXa(command.key());
                break;
            default:
                break;
        }
    }

    /**
     * Opens an XA transaction: the rows that follow belong to it.
     *
     * @param command the statement
     * @param header  the header of the event that carries it
     */
    private void startXa(XaCommand command, EventHeaderV4 header) {
        XaTransaction xa = new XaTransaction(command.key(), config.getMaxTransactionBytes());
        // The transaction starts at the event that carries its GTID: the marker of the plain
        // transaction points at it. The XA START itself is the fallback when there is none.
        long position = txStartPosition > 0 ? txStartPosition : header.getPosition();
        String file = txStartFile != null ? txStartFile : currentFile();
        xa.start(file, position, currentGtid);
        xaTransactions.put(command.key(), xa);
        currentXaKey = command.key();
        // The rows of the XA transaction are not the rows of the plain transaction: the marker of
        // the plain transaction is released, the XA transaction has its own.
        txStartFile = null;
        txStartPosition = 0;
        LOG.info("the XA transaction " + command.key() + " starts");
    }

    /**
     * Ends the branch of an XA transaction: the rows of it are all written.
     *
     * @param command the statement
     */
    private void endXa(XaCommand command) {
        if (command.key().equals(currentXaKey)) {
            // The branch is over: the rows that come next belong to another transaction (the
            // events of a transaction are written one after the other, but the transactions
            // themselves are not).
            currentXaKey = "";
        }
    }

    /**
     * Marks an XA transaction as prepared.
     *
     * <p>The rows of the transaction are not published: the transaction is not committed yet. The
     * GTID of the transaction that carries the prepare is not executed either: the transaction
     * has to be read again after a reconnect, otherwise its rows would be lost.
     *
     * @param key the identity of the transaction
     */
    private void prepareXa(String key) {
        XaTransaction xa = xaTransactions.get(key);
        if (xa == null) {
            LOG.warning("the XA transaction " + key + " is prepared but the capture did not read its rows");
            return;
        }
        xa.prepared(pendingGtid);
        // The transaction that carries the prepare is over, but its GTID is not executed: the
        // transaction is not complete until it is committed.
        pendingGtid = "";
    }

    /**
     * Commits an XA transaction: its rows are published.
     *
     * @param key the identity of the transaction
     * @param out the records the transaction produces
     */
    private void commitXa(String key, List<CdcRecord> out) {
        XaTransaction xa = xaTransactions.remove(key);
        if (xa == null) {
            LOG.warning("the XA transaction " + key + " is committed but the capture did not read its rows:"
                    + " they are lost");
        } else {
            int rows = xa.assembler().pendingCount();
            out.addAll(xa.assembler().commit());
            // The transaction is complete: the GTID of the transaction that carried the prepare
            // is executed now, so that the server does not send it again.
            if (!xa.prepareGtid().isEmpty()) {
                executedGtids.add(xa.prepareGtid());
            }
            LOG.info("the XA transaction " + key + " is committed: " + rows + " rows");
        }
        commitXaStatement();
    }

    /**
     * Rolls an XA transaction back: its rows are thrown away.
     *
     * @param key the identity of the transaction
     */
    private void rollbackXa(String key) {
        XaTransaction xa = xaTransactions.remove(key);
        if (xa == null) {
            LOG.warning("the XA transaction " + key + " is rolled back but the capture did not read it");
        } else {
            // The rows of a rolled back transaction never reach the downstream
            int rows = xa.assembler().pendingCount();
            xa.assembler().rollback();
            // The transaction is over: the GTID of the transaction that carried the prepare is
            // executed now, so that the server does not send it again.
            if (!xa.prepareGtid().isEmpty()) {
                executedGtids.add(xa.prepareGtid());
            }
            LOG.info("the XA transaction " + key + " is rolled back: " + rows + " rows dropped");
        }
        commitXaStatement();
    }

    /**
     * The transaction that carries an {@code XA COMMIT} or an {@code XA ROLLBACK} is committed by
     * the statement itself: there is no {@code XID} event after it.
     *
     * <p>Its GTID is executed, and the marker of its beginning is forgotten.
     */
    private void commitXaStatement() {
        if (!pendingGtid.isEmpty()) {
            executedGtids.add(pendingGtid);
        }
        closeTransaction();
    }

    /**
     * Handles the {@code XA PREPARE} event of the binlog.
     *
     * <p>The event marks the transaction as prepared: its rows are not published, they wait for
     * the commit that comes later (or they are thrown away when the transaction is rolled
     * back).
     *
     * @param data the data of the event
     */
    private void handleXaPrepare(XAPrepareEventData data) {
        byte[] raw = data.getData() == null ? new byte[0] : data.getData();
        int gtridLength = Math.min(Math.max(data.getGtridLength(), 0), raw.length);
        int bqualLength = Math.min(Math.max(data.getBqualLength(), 0), raw.length - gtridLength);
        byte[] gtrid = Arrays.copyOfRange(raw, 0, gtridLength);
        byte[] bqual = Arrays.copyOfRange(raw, gtridLength, gtridLength + bqualLength);
        prepareXa(XaCommand.xidKey(data.getFormatID(), gtrid, bqual));
    }

    /**
     * Drops the records that were read until now: the transaction is not complete, so it is
     * read again from its beginning.
     */
    private void resetBuffers() {
        tx.reset();
        XaTransaction xa = xaTransactions.get(currentXaKey);
        if (xa != null) {
            xa.assembler().reset();
        }
    }

    /**
     * The filtering rules of a DDL: a table level DDL is filtered by database + table;
     * a database level DDL (without a target table) is filtered by database only.
     *
     * @param db    the database name
     * @param table the table name, may be empty
     * @return whether this DDL is produced
     */
    private boolean acceptDdl(String db, String table) {
        if (table == null || table.isEmpty()) {
            return config.acceptDatabase(db);
        }
        return config.accept(db, table);
    }

    private void handleWrite(WriteRowsEventData data, EventHeaderV4 header, long ts, List<CdcRecord> out) {
        TableMapEventData tableMap = tableMaps.find(data.getTableId());
        if (tableMap == null) {
            // The row cannot be decoded: it must not be consumed (the offset would move past
            // it), so the capture cuts the connection and reads the transaction again.
            throw undecodable(
                    "tableId=" + data.getTableId(), data.getRows().size(), "the TABLE_MAP of the table is missing");
        }
        try {
            for (Serializable[] row : data.getRows()) {
                emit(tableMap, row, OpType.INSERT, header, ts, out);
            }
        } catch (UndecodableRowException e) {
            // The whole event is blocked: the rows that come after the failed one cannot be
            // decoded either.
            blockedRows.addAndGet(data.getRows().size());
            throw e;
        }
    }

    private void handleUpdate(UpdateRowsEventData data, EventHeaderV4 header, long ts, List<CdcRecord> out) {
        TableMapEventData tableMap = tableMaps.find(data.getTableId());
        if (tableMap == null) {
            // The row cannot be decoded: it must not be consumed (the offset would move past
            // it), so the capture cuts the connection and reads the transaction again.
            throw undecodable(
                    "tableId=" + data.getTableId(), data.getRows().size(), "the TABLE_MAP of the table is missing");
        }
        try {
            for (Map.Entry<Serializable[], Serializable[]> entry : data.getRows()) {
                // The contract: an UPDATE produces op=2 (the image after the change) and the
                // image before the change, so that the sink can replace the row when its
                // identity changed (its primary key changed).
                emit(tableMap, entry.getKey(), entry.getValue(), OpType.UPDATE_AFTER, header, ts, out);
            }
        } catch (UndecodableRowException e) {
            // The whole event is blocked: the rows that come after the failed one cannot be
            // decoded either.
            blockedRows.addAndGet(data.getRows().size());
            throw e;
        }
    }

    private void handleDelete(DeleteRowsEventData data, EventHeaderV4 header, long ts, List<CdcRecord> out) {
        TableMapEventData tableMap = tableMaps.find(data.getTableId());
        if (tableMap == null) {
            // The row cannot be decoded: it must not be consumed (the offset would move past
            // it), so the capture cuts the connection and reads the transaction again.
            throw undecodable(
                    "tableId=" + data.getTableId(), data.getRows().size(), "the TABLE_MAP of the table is missing");
        }
        try {
            for (Serializable[] row : data.getRows()) {
                // A DELETE carries the before image
                emit(tableMap, row, OpType.DELETE, header, ts, out);
            }
        } catch (UndecodableRowException e) {
            // The whole event is blocked: the rows that come after the failed one cannot be
            // decoded either.
            blockedRows.addAndGet(data.getRows().size());
            throw e;
        }
    }

    /**
     * Refuses a compressed transaction.
     *
     * <p>The events of a compressed transaction are inside the event of the binlog (the type 40,
     * {@code TRANSACTION_PAYLOAD}), and the connector decodes them with its own deserializers: the
     * rows of the transaction would be decoded by other rules than the ones of this project (the
     * precision of the TIME and the DATETIME, for instance). The transaction is not consumed: the
     * capture is blocked on it (the position does not move past it) and reads it again when the
     * source stops compressing its transactions.
     *
     * @throws CompressedTransactionException always: the transaction cannot be read
     */
    private void handleTransactionPayload() {
        throw new CompressedTransactionException("the transaction is compressed (the source runs with"
                + " binlog_transaction_compression=ON), the capture cannot read it. Set"
                + " binlog_transaction_compression=OFF on the source (it needs no restart)");
    }

    /**
     * Counts the rows that cannot be decoded and builds the exception that stops the capture.
     *
     * @param table  the table whose rows cannot be decoded
     * @param rows   the number of the rows that cannot be decoded
     * @param reason why they cannot be decoded
     * @return the exception
     */
    private UndecodableRowException undecodable(String table, int rows, String reason) {
        blockedRows.addAndGet(rows);
        return new UndecodableRowException(table, reason);
    }

    private void emit(
            TableMapEventData tableMap,
            Serializable[] row,
            OpType op,
            EventHeaderV4 header,
            long ts,
            List<CdcRecord> out) {
        emit(tableMap, null, row, op, header, ts, out);
    }

    /**
     * Emits one change.
     *
     * @param tableMap the TABLE_MAP of the table of the change
     * @param before   the image of the row before the change, {@code null} when the change has
     *                 none (only an update has one)
     * @param row      the image of the row after the change
     * @param op       the type of the change
     * @param header   the header of the event
     * @param ts       the timestamp of the event
     * @param out      the records the change is added to
     */
    private void emit(
            TableMapEventData tableMap,
            Serializable[] before,
            Serializable[] row,
            OpType op,
            EventHeaderV4 header,
            long ts,
            List<CdcRecord> out) {
        String db = tableMap.getDatabase();
        String table = tableMap.getTable();
        if (!config.accept(db, table)) {
            return;
        }

        // The schema of the position cannot always be rebuilt: when it cannot, the row cannot be
        // decoded, so it must not be consumed (the offset would move past it) and the capture
        // cuts the connection and reads the transaction again.
        TableSchema schema = resolveSchema(db, table, tableMap);

        // The source does not send the whole row: the columns that did not change are not in the
        // image of the row, and their value is not NULL - it is simply not known. Publishing the
        // row would overwrite the columns that are not in the image with NULL in the destination,
        // so the row must not be consumed: the capture is blocked on it (the same path as a row
        // that cannot be decoded) and reads it again when the source sends the whole row.
        List<String> absent = rowDecoder.absentColumns(schema, row);
        if (!absent.isEmpty()) {
            throw new UndecodableRowException(
                    db + "." + table,
                    "the source does not send the whole row (binlog_row_image is not FULL): the column(s) "
                            + describeColumns(absent) + " are not in the image of the row, their value is not known"
                            + " (the source has to run with binlog_row_image=FULL)");
        }

        Map<String, Object> values = rowDecoder.decode(schema, tableMap, row);
        CdcRecord record = new CdcRecord(db, table, op);
        record.setRow(values);
        record.setKey(buildKey(schema, values));
        if (before != null) {
            // The image before the change: it tells the sink which row the change replaces, so
            // that a row whose identity changed is removed instead of being duplicated.
            Map<String, Object> beforeValues = rowDecoder.decodePresent(schema, tableMap, before);
            record.setBefore(beforeValues);
            record.setBeforeKey(buildBeforeKey(schema, beforeValues, beforeValues.size() == schema.size()));
        }
        // The body only carries the values of the row, so the schema (the types and the primary
        // key) travels in the header - the sink needs it to create the table of the destination
        // and to address a row by the names of its primary key columns
        record.setSchema(schema.toSchemaInfo());
        record.setTs(ts);

        if (!currentXaKey.isEmpty()) {
            // The row belongs to an XA transaction: it waits in the buffer of that transaction
            // until the transaction is committed (or it is thrown away when it is rolled back).
            XaTransaction xa = xaTransactions.get(currentXaKey);
            if (xa == null) {
                // The capture does not know the transaction (it started in the middle of it):
                // the row cannot be published on its own, it belongs to a transaction that is
                // not complete.
                LOG.warning("the row of " + db + "." + table + " belongs to the XA transaction " + currentXaKey
                        + " that the capture did not read: it is not published");
                return;
            }
            record.setGtid(xa.gtid().isEmpty() ? currentGtid : xa.gtid());
            record.setOffset(new BinlogOffset(binlogFile, header.getPosition(), record.getGtid(), ts));
            recordCount.incrementAndGet();
            xa.assembler().add(record);
            return;
        }

        record.setGtid(tx.gtid().isEmpty() ? currentGtid : tx.gtid());
        record.setOffset(new BinlogOffset(binlogFile, header.getPosition(), record.getGtid(), ts));

        recordCount.incrementAndGet();
        if (!tx.isOpen()) {
            // Fallback: when there is no QUERY("BEGIN") event (for instance a DDL such as
            // CREATE TABLE ... SELECT that is directly followed by the row events) an implicit
            // transaction is opened; the row events are still flushed as a whole at the XID
            markTxStart(header);
            out.addAll(tx.begin(currentGtid));
        }
        tx.add(record);
    }

    /**
     * Marks the position where the current transaction started.
     *
     * <p>Only the first event of a transaction marks it: the GTID event comes before the BEGIN, so
     * the BEGIN does not overwrite the position of the GTID event (the transaction has to be read
     * again from its very first event, otherwise the GTID of its records would be the one of the
     * previous transaction).
     *
     * @param header the header of the event that opens the transaction
     */
    private void markTxStart(EventHeaderV4 header) {
        if (txStartPosition > 0) {
            // the transaction is already marked
            return;
        }
        // the file is not known before the first ROTATE event, the position is the marker
        txStartFile = binlogFile;
        txStartPosition = header.getPosition();
    }

    /**
     * Commits the transaction that is being read.
     *
     * <p>The GTID of the transaction enters the set of the executed ones: the server must not send
     * it again after a reconnect.
     *
     * @return the records of the transaction
     */
    private List<CdcRecord> commitTransaction() {
        List<CdcRecord> out = tx.commit();
        if (!pendingGtid.isEmpty()) {
            executedGtids.add(pendingGtid);
        }
        closeTransaction();
        return out;
    }

    /**
     * Closes the transaction that is being read: its GTID is committed (or dropped) and the
     * position of its beginning is forgotten.
     */
    private void closeTransaction() {
        pendingGtid = "";
        txStartFile = null;
        txStartPosition = 0;
    }

    /**
     * Gets the table schema and applies the schema guard.
     *
     * @param db       the database name
     * @param table    the table name
     * @param tableMap the TABLE_MAP definition
     * @return the table schema
     * @throws SchemaUnavailableException when the source does not answer: the rows of the
     *     position cannot be decoded, so they must not be consumed
     * @throws UndecodableRowException when the schema of the position cannot be rebuilt and
     *     the schema of the source does not match the binlog: the rows of the position cannot
     *     be decoded, so they must not be consumed either
     */
    private TableSchema resolveSchema(String db, String table, TableMapEventData tableMap) {
        int binlogColumns = tableMap.getColumnTypes().length;
        TableSchema schema;
        // Why the schema of the position could not be rebuilt (the operator needs it to repair
        // the source: the column names of the position are what the rebuild needs).
        String reason = null;
        try {
            schema = schemaCache.get(db, table);
            if (BinlogSchema.matches(schema, tableMap)) {
                return schema;
            }
            // The schema of the source and the binlog do not match. The capture reads the events
            // of a position before a DDL (it resumed there), while the JDBC only knows the
            // schema of the table now: the source is ahead of the position (a column was added
            // after it) or behind it (a column was dropped after it). The binlog knows the
            // columns of that position, so the schema is rebuilt from them - otherwise the rows
            // of that window would be dropped and the data would be lost (the offset moves past
            // them).
            String key = db + "." + table;
            PositionSchema known = positionSchemas.get(key);
            if (known != null && known.tableMap == tableMap && known.source == schema) {
                // the schema of that position is already built
                return known.schema;
            }
            TableSchema rebuilt = BinlogSchema.from(schema, tableMap, schemaCache::charsetOf);
            if (rebuilt != null) {
                positionSchemas.put(key, new PositionSchema(tableMap, schema, rebuilt));
                LOG.info(
                        "the schema of the position is rebuilt: " + db + "." + table + " columnCount=" + binlogColumns);
                return rebuilt;
            }
            // Why the schema of the position could not be rebuilt: the operator needs it to
            // repair the source (the column names of the position are what the rebuild needs).
            reason = BinlogSchema.notRebuildable(schema, tableMap);
            // The schema is inconsistent (most of the time a DDL just ran):
            // invalidate it and reload it synchronously once
            schemaCache.invalidate(db, table);
            schema = schemaCache.get(db, table);
            if (BinlogSchema.matches(schema, tableMap)) {
                LOG.info("table schema refreshed: " + db + "." + table + " columnCount=" + binlogColumns);
                return schema;
            }
        } catch (SQLException e) {
            // The source does not answer: the schema of the table is unknown, so the rows of the
            // position cannot be decoded. They must not be consumed (dropping them would lose
            // the data: the offset moves past them), so the capture cuts the connection and
            // reads them again when the source answers.
            LOG.log(Level.WARNING, "failed to read the table schema: " + db + "." + table, e);
            throw new SchemaUnavailableException(db + "." + table, e);
        }
        // The schema of the position cannot be rebuilt and the schema of the source does not
        // match the binlog: the rows of this position cannot be decoded. They must not be
        // consumed (dropping them would lose the data: the offset moves past them), so the
        // capture cuts the connection and reads the transaction again.
        schemaMismatch.incrementAndGet();
        throw new UndecodableRowException(
                db + "." + table,
                "the table schema does not match the binlog: binlogColumnCount=" + binlogColumns
                        + " jdbcColumnCount=" + (schema == null ? -1 : schema.size())
                        + " reason=" + (reason == null ? "unknown" : reason));
    }

    /**
     * Builds the message key.
     *
     * <p>The key is the identity of the row: it is encoded by {@link KeyEncoder}, so that two
     * different rows never have the same key (a value that holds the separator of a plain join
     * would make the keys of two rows identical).
     *
     * @param schema the table schema
     * @param values the column values
     * @return the message key
     */
    private String buildKey(TableSchema schema, Map<String, Object> values) {
        switch (config.getKeyStrategy()) {
            case NONE:
                return null;
            case ALL:
                return KeyEncoder.encode(values.values());
            case PK:
            default:
                if (schema.getPrimaryKeys().isEmpty()) {
                    return KeyEncoder.encode(values.values());
                }
                List<Object> parts = new ArrayList<>();
                for (String pk : schema.getPrimaryKeys()) {
                    parts.add(values.get(pk));
                }
                return KeyEncoder.encode(parts);
        }
    }

    /**
     * Builds the key of the image before a change.
     *
     * <p>It is the key of the message, computed the same way, but out of the image before the
     * change. It is {@code null} when the key cannot be computed: the capture does not build
     * keys ({@code key-strategy=NONE}), or the image before the change does not carry the
     * columns the key is made of (a source that sends a partial image).
     *
     * @param schema   the schema of the table
     * @param before   the image before the change (the columns that are in it)
     * @param complete whether the image carries every column of the table
     * @return the key of the image before the change, {@code null} when it is not known
     */
    private String buildBeforeKey(TableSchema schema, Map<String, Object> before, boolean complete) {
        switch (config.getKeyStrategy()) {
            case NONE:
                return null;
            case ALL:
                // the key is the whole row: it can only be computed out of a complete image
                return complete ? KeyEncoder.encode(before.values()) : null;
            case PK:
            default:
                if (schema.getPrimaryKeys().isEmpty()) {
                    // the key is the whole row: it can only be computed out of a complete image
                    return complete ? KeyEncoder.encode(before.values()) : null;
                }
                List<Object> parts = new ArrayList<>();
                for (String pk : schema.getPrimaryKeys()) {
                    if (!before.containsKey(pk)) {
                        // the primary key of the row before the change is not known
                        return null;
                    }
                    parts.add(before.get(pk));
                }
                return KeyEncoder.encode(parts);
        }
    }

    private static String nullSafe(String s) {
        return s == null ? "" : s;
    }

    /**
     * The names of the columns, in a form that fits in a line of the log.
     *
     * <p>A table can have a hundred columns, and the log has to say which ones are missing
     * without being unreadable: the first ones are named, the rest is counted.
     *
     * @param columns the names of the columns
     * @return the names, separated with a comma
     */
    private static String describeColumns(List<String> columns) {
        int shown = Math.min(columns.size(), MAX_DESCRIBED_COLUMNS);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < shown; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(columns.get(i));
        }
        if (columns.size() > shown) {
            sb.append(" and ").append(columns.size() - shown).append(" more");
        }
        return sb.toString();
    }

    /**
     * @return the current binlog file name
     */
    public String binlogFile() {
        return binlogFile;
    }

    /**
     * The file of the binlog that is read.
     *
     * <p>The name of the file is only known after the first ROTATE event: the one of the
     * configuration is the right one until then.
     *
     * @return the name of the file
     */
    private String currentFile() {
        if (binlogFile != null && !binlogFile.isBlank()) {
            return binlogFile;
        }
        return config.getBinlogFilename();
    }

    /**
     * @return the current position (the position of the next event)
     */
    public long lastPosition() {
        return lastPosition;
    }

    /**
     * @return the timestamp of the most recent event (epoch millis)
     */
    public long lastEventTs() {
        return lastEventTs;
    }

    /**
     * @return the current GTID
     */
    public String currentGtid() {
        return currentGtid;
    }

    /**
     * The set of the GTIDs of the transactions that have been committed.
     *
     * <p>It is the position of the GTID mode: the server sends the transactions that are not in the
     * set, so a reconnect asks for this set. It contains the GTIDs of the start set (the ones that
     * were already executed when the capture started), they are executed too.
     *
     * @return the set in the format of MySQL, an empty string when GTID is not enabled
     */
    public String executedGtidSet() {
        return executedGtids.toSetString();
    }

    /**
     * The position to resume the stream from after a disconnection.
     *
     * <p>It is <b>not</b> the position the capture started from: a reconnect that goes back to the
     * start would read the whole stream again and publish everything twice.
     *
     * <p>It is the position of the beginning of the transaction that was being read (so that the
     * transaction is read again as a whole, and not cut in half), or the position of the last event
     * that was read when no transaction was open.
     *
     * @return the offset, or {@code null} when nothing was read yet
     */
    public BinlogOffset resumeOffset() {
        if (lastPosition <= 0) {
            // nothing was read yet: the capture starts from the position of the configuration
            return null;
        }
        String file = txStartFile != null ? txStartFile : binlogFile;
        if (file == null || file.isBlank()) {
            // the file is only known after the first ROTATE event; the one of the configuration is
            // the right one until then
            file = config.getBinlogFilename();
        }
        long position = txStartPosition > 0 ? txStartPosition : lastPosition;
        // An XA transaction that is not committed yet must not be skipped: its rows are in the
        // binlog of a transaction that the server does not send again (its GTID is not
        // executed), so the capture goes back to the beginning of the XA transaction.
        for (XaTransaction xa : xaTransactions.values()) {
            if (xa.file() == null) {
                continue;
            }
            if (isBefore(xa.file(), xa.position(), file, position)) {
                file = xa.file();
                position = xa.position();
            }
        }
        return new BinlogOffset(file, position, executedGtidSet(), lastEventTs);
    }

    /**
     * @return whether a position of a file is before another one
     */
    private static boolean isBefore(String file, long position, String otherFile, long otherPosition) {
        if (file.equals(otherFile)) {
            return position < otherPosition;
        }
        // the names of the files of the binlog are padded, so their order is the order of the
        // files themselves
        return file.compareTo(otherFile) < 0;
    }

    /**
     * Forgets the transaction that was being read when the connection broke.
     *
     * <p>The records that are still buffered are dropped: the transaction is read again from its
     * beginning after the reconnect, so they would be published twice.
     */
    public void resetTransaction() {
        if (tx.isOpen()) {
            tx.reset();
        }
        pendingGtid = "";
        // The XA transactions are read again from their beginning: the rows of a transaction
        // that is not committed yet are in the binlog of a transaction that the server sends
        // again.
        xaTransactions.clear();
        currentXaKey = "";
    }

    /**
     * @return the number of events dropped because of a schema mismatch
     */
    public long schemaMismatch() {
        return schemaMismatch.get();
    }

    /**
     * @return the number of the rows that could not be decoded (the capture is blocked on them)
     */
    public long blockedRows() {
        return blockedRows.get();
    }

    /**
     * @return the total number of produced records
     */
    public long recordCount() {
        return recordCount.get();
    }

    /**
     * The schema of a position, with the two things it was built from.
     *
     * <p>It stays valid as long as the TABLE_MAP event of the position and the schema of the
     * source are the same ones: a DDL replaces them both.
     */
    private static final class PositionSchema {

        private final TableMapEventData tableMap;

        private final TableSchema source;

        private final TableSchema schema;

        PositionSchema(TableMapEventData tableMap, TableSchema source, TableSchema schema) {
            this.tableMap = tableMap;
            this.source = source;
            this.schema = schema;
        }
    }
}
