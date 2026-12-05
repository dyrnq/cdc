package com.dyrnq.cdc.mysql;

import java.util.EnumMap;
import java.util.Map;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.AnnotateRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.BinlogCheckpointEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.DeleteRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventHeaderV4Deserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.FormatDescriptionEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.GtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.GtidTaggedEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.IntVarEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidListEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.NullEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.PreviousGtidSetDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.QueryEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.RotateEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.RowsQueryEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.TableMapEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.TransactionPayloadEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.UpdateRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.WriteRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.XAPrepareEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.XidEventDataDeserializer;

/**
 * Builds an {@link EventDeserializer}.
 *
 * <p><b>Why we cannot simply do {@code new EventDeserializer()}</b>:
 * the row deserializers that ship with the connector have precision and encoding problems on
 * types such as TIME_V2 / DATETIME_V2 / VARCHAR (see {@link CellDecoder}). Replacing them means
 * assembling the deserializer registry ourselves.
 *
 * <p><b>The right way to assemble it</b>:
 * {@code EventDeserializer} has a public 4 argument constructor
 * {@code (EventHeaderDeserializer, EventDataDeserializer, Map<EventType,EventDataDeserializer>, Map<Long,TableMapEventData>)}.
 * It lets us:
 * <ul>
 *     <li>pass the deserializer registry explicitly (we can swap in the precise decoding versions);</li>
 *     <li><b>pass the TABLE_MAP table explicitly</b> - the very same instance is shared with the
 *         precise row deserializers, so that the row decoding can find the column types and
 *         metadata by tableId.</li>
 * </ul>
 *
 * <p><b>The pitfall</b>: the 4 argument constructor does <b>not</b> call
 * {@code registerDefaultEventDataDeserializers()}, so the deserializer of every standard event
 * has to be registered by hand (miss one and that event only yields an empty EventData).
 * The registration list of this class matches the connector's
 * {@code registerDefaultEventDataDeserializers()} item by item, the only difference being that
 * the three kinds of row events are replaced with the precise decoding versions.
 */
public final class EventDeserializerFactory {

    private EventDeserializerFactory() {}

    /**
     * Builds an {@link EventDeserializer}.
     *
     * @param tableMaps the TABLE_MAP table, the very same instance is shared with the
     *                  precise row deserializers
     * @return the deserializer
     */
    public static EventDeserializer create(Map<Long, TableMapEventData> tableMaps) {
        return create(tableMaps, PartialJsonMode.DIFF);
    }

    /**
     * Builds an {@link EventDeserializer}.
     *
     * @param tableMaps   the TABLE_MAP table, the very same instance is shared with the
     *                    precise row deserializers
     * @param partialJson what the deserializer does with a JSON column that the source writes as a
     *                    difference
     * @return the deserializer
     */
    public static EventDeserializer create(Map<Long, TableMapEventData> tableMaps, PartialJsonMode partialJson) {
        Map<EventType, EventDataDeserializer> deserializers = new EnumMap<>(EventType.class);

        deserializers.put(EventType.FORMAT_DESCRIPTION, new FormatDescriptionEventDataDeserializer());
        deserializers.put(EventType.ROTATE, new RotateEventDataDeserializer());
        deserializers.put(EventType.INTVAR, new IntVarEventDataDeserializer());
        deserializers.put(EventType.QUERY, new QueryEventDataDeserializer());
        // TABLE_MAP must use the standard implementation: EventDeserializer relies on it
        // to populate tableMapEventByTableId
        deserializers.put(EventType.TABLE_MAP, new TableMapEventDataDeserializer());
        deserializers.put(EventType.XID, new XidEventDataDeserializer());

        // --- Row events: swapped for the precise decoding versions ---
        WriteRowsEventDataDeserializer write = new PreciseWriteRowsDeserializer(tableMaps);
        UpdateRowsEventDataDeserializer update = new PreciseUpdateRowsDeserializer(tableMaps);
        DeleteRowsEventDataDeserializer delete = new PreciseDeleteRowsDeserializer(tableMaps);
        deserializers.put(EventType.WRITE_ROWS, write);
        deserializers.put(EventType.UPDATE_ROWS, update);
        deserializers.put(EventType.DELETE_ROWS, delete);

        // The EXT_* variants carry one more chunk of "extra information",
        // so they need their own instance with the switch turned on
        WriteRowsEventDataDeserializer extWrite = new PreciseWriteRowsDeserializer(tableMaps);
        extWrite.setMayContainExtraInformation(true);
        UpdateRowsEventDataDeserializer extUpdate = new PreciseUpdateRowsDeserializer(tableMaps);
        extUpdate.setMayContainExtraInformation(true);
        DeleteRowsEventDataDeserializer extDelete = new PreciseDeleteRowsDeserializer(tableMaps);
        extDelete.setMayContainExtraInformation(true);
        deserializers.put(EventType.EXT_WRITE_ROWS, extWrite);
        deserializers.put(EventType.EXT_UPDATE_ROWS, extUpdate);
        deserializers.put(EventType.EXT_DELETE_ROWS, extDelete);

        // The "partial" UPDATE event (the type 39): MySQL 8.0.21 and newer write it instead of
        // the ordinary UPDATE event when the server runs with
        // binlog_row_value_options=PARTIAL_JSON. Its image after the change starts with the
        // value options, so it needs a deserializer of its own.
        deserializers.put(
                EventType.PARTIAL_UPDATE_ROWS_EVENT, new PrecisePartialUpdateRowsDeserializer(tableMaps, partialJson));

        deserializers.put(EventType.ROWS_QUERY, new RowsQueryEventDataDeserializer());
        deserializers.put(EventType.GTID, new GtidEventDataDeserializer());
        // GTID_TAGGED (MySQL 8.4+ with gtid tagging): the tagged gtid of the transaction.
        deserializers.put(EventType.GTID_TAGGED, new GtidTaggedEventDataDeserializer());
        deserializers.put(EventType.PREVIOUS_GTIDS, new PreviousGtidSetDeserializer());
        deserializers.put(EventType.XA_PREPARE, new XAPrepareEventDataDeserializer());
        deserializers.put(EventType.ANNOTATE_ROWS, new AnnotateRowsEventDataDeserializer());
        deserializers.put(EventType.MARIADB_GTID, new MariadbGtidEventDataDeserializer());
        deserializers.put(EventType.BINLOG_CHECKPOINT, new BinlogCheckpointEventDataDeserializer());
        deserializers.put(EventType.MARIADB_GTID_LIST, new MariadbGtidListEventDataDeserializer());
        deserializers.put(EventType.TRANSACTION_PAYLOAD, new TransactionPayloadEventDataDeserializer());

        // The 4 argument constructor: the registry and the TABLE_MAP table are given explicitly
        return new EventDeserializer(
                new EventHeaderV4Deserializer(), new NullEventDataDeserializer(), deserializers, tableMaps);
    }
}
