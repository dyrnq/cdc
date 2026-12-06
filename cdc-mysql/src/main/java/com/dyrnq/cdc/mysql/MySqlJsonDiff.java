package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.json.MySqlJson;
import com.dyrnq.cdc.model.json.MySqlJsonCodec;

/**
 * The difference of a JSON document, the way MySQL writes it instead of the document itself.
 *
 * <p>A source that runs with {@code binlog_row_value_options=PARTIAL_JSON} does not always write
 * the whole document of a JSON column in the row image: when the change is small enough, it
 * writes <b>the difference</b> - "the value of this path is now that" - and the capture has to
 * rebuild the document out of the document of the image before the change and the difference.
 *
 * <p><b>The format</b> (the source of truth is {@code sql-common/json_diff.h} of MySQL): the
 * difference is a list of changes, and every change is
 * <ul>
 *     <li>one byte: the operation ({@code 0} replaces a value, {@code 1} inserts one,
 *         {@code 2} removes one);</li>
 *     <li>the path of the change: a length (the variable length encoding of MySQL) and the
 *         text of the path (see {@link MySqlJsonPath});</li>
 *     <li>the new value, for the operations that have one: a length (the same encoding) and the
 *         bytes of the value (the MySQL binary JSON of the value).</li>
 * </ul>
 * The length of the whole list is not part of the bytes that the capture reads: the row image
 * gives the length of the column, and the list fills it exactly.
 *
 * <p><b>The operations</b> have the meaning of the functions of MySQL:
 * <ul>
 *     <li>{@code REPLACE} is {@code JSON_REPLACE}: the path has to exist, its value is
 *         replaced;</li>
 *     <li>{@code INSERT} is {@code JSON_ARRAY_INSERT} for an element of an array (the value is
 *         put in front of it) and {@code JSON_INSERT} for a member of an object (the member is
 *         added, and the change is refused when the member is already there);</li>
 *     <li>{@code REMOVE} is {@code JSON_REMOVE}: the value of the path is removed.</li>
 * </ul>
 * A difference that does not fit the document it applies to is <b>refused</b> by MySQL (the
 * replica would be out of sync with the source). The capture refuses it too.
 */
public final class MySqlJsonDiff {

    /**
     * The operation of a change.
     */
    public enum Operation {
        /**
         * The value of the path is replaced.
         */
        REPLACE(0),
        /**
         * A value is inserted.
         */
        INSERT(1),
        /**
         * The value of the path is removed.
         */
        REMOVE(2);

        private final int code;

        Operation(int code) {
            this.code = code;
        }

        /**
         * @return the byte that MySQL writes for this operation
         */
        public int code() {
            return code;
        }

        /**
         * @param code the byte that MySQL writes
         * @return the operation
         * @throws IOException when the byte is not an operation
         */
        static Operation of(int code) throws IOException {
            for (Operation operation : values()) {
                if (operation.code == code) {
                    return operation;
                }
            }
            throw new IOException("the JSON difference has the unknown operation " + code);
        }
    }

    /**
     * One change of a difference.
     */
    public static final class Change {

        private final Operation operation;

        private final MySqlJsonPath path;

        private final MySqlJson value;

        Change(Operation operation, MySqlJsonPath path, MySqlJson value) {
            this.operation = operation;
            this.path = path;
            this.value = value;
        }

        /**
         * @return the operation of the change
         */
        public Operation operation() {
            return operation;
        }

        /**
         * @return the path of the change
         */
        public MySqlJsonPath path() {
            return path;
        }

        /**
         * @return the new value, {@code null} when the change removes a value
         */
        public MySqlJson value() {
            return value;
        }

        @Override
        public String toString() {
            return operation + " " + path + (value == null ? "" : " = " + value.toJson());
        }
    }

    private MySqlJsonDiff() {}

    /**
     * Reads the changes of a difference.
     *
     * @param bytes the bytes of the difference (the bytes of the column of the row image)
     * @return the changes
     * @throws IOException when the bytes are not a difference of this form
     */
    public static List<Change> decode(byte[] bytes) throws IOException {
        List<Change> changes = new ArrayList<>();
        int pos = 0;
        while (pos < bytes.length) {
            Operation operation = Operation.of(bytes[pos++] & 0xFF);
            int[] cursor = {pos};
            int lengthOfPath = MySqlJson.readLength(bytes, cursor);
            if (cursor[0] + lengthOfPath > bytes.length) {
                throw new IOException("the path of the JSON difference is truncated");
            }
            String path = new String(bytes, cursor[0], lengthOfPath, StandardCharsets.UTF_8);
            pos = cursor[0] + lengthOfPath;
            MySqlJson value = null;
            if (operation != Operation.REMOVE) {
                int[] valueCursor = {pos};
                int lengthOfValue = MySqlJson.readLength(bytes, valueCursor);
                if (valueCursor[0] + lengthOfValue > bytes.length) {
                    throw new IOException("the value of the JSON difference is truncated");
                }
                value = MySqlJsonCodec.read(bytes, valueCursor[0], lengthOfValue);
                pos = valueCursor[0] + lengthOfValue;
            }
            changes.add(new Change(operation, MySqlJsonPath.parse(path), value));
        }
        return changes;
    }

    /**
     * Applies the changes to a document.
     *
     * @param document the document the changes apply to (the document of the image before the
     *                 change)
     * @param changes  the changes
     * @return the document after the change
     * @throws IOException when a change does not fit the document (MySQL refuses such a change
     *                     too: the replica would be out of sync with the source)
     */
    public static MySqlJson apply(MySqlJson document, List<Change> changes) throws IOException {
        MySqlJson result = document;
        for (Change change : changes) {
            result = applyOne(result, change);
        }
        return result;
    }

    private static MySqlJson applyOne(MySqlJson document, Change change) throws IOException {
        List<MySqlJsonPath.Leg> legs = change.path().legs();
        if (legs.isEmpty()) {
            throw new IOException("the JSON difference has the path '" + change.path() + "', which points at"
                    + " the whole document");
        }
        MySqlJsonPath.Leg last = legs.get(legs.size() - 1);
        MySqlJson parent = document;
        for (int i = 0; i < legs.size() - 1; i++) {
            parent = step(parent, legs.get(i), change.path());
        }
        switch (change.operation()) {
            case REPLACE: {
                if (!has(parent, last)) {
                    throw new IOException("the JSON difference replaces the value of '" + change.path()
                            + "', but there is no such value in the document");
                }
                MySqlJson value = change.value();
                if (parent.isObject()) {
                    ((MySqlJson.Obj) parent).put(last.member(), value);
                } else {
                    ((MySqlJson.Arr) parent).elements().set(last.index(), value);
                }
                return document;
            }
            case INSERT: {
                if (parent.isObject()) {
                    if (!last.isMember()) {
                        throw new IOException("the JSON difference inserts the value of '" + change.path()
                                + "', but the value before it is not an object");
                    }
                    MySqlJson.Obj object = (MySqlJson.Obj) parent;
                    if (object.has(last.member())) {
                        throw new IOException("the JSON difference inserts the member '" + last.member()
                                + "', but the object has such a member already");
                    }
                    object.put(last.member(), change.value());
                } else if (parent.isArray()) {
                    if (last.isMember()) {
                        throw new IOException("the JSON difference inserts the value of '" + change.path()
                                + "', but the value before it is not an array");
                    }
                    ((MySqlJson.Arr) parent).insert(last.index(), change.value());
                } else {
                    throw new IOException("the JSON difference inserts the value of '" + change.path()
                            + "', but the value before it is neither an object nor an array");
                }
                return document;
            }
            case REMOVE: {
                if (parent.isObject()) {
                    if (!last.isMember()) {
                        throw new IOException("the JSON difference removes the value of '" + change.path()
                                + "', but the value before it is not an object");
                    }
                    MySqlJson.Obj object = (MySqlJson.Obj) parent;
                    if (!object.has(last.member())) {
                        throw new IOException("the JSON difference removes the member '" + last.member()
                                + "', but the object has no such member");
                    }
                    object.remove(last.member());
                } else if (parent.isArray()) {
                    if (last.isMember()) {
                        throw new IOException("the JSON difference removes the value of '" + change.path()
                                + "', but the value before it is not an array");
                    }
                    MySqlJson.Arr array = (MySqlJson.Arr) parent;
                    if (array.removeAt(last.index()) == null) {
                        throw new IOException("the JSON difference removes the element " + last.index()
                                + " of an array of " + array.size() + " elements");
                    }
                } else {
                    throw new IOException("the JSON difference removes the value of '" + change.path()
                            + "', but the value before it is neither an object nor an array");
                }
                return document;
            }
            default:
                throw new IOException("the JSON difference has the unknown operation " + change.operation());
        }
    }

    /**
     * Walks one step of a path.
     *
     * @param parent the value the step starts at
     * @param leg    the step
     * @param path   the whole path (for the message of the error)
     * @return the value the step points at
     * @throws IOException when the step does not fit the value
     */
    private static MySqlJson step(MySqlJson parent, MySqlJsonPath.Leg leg, MySqlJsonPath path) throws IOException {
        if (parent.isObject()) {
            if (!leg.isMember()) {
                throw new IOException("the JSON difference points at the element " + leg.index() + " of '" + path
                        + "', but the value before it is not an object");
            }
            MySqlJson value = ((MySqlJson.Obj) parent).get(leg.member());
            if (value == null) {
                throw new IOException("the JSON difference points at the member '" + leg.member() + "' of '" + path
                        + "', but the object has no such member");
            }
            return value;
        }
        if (parent.isArray()) {
            if (leg.isMember()) {
                throw new IOException("the JSON difference points at the member '" + leg.member() + "' of '" + path
                        + "', but the value before it is not an array");
            }
            MySqlJson value = ((MySqlJson.Arr) parent).get(leg.index());
            if (value == null) {
                throw new IOException("the JSON difference points at the element " + leg.index() + " of '" + path
                        + "', but the array has no such element");
            }
            return value;
        }
        throw new IOException("the JSON difference points at '" + path + "', but the value before it is"
                + " neither an object nor an array");
    }

    /**
     * Whether a value of a container exists.
     *
     * @param parent the container
     * @param leg    the step
     * @return whether the value exists
     */
    private static boolean has(MySqlJson parent, MySqlJsonPath.Leg leg) {
        if (parent.isObject()) {
            return leg.isMember() && ((MySqlJson.Obj) parent).has(leg.member());
        }
        if (parent.isArray()) {
            return !leg.isMember() && ((MySqlJson.Arr) parent).get(leg.index()) != null;
        }
        return false;
    }
}
