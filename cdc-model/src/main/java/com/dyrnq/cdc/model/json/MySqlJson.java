package com.dyrnq.cdc.model.json;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A document of the <b>MySQL binary JSON</b> format.
 *
 * <p>That is the format MySQL stores a JSON column in: a type marker, then the value. It is not
 * the JSON text - it is a compact form that the server can read without parsing it again. The
 * capture hands the bytes of that format to the downstream (as a base64 string), so the reader
 * and the writer of this class have to be exact: the bytes that go out have to be the bytes that
 * MySQL itself would write.
 *
 * <p><b>What is kept of the original</b>: the <b>type marker of a scalar</b> (an integer of 16
 * bits stays a 16 bit integer, a double stays a double) and the <b>order of the members of an
 * object</b>. The order is the order of MySQL itself: the members are sorted by the length of
 * their name first and by their bytes second ({@code "s"} before {@code "k1"} before
 * {@code "arr"}). A document that is read and written again is therefore byte for byte the
 * document that was read.
 *
 * <p>The format itself is described in {@link MySqlJsonCodec}. The changes that MySQL writes
 * instead of a document (the partial update of a JSON column) are decoded by the capture, which
 * applies them to the document of the image before the change.
 */
public abstract class MySqlJson {

    /**
     * The type marker of a small object.
     */
    public static final int SMALL_OBJECT = 0x00;

    /**
     * The type marker of a large object.
     */
    public static final int LARGE_OBJECT = 0x01;

    /**
     * The type marker of a small array.
     */
    public static final int SMALL_ARRAY = 0x02;

    /**
     * The type marker of a large array.
     */
    public static final int LARGE_ARRAY = 0x03;

    /**
     * The type marker of a literal ({@code null}, {@code true}, {@code false}).
     */
    public static final int LITERAL = 0x04;

    /**
     * The type marker of a signed 16 bit integer.
     */
    public static final int INT16 = 0x05;

    /**
     * The type marker of an unsigned 16 bit integer.
     */
    public static final int UINT16 = 0x06;

    /**
     * The type marker of a signed 32 bit integer.
     */
    public static final int INT32 = 0x07;

    /**
     * The type marker of an unsigned 32 bit integer.
     */
    public static final int UINT32 = 0x08;

    /**
     * The type marker of a signed 64 bit integer.
     */
    public static final int INT64 = 0x09;

    /**
     * The type marker of an unsigned 64 bit integer.
     */
    public static final int UINT64 = 0x0A;

    /**
     * The type marker of a double.
     */
    public static final int DOUBLE = 0x0B;

    /**
     * The type marker of a string.
     */
    public static final int STRING = 0x0C;

    /**
     * The type marker of an opaque value (a value of a type that JSON does not know, such as a
     * decimal or a date).
     */
    public static final int OPAQUE = 0x0F;

    /**
     * The literal {@code null}.
     */
    public static final int LITERAL_NULL = 0;

    /**
     * The literal {@code true}.
     */
    public static final int LITERAL_TRUE = 1;

    /**
     * The literal {@code false}.
     */
    public static final int LITERAL_FALSE = 2;

    /**
     * The order of the members of an object: the length of the name first, its bytes second.
     *
     * <p>It is the order of MySQL itself, and it is not the order of a map: the name is compared
     * as UTF-8 bytes, so that the order does not depend on the way the name is held in memory.
     */
    public static final Comparator<String> KEY_ORDER = (left, right) -> {
        byte[] a = left.getBytes(StandardCharsets.UTF_8);
        byte[] b = right.getBytes(StandardCharsets.UTF_8);
        if (a.length != b.length) {
            return Integer.compare(a.length, b.length);
        }
        for (int i = 0; i < a.length; i++) {
            int diff = (a[i] & 0xFF) - (b[i] & 0xFF);
            if (diff != 0) {
                return diff;
            }
        }
        return 0;
    };

    /**
     * Whether this value is an object.
     *
     * @return whether this value is an object
     */
    public boolean isObject() {
        return false;
    }

    /**
     * Whether this value is an array.
     *
     * @return whether this value is an array
     */
    public boolean isArray() {
        return false;
    }

    /**
     * The JSON text of this value (the text that {@code CAST(column AS CHAR)} gives in MySQL).
     *
     * @return the JSON text
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        writeJson(sb);
        return sb.toString();
    }

    /**
     * Writes the JSON text of this value.
     *
     * @param out the buffer to write to
     */
    protected abstract void writeJson(StringBuilder out);

    /**
     * An object: a set of members, each of them a name and a value.
     *
     * <p>The members are kept in the order of MySQL (see {@link #KEY_ORDER}).
     */
    public static final class Obj extends MySqlJson {

        private final TreeMap<String, MySqlJson> members = new TreeMap<>(KEY_ORDER);

        @Override
        public boolean isObject() {
            return true;
        }

        /**
         * @return the names of the members, in the order of MySQL
         */
        public Collection<String> keys() {
            return members.keySet();
        }

        /**
         * @param key the name of a member
         * @return the value of the member, {@code null} when there is no such member
         */
        public MySqlJson get(String key) {
            return members.get(key);
        }

        /**
         * @param key the name of a member
         * @return whether the object has such a member
         */
        public boolean has(String key) {
            return members.containsKey(key);
        }

        /**
         * Adds a member (a member of the same name is replaced).
         *
         * @param key   the name of the member
         * @param value the value of the member
         */
        public void put(String key, MySqlJson value) {
            members.put(key, value);
        }

        /**
         * Removes a member.
         *
         * @param key the name of the member
         * @return the value of the member that was removed, {@code null} when there was none
         */
        public MySqlJson remove(String key) {
            return members.remove(key);
        }

        /**
         * @return the number of the members
         */
        public int size() {
            return members.size();
        }

        /**
         * The values of the members, in the order of MySQL.
         *
         * @return the values
         */
        public List<MySqlJson> values() {
            return new ArrayList<>(members.values());
        }

        /**
         * The names of the members, in the order of MySQL.
         *
         * @return the names
         */
        public List<String> names() {
            return new ArrayList<>(members.keySet());
        }

        @Override
        protected void writeJson(StringBuilder out) {
            out.append('{');
            boolean first = true;
            for (Map.Entry<String, MySqlJson> member : members.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                writeJsonString(out, member.getKey());
                out.append(':');
                member.getValue().writeJson(out);
            }
            out.append('}');
        }
    }

    /**
     * An array: a list of values.
     */
    public static final class Arr extends MySqlJson {

        private final List<MySqlJson> elements = new ArrayList<>();

        @Override
        public boolean isArray() {
            return true;
        }

        /**
         * @return the values of the array
         */
        public List<MySqlJson> elements() {
            return elements;
        }

        /**
         * @param index the position of an element
         * @return the element, {@code null} when the position is out of the array
         */
        public MySqlJson get(int index) {
            return index >= 0 && index < elements.size() ? elements.get(index) : null;
        }

        /**
         * Adds a value at the end of the array.
         *
         * @param value the value to add
         */
        public void add(MySqlJson value) {
            elements.add(value);
        }

        /**
         * Inserts a value at a position (the values behind it move one place further).
         *
         * @param index the position (a position behind the end of the array means the end)
         * @param value the value to insert
         */
        public void insert(int index, MySqlJson value) {
            elements.add(index < 0 ? 0 : Math.min(index, elements.size()), value);
        }

        /**
         * Removes the value at a position.
         *
         * @param index the position
         * @return the value that was removed, {@code null} when the position is out of the array
         */
        public MySqlJson removeAt(int index) {
            if (index < 0 || index >= elements.size()) {
                return null;
            }
            return elements.remove(index);
        }

        /**
         * @return the number of the values
         */
        public int size() {
            return elements.size();
        }

        @Override
        protected void writeJson(StringBuilder out) {
            out.append('[');
            for (int i = 0; i < elements.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                elements.get(i).writeJson(out);
            }
            out.append(']');
        }
    }

    /**
     * A scalar: a literal, a number, a string or an opaque value.
     *
     * <p>The value is kept as the bytes of the binary format, so that a document that is read
     * and written again is byte for byte the document that was read.
     */
    public static final class Scalar extends MySqlJson {

        private final int type;

        private final byte[] content;

        /**
         * Creates a scalar.
         *
         * @param type    the type marker of the value
         * @param content the bytes of the value (without the type marker)
         */
        public Scalar(int type, byte[] content) {
            this.type = type;
            this.content = content;
        }

        /**
         * @return the type marker of the value
         */
        public int type() {
            return type;
        }

        /**
         * @return the bytes of the value (without the type marker)
         */
        public byte[] content() {
            return content;
        }

        @Override
        protected void writeJson(StringBuilder out) {
            switch (type) {
                case LITERAL: {
                    int code = content[0] & 0xFF;
                    if (code == LITERAL_NULL) {
                        out.append("null");
                    } else if (code == LITERAL_TRUE) {
                        out.append("true");
                    } else {
                        out.append("false");
                    }
                    break;
                }
                case INT16:
                    out.append((long) (short) readShort(content, 0));
                    break;
                case UINT16:
                    out.append((long) readShort(content, 0) & 0xFFFFL);
                    break;
                case INT32:
                    out.append((long) readInt(content, 0));
                    break;
                case UINT32:
                    out.append(readInt(content, 0) & 0xFFFFFFFFL);
                    break;
                case INT64:
                    out.append(readLong(content, 0));
                    break;
                case UINT64:
                    out.append(Long.toUnsignedString(readLong(content, 0)));
                    break;
                case DOUBLE:
                    out.append(Double.longBitsToDouble(readLong(content, 0)));
                    break;
                case STRING:
                    writeJsonString(out, new String(string(content), StandardCharsets.UTF_8));
                    break;
                case OPAQUE:
                    out.append('"');
                    for (byte b : opaque(content)) {
                        out.append(String.format("%02x", b));
                    }
                    out.append('"');
                    break;
                default:
                    out.append("?");
                    break;
            }
        }
    }

    /**
     * Whether a literal code is {@code true} or {@code false} (and not {@code null}).
     *
     * @param code the literal code
     * @return whether the literal is a boolean
     */
    public static boolean literal(int code) {
        return code == LITERAL_TRUE || code == LITERAL_FALSE;
    }

    /**
     * The bytes of the string of a scalar of the type {@link #STRING} (without the length).
     *
     * @param content the bytes of the value
     * @return the bytes of the string
     */
    public static byte[] stringBytes(byte[] content) {
        return string(content);
    }

    private static byte[] string(byte[] content) {
        int[] pos = {0};
        int length = readLength(content, pos);
        byte[] out = new byte[length];
        System.arraycopy(content, pos[0], out, 0, length);
        return out;
    }

    private static byte[] opaque(byte[] content) {
        int[] pos = {1};
        int length = readLength(content, pos);
        byte[] out = new byte[length];
        System.arraycopy(content, pos[0], out, 0, length);
        return out;
    }

    /**
     * Reads the length of a value that is written with the variable length encoding of MySQL.
     *
     * <p>The encoding is the one of the network protocol: a byte below 251 is the length itself,
     * {@code 0xFC} is followed by two bytes, {@code 0xFD} by three and {@code 0xFE} by eight.
     *
     * @param data the bytes
     * @param pos  the position of the length (it is moved behind it)
     * @return the length
     */
    public static int readLength(byte[] data, int[] pos) {
        int first = data[pos[0]++] & 0xFF;
        if (first < 251) {
            return first;
        }
        if (first == 252) {
            int length = readShort(data, pos[0]);
            pos[0] += 2;
            return length;
        }
        if (first == 253) {
            int length = (data[pos[0]] & 0xFF) | (data[pos[0] + 1] & 0xFF) << 8 | (data[pos[0] + 2] & 0xFF) << 16;
            pos[0] += 3;
            return length;
        }
        long length = readLong(data, pos[0]);
        pos[0] += 8;
        if (length < 0 || length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("the length " + length + " does not fit in an int");
        }
        return (int) length;
    }

    private static int readShort(byte[] data, int pos) {
        return (data[pos] & 0xFF) | (data[pos + 1] & 0xFF) << 8;
    }

    private static int readInt(byte[] data, int pos) {
        return (data[pos] & 0xFF)
                | (data[pos + 1] & 0xFF) << 8
                | (data[pos + 2] & 0xFF) << 16
                | (data[pos + 3] & 0xFF) << 24;
    }

    private static long readLong(byte[] data, int pos) {
        return (long) readInt(data, pos) & 0xFFFFFFFFL | (long) readInt(data, pos + 4) << 32;
    }

    /**
     * Writes a string as the JSON text (the quotes around it included).
     *
     * @param out    the buffer to write to
     * @param value  the string
     */
    static void writeJsonString(StringBuilder out, String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"':
                    out.append("\\\"");
                    break;
                case '\\':
                    out.append("\\\\");
                    break;
                case '\n':
                    out.append("\\n");
                    break;
                case '\r':
                    out.append("\\r");
                    break;
                case '\t':
                    out.append("\\t");
                    break;
                case '\b':
                    out.append("\\b");
                    break;
                case '\f':
                    out.append("\\f");
                    break;
                default:
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                    break;
            }
        }
        out.append('"');
    }
}
