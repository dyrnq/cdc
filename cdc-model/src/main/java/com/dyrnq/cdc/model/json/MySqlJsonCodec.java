package com.dyrnq.cdc.model.json;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * The reader and the writer of the <b>MySQL binary JSON</b> format.
 *
 * <p><b>The format</b> (the source of truth is {@code sql-common/json_binary.h} of MySQL):
 * <ul>
 *     <li>a value is a <b>type marker</b> followed by the <b>content</b> of the value;</li>
 *     <li>the content of an object or of an array is
 *         {@code [count][size][entries][data]}: the number of the members, the number of bytes
 *         of the content, the entries of the members and the data of the members;</li>
 *     <li>the entries of an object are the entries of the names (an offset and a length) and
 *         then the entries of the values (a type marker and an offset);</li>
 *     <li>the offsets are relative to the <b>start of the content</b> (that is, behind the type
 *         marker), and the type marker of a value that is not held by the entry itself lives in
 *         the entry of its parent - the offset points at the content of the value, not at its
 *         type marker;</li>
 *     <li>a small object holds its names and its values in entries of 16 bits, a large one in
 *         entries of 32 bits; a container is large when its content does not fit in 16 bits;</li>
 *     <li>a few values are small enough to be held by the entry of their parent: the literals,
 *         the 16 bit integers and (in a large container) the 32 bit integers.</li>
 * </ul>
 *
 * <p><b>The writer</b> keeps the promises of the format: the members of an object are sorted the
 * way MySQL sorts them (see {@link MySqlJson#KEY_ORDER}), the type marker of a scalar is the one
 * that was read, and a container that does not fit in 16 bits is written as a large one. A
 * document that is read and written again is therefore byte for byte the document that was read.
 */
public final class MySqlJsonCodec {

    private MySqlJsonCodec() {}

    /**
     * Reads a document.
     *
     * @param data   the bytes
     * @param offset the position of the document in the bytes
     * @param length the length of the document
     * @return the document
     * @throws IOException when the bytes are not a document of this format
     */
    public static MySqlJson read(byte[] data, int offset, int length) throws IOException {
        if (length < 1) {
            throw new IOException("the JSON value is empty");
        }
        if (offset < 0 || length > data.length - offset) {
            throw new IOException("the JSON value does not fit in " + data.length + " bytes");
        }
        int type = data[offset] & 0xFF;
        return readValue(data, type, offset + 1, offset + length);
    }

    /**
     * Reads a document.
     *
     * @param data the bytes
     * @return the document
     * @throws IOException when the bytes are not a document of this format
     */
    public static MySqlJson read(byte[] data) throws IOException {
        return read(data, 0, data.length);
    }

    /**
     * Writes a document.
     *
     * @param document the document
     * @return the bytes of the document
     * @throws IOException when the document cannot be written
     */
    public static byte[] write(MySqlJson document) throws IOException {
        Encoded encoded = encode(document);
        byte[] out = new byte[encoded.content.length + 1];
        out[0] = (byte) encoded.type;
        System.arraycopy(encoded.content, 0, out, 1, encoded.content.length);
        return out;
    }

    /**
     * Reads a value whose type marker and whose content are known.
     *
     * @param data         the bytes
     * @param type         the type marker of the value
     * @param contentStart the position of the start of the content of the value
     * @param end          the position behind the value
     * @return the value
     * @throws IOException when the bytes are not a value of this format
     */
    static MySqlJson readValue(byte[] data, int type, int contentStart, int end) throws IOException {
        switch (type) {
            case MySqlJson.SMALL_OBJECT:
            case MySqlJson.LARGE_OBJECT:
                return readObject(data, contentStart, end, type == MySqlJson.LARGE_OBJECT);
            case MySqlJson.SMALL_ARRAY:
            case MySqlJson.LARGE_ARRAY:
                return readArray(data, contentStart, end, type == MySqlJson.LARGE_ARRAY);
            case MySqlJson.LITERAL:
                return scalar(data, contentStart, end, type, 1);
            case MySqlJson.INT16:
            case MySqlJson.UINT16:
                return scalar(data, contentStart, end, type, 2);
            case MySqlJson.INT32:
            case MySqlJson.UINT32:
                return scalar(data, contentStart, end, type, 4);
            case MySqlJson.INT64:
            case MySqlJson.UINT64:
            case MySqlJson.DOUBLE:
                return scalar(data, contentStart, end, type, 8);
            case MySqlJson.STRING: {
                int[] pos = {contentStart};
                int lengthOfString = MySqlJson.readLength(data, pos);
                if (pos[0] + lengthOfString > end) {
                    throw new IOException("the JSON string is truncated");
                }
                byte[] content = new byte[pos[0] + lengthOfString - contentStart];
                System.arraycopy(data, contentStart, content, 0, content.length);
                return new MySqlJson.Scalar(type, content);
            }
            case MySqlJson.OPAQUE: {
                if (end - contentStart < 1) {
                    throw new IOException("the opaque JSON value is truncated");
                }
                int[] pos = {contentStart + 1};
                int lengthOfData = MySqlJson.readLength(data, pos);
                if (pos[0] + lengthOfData > end) {
                    throw new IOException("the opaque JSON value is truncated");
                }
                byte[] content = new byte[pos[0] + lengthOfData - contentStart];
                System.arraycopy(data, contentStart, content, 0, content.length);
                return new MySqlJson.Scalar(type, content);
            }
            default:
                throw new IOException("the JSON type marker " + type + " is unknown");
        }
    }

    private static MySqlJson.Scalar scalar(byte[] data, int contentStart, int end, int type, int size)
            throws IOException {
        if (end - contentStart < size) {
            throw new IOException("the JSON value is truncated");
        }
        byte[] content = new byte[size];
        System.arraycopy(data, contentStart, content, 0, size);
        return new MySqlJson.Scalar(type, content);
    }

    /**
     * Reads an object.
     *
     * @param data         the bytes
     * @param contentStart the position of the start of the content (behind the type marker)
     * @param end          the position behind the value
     * @param large        whether the object is a large one
     * @return the object
     * @throws IOException when the bytes are not an object of this format
     */
    private static MySqlJson.Obj readObject(byte[] data, int contentStart, int end, boolean large) throws IOException {
        int[] pos = {contentStart};
        int count = readCount(data, pos, end, large);
        int size = readSize(data, pos, end, large);
        int contentEnd = contentStart + size;
        if (contentEnd > end || contentEnd < pos[0]) {
            throw new IOException("the JSON object is truncated");
        }
        int[] keyOffsets = new int[count];
        int[] keyLengths = new int[count];
        for (int i = 0; i < count; i++) {
            keyOffsets[i] = (int) readOffset(data, pos, contentEnd, large);
            keyLengths[i] = (int) readOffset(data, pos, contentEnd, large);
        }
        int[] types = new int[count];
        int[] valueOffsets = new int[count];
        int[] entryStarts = new int[count];
        for (int i = 0; i < count; i++) {
            entryStarts[i] = pos[0];
            if (pos[0] >= contentEnd) {
                throw new IOException("the JSON object is truncated");
            }
            types[i] = data[pos[0]++] & 0xFF;
            valueOffsets[i] = (int) readOffset(data, pos, contentEnd, large);
        }
        MySqlJson.Obj object = new MySqlJson.Obj();
        for (int i = 0; i < count; i++) {
            int keyStart = contentStart + keyOffsets[i];
            if (keyStart < contentStart || keyStart + keyLengths[i] > contentEnd) {
                throw new IOException("the name of a member of the JSON object is out of the object");
            }
            String key = new String(data, keyStart, keyLengths[i], StandardCharsets.UTF_8);
            MySqlJson value;
            if (isInlined(types[i], large)) {
                value = readInlined(data, entryStarts[i], contentEnd, types[i]);
            } else {
                int valueStart = contentStart + valueOffsets[i];
                if (valueStart < contentStart || valueStart >= contentEnd) {
                    throw new IOException("the value of a member of the JSON object is out of the object");
                }
                value = readValue(data, types[i], valueStart, contentEnd);
            }
            object.put(key, value);
        }
        return object;
    }

    /**
     * Reads an array.
     *
     * @param data         the bytes
     * @param contentStart the position of the start of the content (behind the type marker)
     * @param end          the position behind the value
     * @param large        whether the array is a large one
     * @return the array
     * @throws IOException when the bytes are not an array of this format
     */
    private static MySqlJson.Arr readArray(byte[] data, int contentStart, int end, boolean large) throws IOException {
        int[] pos = {contentStart};
        int count = readCount(data, pos, end, large);
        int size = readSize(data, pos, end, large);
        int contentEnd = contentStart + size;
        if (contentEnd > end || contentEnd < pos[0]) {
            throw new IOException("the JSON array is truncated");
        }
        int[] types = new int[count];
        int[] valueOffsets = new int[count];
        int[] entryStarts = new int[count];
        for (int i = 0; i < count; i++) {
            entryStarts[i] = pos[0];
            if (pos[0] >= contentEnd) {
                throw new IOException("the JSON array is truncated");
            }
            types[i] = data[pos[0]++] & 0xFF;
            valueOffsets[i] = (int) readOffset(data, pos, contentEnd, large);
        }
        MySqlJson.Arr array = new MySqlJson.Arr();
        for (int i = 0; i < count; i++) {
            MySqlJson value;
            if (isInlined(types[i], large)) {
                value = readInlined(data, entryStarts[i], contentEnd, types[i]);
            } else {
                int valueStart = contentStart + valueOffsets[i];
                if (valueStart < contentStart || valueStart >= contentEnd) {
                    throw new IOException("an element of the JSON array is out of the array");
                }
                value = readValue(data, types[i], valueStart, contentEnd);
            }
            array.add(value);
        }
        return array;
    }

    /**
     * Reads a value that is held by the entry of its parent.
     *
     * @param data       the bytes
     * @param entryStart the position of the entry
     * @param end        the position behind the value
     * @param type       the type marker of the value
     * @return the value
     * @throws IOException when the bytes are truncated
     */
    private static MySqlJson readInlined(byte[] data, int entryStart, int end, int type) throws IOException {
        int size = type == MySqlJson.LITERAL ? 1 : (type == MySqlJson.INT16 || type == MySqlJson.UINT16 ? 2 : 4);
        if (entryStart + 1 + size > end) {
            throw new IOException("the JSON value is truncated");
        }
        byte[] content = new byte[size];
        System.arraycopy(data, entryStart + 1, content, 0, size);
        return new MySqlJson.Scalar(type, content);
    }

    private static int readCount(byte[] data, int[] pos, int end, boolean large) throws IOException {
        long count = readOffset(data, pos, end, large);
        if (count > Integer.MAX_VALUE) {
            throw new IOException("the JSON value has too many members");
        }
        return (int) count;
    }

    private static int readSize(byte[] data, int[] pos, int end, boolean large) throws IOException {
        long size = readOffset(data, pos, end, large);
        if (size > Integer.MAX_VALUE) {
            throw new IOException("the JSON value is too big");
        }
        return (int) size;
    }

    private static long readOffset(byte[] data, int[] pos, int end, boolean large) throws IOException {
        int size = large ? 4 : 2;
        if (pos[0] + size > end) {
            throw new IOException("the JSON value is truncated");
        }
        long value = 0;
        for (int i = 0; i < size; i++) {
            value |= (long) (data[pos[0] + i] & 0xFF) << (8 * i);
        }
        pos[0] += size;
        return value;
    }

    /**
     * Whether a value of the given type is held by the entry of its parent.
     *
     * @param type  the type marker of the value
     * @param large whether the parent is a large container
     * @return whether the value is held by the entry
     */
    static boolean isInlined(int type, boolean large) {
        if (type == MySqlJson.LITERAL || type == MySqlJson.INT16 || type == MySqlJson.UINT16) {
            return true;
        }
        return large && (type == MySqlJson.INT32 || type == MySqlJson.UINT32);
    }

    /**
     * A value that is written: its type marker and its content.
     */
    private static final class Encoded {

        private final int type;

        private final byte[] content;

        Encoded(int type, byte[] content) {
            this.type = type;
            this.content = content;
        }
    }

    /**
     * Writes a value.
     *
     * @param value the value
     * @return the type marker and the content of the value
     * @throws IOException when the value cannot be written
     */
    private static Encoded encode(MySqlJson value) throws IOException {
        if (value instanceof MySqlJson.Scalar) {
            MySqlJson.Scalar scalar = (MySqlJson.Scalar) value;
            return new Encoded(scalar.type(), scalar.content());
        }
        byte[] content = containerContent(value, false);
        if (content != null) {
            return new Encoded(value.isObject() ? MySqlJson.SMALL_OBJECT : MySqlJson.SMALL_ARRAY, content);
        }
        // The container does not fit in the entries of 16 bits: it is written as a large one
        return new Encoded(
                value.isObject() ? MySqlJson.LARGE_OBJECT : MySqlJson.LARGE_ARRAY, containerContent(value, true));
    }

    /**
     * Writes the content of an object or of an array.
     *
     * @param value the container
     * @param large whether the container is a large one
     * @return the content of the container, {@code null} when the container does not fit in the
     *         entries of 16 bits and is not a large one
     * @throws IOException when the container cannot be written
     */
    private static byte[] containerContent(MySqlJson value, boolean large) throws IOException {
        List<String> keys;
        List<MySqlJson> values;
        if (value.isObject()) {
            MySqlJson.Obj object = (MySqlJson.Obj) value;
            keys = object.names();
            values = object.values();
        } else {
            MySqlJson.Arr array = (MySqlJson.Arr) value;
            keys = null;
            values = array.elements();
        }
        int count = values.size();
        int headerSize = large ? 8 : 4;
        int keyEntrySize = large ? 8 : 4;
        int valueEntrySize = large ? 5 : 3;
        // An object holds the entries of its names and then the entries of its values, an array
        // holds only the entries of its values
        int keyDataStart = headerSize + count * (valueEntrySize + (keys == null ? 0 : keyEntrySize));

        byte[][] keyBytes = new byte[count][];
        int keyDataSize = 0;
        for (int i = 0; i < count; i++) {
            if (keys != null) {
                keyBytes[i] = keys.get(i).getBytes(StandardCharsets.UTF_8);
            }
            keyDataSize += keyBytes[i] == null ? 0 : keyBytes[i].length;
        }
        int valueDataStart = keyDataStart + keyDataSize;

        int[] types = new int[count];
        boolean[] inlined = new boolean[count];
        byte[][] contents = new byte[count][];
        int[] offsets = new int[count];
        int valueDataSize = 0;
        for (int i = 0; i < count; i++) {
            Encoded child = encode(values.get(i));
            types[i] = child.type;
            contents[i] = child.content;
            inlined[i] = isInlined(child.type, large);
            if (!inlined[i]) {
                offsets[i] = valueDataStart + valueDataSize;
                valueDataSize += contents[i].length;
            }
        }
        int total = valueDataStart + valueDataSize;
        if (!large && (count > 0xFFFF || total > 0xFFFF)) {
            // The container does not fit in the entries of 16 bits: the caller writes it as a
            // large one
            return null;
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream(total);
        writeOffset(out, count, large);
        writeOffset(out, total, large);
        int keyOffset = keyDataStart;
        if (keys != null) {
            for (int i = 0; i < count; i++) {
                writeOffset(out, keyOffset, large);
                writeOffset(out, keyBytes[i].length, large);
                keyOffset += keyBytes[i].length;
            }
        }
        for (int i = 0; i < count; i++) {
            out.write(types[i]);
            if (inlined[i]) {
                // The value that is held by the entry takes the place of the offset: two bytes
                // in the small format, four bytes in the large one
                int offsetSize = large ? 4 : 2;
                for (int b = 0; b < offsetSize; b++) {
                    out.write(b < contents[i].length ? contents[i][b] & 0xFF : 0);
                }
            } else {
                writeOffset(out, offsets[i], large);
            }
        }
        for (int i = 0; i < count; i++) {
            if (keyBytes[i] != null) {
                out.write(keyBytes[i], 0, keyBytes[i].length);
            }
        }
        for (int i = 0; i < count; i++) {
            if (!inlined[i]) {
                out.write(contents[i], 0, contents[i].length);
            }
        }
        return out.toByteArray();
    }

    private static void writeOffset(ByteArrayOutputStream out, int value, boolean large) {
        if (large) {
            out.write(value & 0xFF);
            out.write(value >>> 8 & 0xFF);
            out.write(value >>> 16 & 0xFF);
            out.write(value >>> 24 & 0xFF);
        } else {
            out.write(value & 0xFF);
            out.write(value >>> 8 & 0xFF);
        }
    }
}
