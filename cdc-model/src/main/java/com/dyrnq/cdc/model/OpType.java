package com.dyrnq.cdc.model;

/**
 * Change type.
 *
 * <p>The codes are the source of the {@code op} field in the message body; they are part
 * of the wire contract and must not change.
 *
 * <pre>
 * INSERT       = 0
 * UPDATE_BEFORE= 1   (reserved, never produced - see {@link #isProduced()})
 * UPDATE_AFTER = 2
 * DELETE       = 3
 * DDL          = 4
 * </pre>
 */
public enum OpType {

    /**
     * Inserted row.
     */
    INSERT((byte) 0),

    /**
     * Pre-update row image. It is never emitted, because the primary key is available;
     * it is kept for value-space compatibility.
     */
    UPDATE_BEFORE((byte) 1),

    /**
     * Post-update row image.
     */
    UPDATE_AFTER((byte) 2),

    /**
     * Deleted row (carrying the pre-change image).
     */
    DELETE((byte) 3),

    /**
     * DDL statement change.
     */
    DDL((byte) 4);

    private final byte code;

    OpType(byte code) {
        this.code = code;
    }

    /**
     * @return the byte value used for the {@code op} field in the body
     */
    public byte code() {
        return code;
    }

    /**
     * Only {@link #UPDATE_AFTER} is emitted for an UPDATE: the pre-update image is
     * not needed, because there is a primary key (the row is addressed by it, so the
     * downstream upsert logic is not doubled).
     *
     * @return whether this type is actually published to the MQ
     */
    public boolean isProduced() {
        return this != UPDATE_BEFORE;
    }

    /**
     * Look up the enum by its byte code.
     *
     * @param code byte code
     * @return the matching enum, or {@code null} for an unknown code
     */
    public static OpType fromCode(byte code) {
        for (OpType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        return null;
    }
}
