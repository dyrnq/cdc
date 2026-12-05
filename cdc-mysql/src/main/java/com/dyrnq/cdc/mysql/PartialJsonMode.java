package com.dyrnq.cdc.mysql;

import java.util.Locale;

/**
 * What the capture does with a JSON column that the source writes as a <b>difference</b>.
 *
 * <p>A source that runs with {@code binlog_row_value_options=PARTIAL_JSON} (MySQL 8.0.21 and
 * newer) writes the UPDATE as the "partial" event of the binlog (the type 39), and a JSON column
 * of it can carry the difference between the old and the new document ("the value of
 * {@code $.k5} is now 555") instead of the document itself. The difference is written exactly
 * like a document (a length and then the bytes), so only the partial bit of the event tells the
 * two apart.
 *
 * <p>The difference is not a document: it needs the document it applies to (the one of the image
 * before the change) to be turned back into a document. The mode says what the capture does with
 * it:
 * <ul>
 *     <li>{@link #DIFF}: the difference is decoded and applied to the document of the image
 *         before the change, and the row is published with the document that comes out of it;</li>
 *     <li>{@link #REJECT}: the row is refused, the capture blocks on it (the row is not lost, it
 *         is read again) and says why.</li>
 * </ul>
 */
public enum PartialJsonMode {

    /**
     * The difference is decoded and applied to the document of the image before the change.
     */
    DIFF,

    /**
     * The row is refused: the capture blocks on it.
     */
    REJECT;

    /**
     * The mode of a value of the option.
     *
     * @param value the value of the option ({@code null} and the empty value mean the default)
     * @return the mode
     * @throws IllegalArgumentException when the value is not a mode
     */
    public static PartialJsonMode parse(String value) {
        if (value == null || value.isBlank()) {
            return DIFF;
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        for (PartialJsonMode mode : values()) {
            if (mode.name().equals(normalized)) {
                return mode;
            }
        }
        throw new IllegalArgumentException(
                "the mode of the partial JSON '" + value + "' is unknown: it is either 'diff' or 'reject'");
    }

    /**
     * Whether a value of the option is a mode.
     *
     * @param value the value of the option
     * @return whether the value is a mode
     */
    public static boolean isKnown(String value) {
        try {
            parse(value);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
