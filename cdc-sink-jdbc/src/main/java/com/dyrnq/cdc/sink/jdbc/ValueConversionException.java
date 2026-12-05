package com.dyrnq.cdc.sink.jdbc;

import java.util.Base64;

/**
 * A value of a change does not fit the column of the destination.
 *
 * <p>The body of a message only carries the values, rendered as text (a date is
 * {@code "2024-01-15"}, a binary value is a base64 string), and the landing converts them to the
 * types of the driver. The conversion fails when the value does not have the shape the type
 * expects: a text that is not a number, a date that is not a date, a binary value that is not
 * base64.
 *
 * <p>It is a failure <b>for good</b>: the value is what it is, and the retry of the batch
 * converts it again and fails in the same way. The landing catches it and says that the change
 * cannot be landed ({@link com.dyrnq.cdc.spi.sink.NonRetryableException}), so that the sink
 * applies its landing policy: it waits for an operator, or it writes the change to the dead
 * letter and goes on with the rest of the batch.
 *
 * <p>It extends {@link IllegalArgumentException}: it is the failure of a value that cannot be
 * used, and the code that catches the failures of the arguments keeps working.
 */
public class ValueConversionException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    /**
     * The longest text of a value that is written in the message: a value can be a whole blob.
     */
    private static final int MAX_TEXT = 64;

    /**
     * The name of the column of the destination.
     */
    private final String column;

    /**
     * The type of the column of the source.
     */
    private final String sourceType;

    /**
     * The type of the column of the destination.
     */
    private final String targetType;

    /**
     * The value that could not be converted.
     */
    private final String value;

    /**
     * @param column     the name of the column of the destination
     * @param sourceType the type of the column of the source
     * @param targetType the type of the column of the destination
     * @param value      the value that could not be converted
     * @param cause      the failure of the conversion
     */
    public ValueConversionException(
            String column, String sourceType, String targetType, Object value, Throwable cause) {
        super(message(column, sourceType, targetType, value), cause);
        this.column = column;
        this.sourceType = sourceType;
        this.targetType = targetType;
        this.value = text(value);
    }

    /**
     * @return the name of the column of the destination
     */
    public String column() {
        return column;
    }

    /**
     * @return the type of the column of the source
     */
    public String sourceType() {
        return sourceType;
    }

    /**
     * @return the type of the column of the destination
     */
    public String targetType() {
        return targetType;
    }

    /**
     * @return the value that could not be converted, as text
     */
    public String value() {
        return value;
    }

    /**
     * The message of the failure.
     *
     * <p>It says which column it is and which kind of failure it is: the value of the source does
     * not fit the type of the column of the destination (the types are not the same), or it does
     * not even fit its own type (they are the same). The operator needs to know which one it is:
     * the first one is a mismatch between the schemas, the second one is a bad value of the
     * source.
     *
     * @param column     the name of the column of the destination
     * @param sourceType the type of the column of the source
     * @param targetType the type of the column of the destination
     * @param value      the value that could not be converted
     * @return the message
     */
    private static String message(String column, String sourceType, String targetType, Object value) {
        StringBuilder sb = new StringBuilder();
        sb.append("the value of the column '")
                .append(column)
                .append("' cannot be written into the column of the destination: ");
        if (sourceType != null && targetType != null && !sourceType.equals(targetType)) {
            // the types are not the same: the value of the source is not of the type of the
            // column of the destination (a text of the source that lands in a number)
            sb.append("the value of the source is of the type ")
                    .append(sourceType)
                    .append(" and the column of the destination is of the type ")
                    .append(targetType)
                    .append(": ");
        } else {
            // the types are the same: the value of the source does not even fit its own type
            sb.append("the value of the source does not fit its own type (")
                    .append(targetType)
                    .append("): ");
        }
        sb.append("the value is '").append(text(value)).append('\'');
        return sb.toString();
    }

    /**
     * The value as text, cut when it is too long: a value can be a whole blob.
     *
     * @param value the value
     * @return the text of the value
     */
    private static String text(Object value) {
        if (value == null) {
            return "null";
        }
        String text;
        if (value instanceof byte[] bytes) {
            text = Base64.getEncoder().encodeToString(bytes);
        } else {
            text = String.valueOf(value);
        }
        return text.length() <= MAX_TEXT ? text : text.substring(0, MAX_TEXT) + "...";
    }
}
