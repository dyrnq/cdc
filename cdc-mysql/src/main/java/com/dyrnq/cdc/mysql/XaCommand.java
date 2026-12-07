package com.dyrnq.cdc.mysql;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * The XA statements of the binlog.
 *
 * <p>MySQL writes the XA statements of a transaction as query events, and the identifier of the
 * transaction ({@code XID}) in a form that carries the three parts of it: the format id, the
 * global transaction id ({@code gtrid}) and the branch qualifier ({@code bqual}).
 *
 * <pre>
 * XA START X'78696431',X'',1     → the transaction 'xid1' starts
 * XA END X'78696431',X'',1       → its branch ends
 * XA COMMIT X'78696431',X'',1    → it is committed
 * XA ROLLBACK X'78696431',X'',1  → it is rolled back
 * </pre>
 *
 * <p>The hexadecimal form ({@code X'...'}) is the one that MySQL 8 writes; the plain string form
 * ({@code '...'}) is the one of the older versions, and both are understood.
 *
 * <p>The identity of a transaction is built out of the bytes of its identifier, so that two
 * transactions are never mixed up: the identifier of the {@code XA PREPARE} event is compared
 * with the one of the statements.
 */
public final class XaCommand {

    /**
     * The kind of the statement.
     */
    public enum Verb {
        /** the transaction starts ({@code XA BEGIN} is the other name of it); */
        START,
        /** the branch of the transaction ends; */
        END,
        /** the transaction is prepared; */
        PREPARE,
        /** the transaction is committed; */
        COMMIT,
        /** the transaction is rolled back; */
        ROLLBACK
    }

    /**
     * The format id of an XID that does not name one: it is the default of MySQL.
     */
    private static final int DEFAULT_FORMAT_ID = 1;

    private final Verb verb;

    private final String key;

    private final int formatId;

    private XaCommand(Verb verb, String key, int formatId) {
        this.verb = verb;
        this.key = key;
        this.formatId = formatId;
    }

    /**
     * @return the kind of the statement
     */
    public Verb verb() {
        return verb;
    }

    /**
     * The identity of the transaction the statement names.
     *
     * @return the identity
     */
    public String key() {
        return key;
    }

    /**
     * @return the format id of the identifier of the transaction
     */
    public int formatId() {
        return formatId;
    }

    /**
     * Parses a statement of the binlog.
     *
     * @param sql the statement, may be {@code null}
     * @return the statement, {@code null} when the text is not an XA statement
     */
    public static XaCommand parse(String sql) {
        if (sql == null) {
            return null;
        }
        String text = sql.trim();
        if (text.length() < 3 || !text.regionMatches(true, 0, "XA", 0, 2)) {
            return null;
        }
        int i = 2;
        if (!Character.isWhitespace(text.charAt(i))) {
            // a word that begins with "XA" but is not one (a table named "XA" for instance)
            return null;
        }
        while (i < text.length() && Character.isWhitespace(text.charAt(i))) {
            i++;
        }
        int start = i;
        while (i < text.length() && !Character.isWhitespace(text.charAt(i)) && text.charAt(i) != ',') {
            i++;
        }
        Verb verb = verbOf(text.substring(start, i));
        if (verb == null) {
            return null;
        }
        String rest = text.substring(i).trim();
        if (rest.isEmpty()) {
            return null;
        }
        // the identifier has three parts, separated by commas: the gtrid, the bqual and the
        // format id. The parts that are not there keep their default.
        String[] parts = rest.split(",");
        byte[] gtrid = literal(parts[0]);
        if (gtrid == null) {
            return null;
        }
        byte[] bqual = parts.length > 1 ? literal(parts[1]) : null;
        if (bqual == null) {
            bqual = new byte[0];
        }
        int formatId = parts.length > 2 ? formatId(parts[2]) : DEFAULT_FORMAT_ID;
        return new XaCommand(verb, xidKey(formatId, gtrid, bqual), formatId);
    }

    /**
     * The identity of a transaction, built out of the bytes of its identifier.
     *
     * @param formatId the format id of the identifier
     * @param gtrid    the global transaction id
     * @param bqual    the branch qualifier
     * @return the identity
     */
    public static String xidKey(int formatId, byte[] gtrid, byte[] bqual) {
        return formatId + ":" + hex(gtrid) + ":" + hex(bqual);
    }

    /**
     * @param word the word that follows "XA"
     * @return the kind of the statement, {@code null} when the word is not one
     */
    private static Verb verbOf(String word) {
        switch (word.toUpperCase(Locale.ROOT)) {
            case "START":
            case "BEGIN":
                return Verb.START;
            case "END":
                return Verb.END;
            case "PREPARE":
                return Verb.PREPARE;
            case "COMMIT":
                return Verb.COMMIT;
            case "ROLLBACK":
                return Verb.ROLLBACK;
            default:
                return null;
        }
    }

    /**
     * Reads one part of an identifier: it is either a hexadecimal literal ({@code X'414243'}) or
     * a string ({@code 'abc'}).
     *
     * @param part the part
     * @return the bytes of the part, {@code null} when the part is not a literal
     */
    private static byte[] literal(String part) {
        String text = part.trim();
        if (text.length() >= 3 && (text.charAt(0) == 'X' || text.charAt(0) == 'x') && text.charAt(1) == '\'') {
            int end = text.indexOf('\'', 2);
            if (end < 0) {
                return null;
            }
            return unhex(text.substring(2, end));
        }
        if (text.length() >= 2 && text.charAt(0) == '\'') {
            int end = text.indexOf('\'', 1);
            if (end < 0) {
                return null;
            }
            return text.substring(1, end).getBytes(StandardCharsets.UTF_8);
        }
        return null;
    }

    /**
     * Reads the format id of an identifier: it is the number that the part starts with (the rest
     * of the part is the {@code ONE PHASE} of a commit).
     *
     * @param part the part
     * @return the format id, the default one when the part does not hold a number
     */
    private static int formatId(String part) {
        String text = part.trim();
        int i = 0;
        while (i < text.length() && Character.isDigit(text.charAt(i))) {
            i++;
        }
        if (i == 0) {
            return DEFAULT_FORMAT_ID;
        }
        try {
            return Integer.parseInt(text.substring(0, i));
        } catch (NumberFormatException e) {
            return DEFAULT_FORMAT_ID;
        }
    }

    /**
     * @param hex the hexadecimal text
     * @return the bytes it holds, {@code null} when the text is not a valid hexadecimal text
     */
    private static byte[] unhex(String hex) {
        if (hex.isEmpty() || hex.length() % 2 != 0) {
            return null;
        }
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            int hi = Character.digit(hex.charAt(i * 2), 16);
            int lo = Character.digit(hex.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) {
                return null;
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    /**
     * @param bytes the bytes
     * @return the bytes as a hexadecimal text
     */
    private static String hex(byte[] bytes) {
        if (bytes == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
