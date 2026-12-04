package com.dyrnq.cdc.mysql;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The charsets of MySQL and the Java charsets that decode their text.
 *
 * <p>The bytes of a text column are the bytes of the charset of that column: a column of
 * {@code gbk} holds the Chinese text in GBK, and decoding those bytes as UTF-8 replaces every
 * byte that is not valid UTF-8 with U+FFFD - the text is lost, and nothing says so. The charset
 * of a column is in the schema of the table ({@code information_schema.columns} carries the name
 * of it) and in the binlog (the collation id of the column), so every column can be decoded with
 * the charset it really has.
 *
 * <p>The charsets that the JVM does not know (the obsolete ones: {@code armscii8},
 * {@code dec8}, {@code hp8}, {@code keybcs2}, {@code swe7}, {@code geostd8}) are decoded as
 * UTF-8, and the capture says so: the text of such a column may be mangled.
 *
 * <p>{@code latin1} is decoded as {@code windows-1252}: that is what MySQL 8 means by it (and
 * what the JDBC driver of MySQL uses). A source that runs MySQL 5.7 stores the bytes 0x80 to
 * 0x9F of a {@code latin1} column as they are (the control characters of ISO 8859-1), while this
 * capture reads them as the printable characters of {@code windows-1252}.
 */
public final class MySqlCharsets {

    /**
     * The charset the text is decoded with when the source does not say which charset a column
     * has (the source does not send the metadata of the position) or when the charset of the
     * column is not known to the JVM.
     */
    public static final Charset DEFAULT = StandardCharsets.UTF_8;

    /**
     * The charsets of MySQL, by name.
     */
    private static final Map<String, Charset> CHARSETS = charsets();

    private MySqlCharsets() {}

    /**
     * The Java charset that decodes the text of a column.
     *
     * @param mysqlCharsetName the name of the charset of the column as MySQL names it
     *                         ({@code utf8mb4}, {@code gbk}, ...); {@code null} or empty when the
     *                         column has no charset (a number, a date) or when the source does
     *                         not say
     * @return the charset of the column, {@link #DEFAULT} when the name is empty or unknown
     */
    public static Charset of(String mysqlCharsetName) {
        if (mysqlCharsetName == null || mysqlCharsetName.isEmpty()) {
            return DEFAULT;
        }
        Charset charset = CHARSETS.get(mysqlCharsetName.toLowerCase(Locale.ROOT));
        return charset == null ? DEFAULT : charset;
    }

    /**
     * Whether the JVM knows the charset of a column.
     *
     * <p>A charset that the JVM does not know is decoded as UTF-8, which mangles the text of
     * every column that is not valid UTF-8: the capture has to say so.
     *
     * @param mysqlCharsetName the name of the charset of the column as MySQL names it
     * @return whether the text of such a column can be decoded
     */
    public static boolean isKnown(String mysqlCharsetName) {
        if (mysqlCharsetName == null || mysqlCharsetName.isEmpty()) {
            return true;
        }
        return CHARSETS.containsKey(mysqlCharsetName.toLowerCase(Locale.ROOT));
    }

    /**
     * Whether the text of a column is UTF-8, the charset that needs no conversion.
     *
     * @param mysqlCharsetName the name of the charset of the column as MySQL names it
     * @return whether the text of such a column is decoded as it was written
     */
    public static boolean isUtf8(String mysqlCharsetName) {
        if (mysqlCharsetName == null || mysqlCharsetName.isEmpty()) {
            return true;
        }
        return DEFAULT.equals(CHARSETS.get(mysqlCharsetName.toLowerCase(Locale.ROOT)));
    }

    /**
     * The charsets of MySQL, by name.
     *
     * @return the charset of every charset of MySQL that the JVM knows
     */
    private static Map<String, Charset> charsets() {
        Map<String, Charset> map = new HashMap<>();
        // the UTF-8 of MySQL (utf8mb3 is the old name of it)
        map.put("utf8mb4", StandardCharsets.UTF_8);
        map.put("utf8mb3", StandardCharsets.UTF_8);
        map.put("utf8", StandardCharsets.UTF_8);
        // the single byte charsets of the Western languages
        map.put("latin1", Charset.forName("windows-1252"));
        map.put("latin2", Charset.forName("ISO-8859-2"));
        map.put("latin5", Charset.forName("ISO-8859-9"));
        map.put("latin7", Charset.forName("ISO-8859-13"));
        map.put("ascii", StandardCharsets.US_ASCII);
        map.put("greek", Charset.forName("ISO-8859-7"));
        map.put("hebrew", Charset.forName("ISO-8859-8"));
        map.put("cp1250", Charset.forName("windows-1250"));
        map.put("cp1251", Charset.forName("windows-1251"));
        map.put("cp1256", Charset.forName("windows-1256"));
        map.put("cp1257", Charset.forName("windows-1257"));
        map.put("cp850", Charset.forName("IBM850"));
        map.put("cp852", Charset.forName("IBM852"));
        map.put("cp866", Charset.forName("IBM866"));
        map.put("koi8r", Charset.forName("KOI8-R"));
        map.put("koi8u", Charset.forName("KOI8-U"));
        map.put("macroman", Charset.forName("x-MacRoman"));
        map.put("macce", Charset.forName("x-MacCentralEurope"));
        map.put("tis620", Charset.forName("TIS-620"));
        // the charsets of the Asian languages
        map.put("big5", Charset.forName("Big5"));
        map.put("gbk", Charset.forName("GBK"));
        map.put("gb2312", Charset.forName("GB2312"));
        map.put("gb18030", Charset.forName("GB18030"));
        map.put("sjis", Charset.forName("Shift_JIS"));
        map.put("cp932", Charset.forName("MS932"));
        map.put("ujis", Charset.forName("EUC-JP"));
        map.put("eucjpms", Charset.forName("EUC-JP"));
        map.put("euckr", Charset.forName("EUC-KR"));
        // the Unicode charsets
        map.put("ucs2", StandardCharsets.UTF_16);
        map.put("utf16", StandardCharsets.UTF_16);
        map.put("utf16le", StandardCharsets.UTF_16LE);
        map.put("utf32", Charset.forName("UTF-32"));
        // the binary pseudo charset: the values of such a column are bytes, not text (they are
        // rendered as base64, see ValueConverter)
        map.put("binary", StandardCharsets.ISO_8859_1);
        return Collections.unmodifiableMap(map);
    }
}
