package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link MySqlCharsets}.
 */
class MySqlCharsetsTest {

    @Test
    @DisplayName("the UTF-8 of MySQL is the UTF-8 of the JVM")
    void utf8() {
        assertEquals(StandardCharsets.UTF_8, MySqlCharsets.of("utf8mb4"));
        assertEquals(StandardCharsets.UTF_8, MySqlCharsets.of("utf8mb3"));
        assertEquals(StandardCharsets.UTF_8, MySqlCharsets.of("utf8"));
        assertTrue(MySqlCharsets.isUtf8("utf8mb4"));
        assertTrue(MySqlCharsets.isKnown("utf8mb4"));
    }

    @Test
    @DisplayName("the charsets of the Asian languages are the ones of the JVM")
    void asian() {
        assertEquals(Charset.forName("GBK"), MySqlCharsets.of("gbk"));
        assertEquals(Charset.forName("GB2312"), MySqlCharsets.of("gb2312"));
        assertEquals(Charset.forName("GB18030"), MySqlCharsets.of("gb18030"));
        assertEquals(Charset.forName("Big5"), MySqlCharsets.of("big5"));
        assertEquals(Charset.forName("Shift_JIS"), MySqlCharsets.of("sjis"));
        assertEquals(Charset.forName("EUC-KR"), MySqlCharsets.of("euckr"));
        assertFalse(MySqlCharsets.isUtf8("gbk"));
    }

    @Test
    @DisplayName("the name of the charset is not case sensitive")
    void theCase() {
        assertEquals(Charset.forName("GBK"), MySqlCharsets.of("GBK"));
        assertEquals(StandardCharsets.UTF_8, MySqlCharsets.of("UTF8MB4"));
    }

    @Test
    @DisplayName("a column whose charset is not known is decoded as UTF-8, and the capture says so")
    void unknown() {
        // the charsets that the JVM does not know (the obsolete ones)
        assertFalse(MySqlCharsets.isKnown("armscii8"));
        assertFalse(MySqlCharsets.isKnown("dec8"));
        assertEquals(MySqlCharsets.DEFAULT, MySqlCharsets.of("armscii8"));
    }

    @Test
    @DisplayName("a column whose charset is not known is decoded as UTF-8")
    void empty() {
        assertEquals(MySqlCharsets.DEFAULT, MySqlCharsets.of(null));
        assertEquals(MySqlCharsets.DEFAULT, MySqlCharsets.of(""));
        // a column without a charset (a number, a date) needs no conversion
        assertTrue(MySqlCharsets.isUtf8(null));
        assertTrue(MySqlCharsets.isKnown(null));
    }

    @Test
    @DisplayName("latin1 is decoded as windows-1252, the way MySQL 8 means it")
    void latin1() {
        assertEquals(Charset.forName("windows-1252"), MySqlCharsets.of("latin1"));
        // the euro sign is 0x80 in windows-1252
        assertEquals("€", new String(new byte[] {(byte) 0x80}, MySqlCharsets.of("latin1")));
    }
}
