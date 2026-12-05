package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The path of a change of a JSON document, in the form that MySQL writes it.
 *
 * <p>MySQL writes the path of a change as its own text: a member is {@code .name} (the name is
 * quoted when it is not a plain name: {@code ."my key"}), an element of an array is
 * {@code [3]}. The path of a change never holds a wildcard and never holds a range: it points
 * at exactly one value.
 *
 * <p>The path is read from the bytes of a difference (see {@link MySqlJsonDiff}) and is used to
 * walk through the document that the difference applies to.
 */
public final class MySqlJsonPath {

    /**
     * One step of the path: a member of an object or an element of an array.
     */
    public static final class Leg {

        private final String member;

        private final int index;

        private Leg(String member, int index) {
            this.member = member;
            this.index = index;
        }

        /**
         * @return whether this step points at a member of an object
         */
        public boolean isMember() {
            return member != null;
        }

        /**
         * @return the name of the member, {@code null} when this step points at an element
         */
        public String member() {
            return member;
        }

        /**
         * @return the position of the element, {@code -1} when this step points at a member
         */
        public int index() {
            return index;
        }

        @Override
        public String toString() {
            return member != null ? "." + member : "[" + index + "]";
        }
    }

    private final List<Leg> legs;

    private MySqlJsonPath(List<Leg> legs) {
        this.legs = legs;
    }

    /**
     * Reads a path.
     *
     * @param text the text of the path
     * @return the path
     * @throws IOException when the text is not a path of this form
     */
    public static MySqlJsonPath parse(String text) throws IOException {
        if (text == null || text.isEmpty() || text.charAt(0) != '$') {
            throw new IOException("the JSON path '" + text + "' does not start with '$'");
        }
        List<Leg> legs = new ArrayList<>();
        int pos = 1;
        while (pos < text.length()) {
            char c = text.charAt(pos);
            if (c == '.') {
                pos++;
                if (pos < text.length() && text.charAt(pos) == '"') {
                    pos++;
                    StringBuilder name = new StringBuilder();
                    boolean closed = false;
                    while (pos < text.length()) {
                        char ch = text.charAt(pos++);
                        if (ch == '\\' && pos < text.length()) {
                            name.append(unescape(text, pos));
                            pos += escapeLength(text.charAt(pos));
                        } else if (ch == '"') {
                            closed = true;
                            break;
                        } else {
                            name.append(ch);
                        }
                    }
                    if (!closed) {
                        throw new IOException("the JSON path '" + text + "' has a name that is not closed");
                    }
                    legs.add(new Leg(name.toString(), -1));
                } else {
                    int start = pos;
                    while (pos < text.length() && text.charAt(pos) != '.' && text.charAt(pos) != '[') {
                        pos++;
                    }
                    if (pos == start) {
                        throw new IOException("the JSON path '" + text + "' has an empty name");
                    }
                    legs.add(new Leg(text.substring(start, pos), -1));
                }
            } else if (c == '[') {
                pos++;
                int start = pos;
                while (pos < text.length() && text.charAt(pos) >= '0' && text.charAt(pos) <= '9') {
                    pos++;
                }
                if (pos == start) {
                    throw new IOException("the JSON path '" + text + "' has an element that is not a number");
                }
                int index;
                try {
                    index = Integer.parseInt(text.substring(start, pos));
                } catch (NumberFormatException e) {
                    throw new IOException("the JSON path '" + text + "' has an element that is too big");
                }
                if (pos >= text.length() || text.charAt(pos) != ']') {
                    throw new IOException("the JSON path '" + text + "' has an element that is not closed");
                }
                pos++;
                legs.add(new Leg(null, index));
            } else {
                throw new IOException("the JSON path '" + text + "' has an unknown step");
            }
        }
        return new MySqlJsonPath(legs);
    }

    /**
     * The character of an escape sequence of a name.
     *
     * <p>MySQL writes a name that is not a plain name between double quotes, and it escapes the
     * characters that have to be escaped: the quote itself, the backslash, the control characters
     * ({@code \b \t \n \f \r}) and the other control characters as a hexadecimal number
     * ({@code u00xx}, behind a backslash).
     *
     * @param text the text of the path
     * @param pos  the position of the character behind the backslash
     * @return the character of the escape sequence
     * @throws IOException when the escape sequence is not one of them
     */
    private static char unescape(String text, int pos) throws IOException {
        char escaped = text.charAt(pos);
        switch (escaped) {
            case 'b':
                return '\b';
            case 't':
                return '\t';
            case 'n':
                return '\n';
            case 'f':
                return '\f';
            case 'r':
                return '\r';
            case 'u': {
                if (pos + 4 >= text.length()) {
                    throw new IOException("the JSON path '" + text + "' has a name with a truncated escape");
                }
                String digits = text.substring(pos + 1, pos + 5);
                try {
                    return (char) Integer.parseInt(digits, 16);
                } catch (NumberFormatException e) {
                    throw new IOException("the JSON path '" + text + "' has a name with an unknown escape");
                }
            }
            default:
                // the quote and the backslash are escaped with themselves
                return escaped;
        }
    }

    /**
     * The number of the characters of an escape sequence (the character behind the backslash and
     * the digits that follow it).
     *
     * @param escaped the character behind the backslash
     * @return the number of the characters
     */
    private static int escapeLength(char escaped) {
        // the hexadecimal escape is the "u" and four digits, the other ones are one character
        return escaped == 'u' ? 5 : 1;
    }

    /**
     * @return the steps of the path
     */
    public List<Leg> legs() {
        return legs;
    }

    /**
     * @return the number of the steps of the path
     */
    public int size() {
        return legs.size();
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("$");
        for (Leg leg : legs) {
            sb.append(leg.toString());
        }
        return sb.toString();
    }
}
