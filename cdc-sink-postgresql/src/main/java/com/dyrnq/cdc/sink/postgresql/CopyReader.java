package com.dyrnq.cdc.sink.postgresql;

import java.io.IOException;
import java.io.Reader;
import java.util.Iterator;
import java.util.List;
import com.dyrnq.cdc.sink.jdbc.ValueConversionException;
import com.dyrnq.cdc.sink.jdbc.WriteColumn;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The rows of a batch, rendered in the text format of {@code COPY}, one row at a time.
 *
 * <p>The driver of PostgreSQL reads the data of a {@code COPY} from a {@link Reader}, a piece at a
 * time. The rows are therefore rendered when they are asked for and not before: the memory of the
 * landing is the size of <b>one</b> row and not the size of the whole batch. A batch of big rows
 * (a text, a document) would otherwise be rendered twice - once in the buffer of the builder and
 * once in the string it is turned into - and the sink would run out of memory.
 *
 * <p>A row whose value does not fit the column of the destination fails the copy: the landing
 * writes the rows one by one then, and it finds the row that does not fit.
 */
final class CopyReader extends Reader {

    /**
     * The columns that are written.
     */
    private final List<WriteColumn> columns;

    /**
     * The changes of the batch, in the order of the binlog.
     */
    private final Iterator<SinkRecord> records;

    /**
     * The row that is being rendered.
     */
    private StringBuilder row = new StringBuilder();

    /**
     * How many characters of the row were given to the driver already.
     */
    private int position;

    /**
     * Whether every row was rendered.
     */
    private boolean done;

    /**
     * How many rows were rendered so far.
     */
    private int rendered;

    /**
     * @param columns the columns that are written
     * @param records the changes of the batch
     */
    CopyReader(List<WriteColumn> columns, List<SinkRecord> records) {
        this.columns = columns;
        this.records = records.iterator();
    }

    @Override
    public int read(char[] cbuf, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        while (position >= row.length()) {
            if (done || !records.hasNext()) {
                done = true;
                return -1;
            }
            render();
        }
        int count = Math.min(len, row.length() - position);
        row.getChars(position, position + count, cbuf, off);
        position += count;
        return count;
    }

    @Override
    public void close() {
        // there is nothing to close: the rows are in the memory of the batch
    }

    /**
     * How many rows were rendered so far.
     *
     * @return the number of the rows that were rendered
     */
    int rendered() {
        return rendered;
    }

    /**
     * Renders the next row of the batch.
     *
     * @throws IOException when a value of the row does not fit the column of the destination
     */
    private void render() throws IOException {
        SinkRecord record = records.next();
        row = new StringBuilder();
        position = 0;
        rendered++;
        try {
            CopyWriter.appendRow(row, columns, record);
        } catch (ValueConversionException e) {
            // The value of the row does not fit the column of the destination: the change will
            // never land, and the landing has to know which change it is. The copy fails here,
            // and the rows are written one by one to find the row that does not fit.
            throw new IOException("the row does not fit the destination: " + e.getMessage(), e);
        }
    }
}
