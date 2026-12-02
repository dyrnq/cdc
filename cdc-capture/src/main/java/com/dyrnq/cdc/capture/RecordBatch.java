package com.dyrnq.cdc.capture;

import java.util.Collections;
import java.util.List;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;

/**
 * A batch of changes waiting to be delivered.
 *
 * <p>It usually corresponds to <b>one transaction</b> of MySQL (a DDL is a single batch that is
 * implicitly committed). Keeping the records of one transaction in one batch is what makes the
 * order on the MQ side match the transaction boundary — the sink consumes them in the same order
 * in which the source database committed them.
 */
public class RecordBatch {

    private final List<CdcRecord> records;

    private final BinlogOffset resumeOffset;

    public RecordBatch(List<CdcRecord> records, BinlogOffset resumeOffset) {
        this.records = records == null ? Collections.emptyList() : records;
        this.resumeOffset = resumeOffset;
    }

    /**
     * @return the change records inside the batch
     */
    public List<CdcRecord> records() {
        return records;
    }

    /**
     * @return the resume offset (the position after this batch), may be {@code null}
     */
    public BinlogOffset resumeOffset() {
        return resumeOffset;
    }

    /**
     * @return the number of records in the batch
     */
    public int size() {
        return records.size();
    }
}
