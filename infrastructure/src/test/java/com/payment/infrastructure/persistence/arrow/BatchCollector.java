package com.payment.infrastructure.persistence.arrow;

import org.apache.arrow.vector.VectorSchemaRoot;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class BatchCollector implements BatchConsumer, AutoCloseable {
    private final AtomicLong msgRows = new AtomicLong();
    private final AtomicLong remRows = new AtomicLong();
    private final AtomicLong txRows = new AtomicLong();

    @Override
    public void accept(TableType type, VectorSchemaRoot root) {
        long count = root.getRowCount();
        switch (type) {
            case MESSAGE -> msgRows.addAndGet(count);
            case REMITTANCE -> remRows.addAndGet(count);
            case TRANSACTION -> txRows.addAndGet(count);
        }
    }

    @Override
    public void close() {
    }

    public ParseStats toStats() {
        return new ParseStats(msgRows.get(), remRows.get(), txRows.get());
    }
}
