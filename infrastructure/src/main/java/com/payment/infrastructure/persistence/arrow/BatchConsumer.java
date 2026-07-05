package com.payment.infrastructure.persistence.arrow;

import org.apache.arrow.vector.VectorSchemaRoot;

@FunctionalInterface
public interface BatchConsumer {
    void accept(TableType type, VectorSchemaRoot root);
}
