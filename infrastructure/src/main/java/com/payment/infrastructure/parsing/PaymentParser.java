package com.payment.infrastructure.parsing;

import com.payment.infrastructure.persistence.arrow.BatchConsumer;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import org.apache.arrow.memory.BufferAllocator;
import java.nio.file.Path;

public interface PaymentParser {
    ParseStats parse(Path file, BufferAllocator allocator, BatchConsumer consumer) throws Exception;
}
