package com.payment.generator;

import com.payment.domain.model.PaymentFormat;
import com.payment.generator.cfonb160.Cfonb160Generator;
import com.payment.generator.mt101.Mt101Generator;
import com.payment.generator.pain001.Pain001Generator;
import com.payment.generator.pain008.Pain008Generator;
import com.payment.infrastructure.parsing.pain001.Pain001Parser;
import com.payment.infrastructure.parsing.pain008.Pain008Parser;
import com.payment.infrastructure.parsing.mt101.Mt101Parser;
import com.payment.infrastructure.parsing.cfonb160.Cfonb160Parser;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.persistence.arrow.BatchConsumer;
import com.payment.infrastructure.persistence.arrow.TableType;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class GeneratorRoundTripTest {

    @TempDir
    Path tempDir;

    private static BatchConsumer countingConsumer(AtomicLong msg, AtomicLong rem, AtomicLong tx) {
        return (TableType type, VectorSchemaRoot root) -> {
            long count = root.getRowCount();
            switch (type) {
                case MESSAGE -> msg.addAndGet(count);
                case REMITTANCE -> rem.addAndGet(count);
                case TRANSACTION -> tx.addAndGet(count);
            }
        };
    }

    @Test
    void generateAndParsePain001() throws Exception {
        GeneratorSpec spec = new GeneratorSpec(PaymentFormat.PAIN_001, 2, 3, tempDir);
        Pain001Generator generator = new Pain001Generator();
        Path file = generator.generate(spec);
        assertTrue(Files.exists(file));
        assertTrue(file.toString().endsWith(".xml"));

        try (var allocator = new RootAllocator(Long.MAX_VALUE)) {
            var msg = new AtomicLong();
            var rem = new AtomicLong();
            var tx = new AtomicLong();
            Pain001Parser parser = new Pain001Parser();
            ParseStats stats = parser.parse(file, allocator, countingConsumer(msg, rem, tx));
            assertEquals(1, stats.messageRows());
            assertEquals(2, stats.remittanceRows());
            assertEquals(6, stats.transactionRows());
        }
    }

    @Test
    void generateAndParsePain008() throws Exception {
        GeneratorSpec spec = new GeneratorSpec(PaymentFormat.PAIN_008, 1, 2, tempDir);
        Pain008Generator generator = new Pain008Generator();
        Path file = generator.generate(spec);
        assertTrue(Files.exists(file));

        try (var allocator = new RootAllocator(Long.MAX_VALUE)) {
            var msg = new AtomicLong();
            var rem = new AtomicLong();
            var tx = new AtomicLong();
            Pain008Parser parser = new Pain008Parser();
            ParseStats stats = parser.parse(file, allocator, countingConsumer(msg, rem, tx));
            assertEquals(1, stats.messageRows());
            assertEquals(1, stats.remittanceRows());
            assertEquals(2, stats.transactionRows());
        }
    }

    @Test
    void generateAndParseMt101() throws Exception {
        GeneratorSpec spec = new GeneratorSpec(PaymentFormat.MT101, 1, 4, tempDir);
        Mt101Generator generator = new Mt101Generator();
        Path file = generator.generate(spec);
        assertTrue(Files.exists(file));

        try (var allocator = new RootAllocator(Long.MAX_VALUE)) {
            var msg = new AtomicLong();
            var rem = new AtomicLong();
            var tx = new AtomicLong();
            Mt101Parser parser = new Mt101Parser();
            ParseStats stats = parser.parse(file, allocator, countingConsumer(msg, rem, tx));
            assertEquals(1, stats.messageRows());
            assertEquals(4, stats.transactionRows());
        }
    }

    @Test
    void generateAndParseCfonb160() throws Exception {
        GeneratorSpec spec = new GeneratorSpec(PaymentFormat.CFONB_160, 1, 3, tempDir);
        Cfonb160Generator generator = new Cfonb160Generator();
        Path file = generator.generate(spec);
        assertTrue(Files.exists(file));

        try (var allocator = new RootAllocator(Long.MAX_VALUE)) {
            var msg = new AtomicLong();
            var rem = new AtomicLong();
            var tx = new AtomicLong();
            Cfonb160Parser parser = new Cfonb160Parser();
            ParseStats stats = parser.parse(file, allocator, countingConsumer(msg, rem, tx));
            assertEquals(1, stats.messageRows());
            assertEquals(1, stats.remittanceRows());
            assertEquals(3, stats.transactionRows());
        }
    }
}
