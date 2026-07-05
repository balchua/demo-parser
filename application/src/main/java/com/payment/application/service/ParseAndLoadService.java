package com.payment.application.service;

import com.payment.application.metrics.ParseMetrics;
import com.payment.application.config.PaymentParserProperties;
import com.payment.domain.model.PaymentFormat;
import com.payment.infrastructure.parsing.PaymentParser;
import com.payment.infrastructure.parsing.cfonb160.Cfonb160Parser;
import com.payment.infrastructure.parsing.mt101.Mt101Parser;
import com.payment.infrastructure.parsing.pain001.Pain001Parser;
import com.payment.infrastructure.parsing.pain008.Pain008Parser;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.persistence.arrow.StreamingBatchConsumer;
import com.payment.infrastructure.persistence.duckdb.DuckDbFactory;
import com.payment.infrastructure.persistence.duckdb.DuckDbTableManager;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.UUID;
import org.apache.arrow.memory.RootAllocator;
import org.springframework.stereotype.Service;

@Service
public class ParseAndLoadService {

    private final PaymentParserProperties properties;
    private final ParseMetrics parseMetrics;
    private final MeterRegistry meterRegistry;

    public ParseAndLoadService(PaymentParserProperties properties,
                               ParseMetrics parseMetrics,
                               MeterRegistry meterRegistry) {
        this.properties = properties;
        this.parseMetrics = parseMetrics;
        this.meterRegistry = meterRegistry;
    }

    public ParseResult execute(PaymentParserProperties.InputConfig input) throws Exception {
        return execute(input, null);
    }

    public ParseResult execute(PaymentParserProperties.InputConfig input, Connection sharedConn) throws Exception {
        Path inputFile = Path.of(input.file());
        PaymentFormat format = resolveFormat(input);
        PaymentParser parser = resolveParser(format);

        String eventId = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        ParseStats stats;
        long parseDurationNanos;
        long loadDurationNanos;

        boolean ownsConn = sharedConn == null;
        Connection conn = ownsConn ? createConnection() : sharedConn;
        try (RootAllocator allocator = new RootAllocator(512 * 1024 * 1024);
             StreamingBatchConsumer consumer = new StreamingBatchConsumer(conn, allocator, eventId)) {

            configureConnection(conn);
            new DuckDbTableManager().createTables(conn);

            long parseStart = System.nanoTime();
            stats = parser.parse(inputFile, allocator, consumer);
            parseDurationNanos = System.nanoTime() - parseStart;

            long loadStart = System.nanoTime();
            consumer.close();
            loadDurationNanos = System.nanoTime() - loadStart;
        } finally {
            if (ownsConn) {
                conn.close();
            }
        }

        parseMetrics.recordParse(format, parseDurationNanos, stats);
        parseMetrics.recordLoad(loadDurationNanos, stats);

        return new ParseResult(inputFile, format, stats, parseDurationNanos, loadDurationNanos);
    }

    private Connection createConnection() throws Exception {
        DuckDbFactory factory = new DuckDbFactory();
        if ("file".equals(properties.duckdb().mode()) && properties.duckdb().file() != null) {
            return factory.newConnection(properties.duckdb().file());
        }
        return factory.newConnection();
    }

    private void configureConnection(Connection conn) throws Exception {
        try (Statement stmt = conn.createStatement()) {
            if (properties.duckdb().memoryLimit() != null) {
                stmt.execute("SET memory_limit = '" + properties.duckdb().memoryLimit() + "'");
            }
            stmt.execute("SET threads = " + properties.duckdb().threads());
        }
    }

    private PaymentFormat resolveFormat(PaymentParserProperties.InputConfig input) {
        String format = input.format();
        if (format == null || format.isBlank() || "auto".equalsIgnoreCase(format)) {
            return resolveFormatFromExtension(input.file());
        }
        return PaymentFormat.valueOf(format.toUpperCase().replace('-', '_'));
    }

    private PaymentFormat resolveFormatFromExtension(String filename) {
        String lower = filename.toLowerCase();
        if (lower.endsWith(".xml")) return PaymentFormat.PAIN_001;
        if (lower.endsWith(".txt") && lower.contains("cfonb")) return PaymentFormat.CFONB_160;
        if (lower.endsWith(".txt")) return PaymentFormat.MT101;
        return PaymentFormat.PAIN_001;
    }

    private PaymentParser resolveParser(PaymentFormat format) {
        int batchSize = properties.batch().size();
        return switch (format) {
            case MT101 -> new Mt101Parser(batchSize);
            case PAIN_001 -> new Pain001Parser(batchSize);
            case PAIN_008 -> new Pain008Parser(batchSize);
            case CFONB_160 -> new Cfonb160Parser(batchSize);
        };
    }

    public record ParseResult(
        Path inputFile,
        PaymentFormat format,
        ParseStats stats,
        long parseDurationNanos,
        long loadDurationNanos
    ) {
        public long parseDurationMs() { return parseDurationNanos / 1_000_000; }
        public long loadDurationMs() { return loadDurationNanos / 1_000_000; }
    }
}
