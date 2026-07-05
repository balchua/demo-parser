package com.payment.application.service;

import com.payment.application.metrics.ParseMetrics;
import com.payment.application.config.PaymentParserProperties;
import com.payment.infrastructure.persistence.duckdb.DuckDbExporter;
import com.payment.infrastructure.persistence.duckdb.DuckDbFactory;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class ExportService {

    private final PaymentParserProperties properties;
    private final ParseMetrics parseMetrics;

    public ExportService(PaymentParserProperties properties,
                         ParseMetrics parseMetrics) {
        this.properties = properties;
        this.parseMetrics = parseMetrics;
    }

    public ExportResult execute(PaymentParserProperties.ExportConfig config) throws Exception {
        return execute(config, null);
    }

    public ExportResult execute(PaymentParserProperties.ExportConfig config, Connection sharedConn) throws Exception {
        String eventId = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        List<Path> files;
        long start = System.nanoTime();

        boolean ownsConn = sharedConn == null;
        Connection conn = ownsConn ? createConnection() : sharedConn;
        try {
            try (Statement stmt = conn.createStatement()) {
                if (properties.duckdb().memoryLimit() != null) {
                    stmt.execute("SET memory_limit = '" + properties.duckdb().memoryLimit() + "'");
                }
                stmt.execute("SET threads = " + properties.duckdb().threads());
            }
            Path outputDir = config.outputDir() != null ? Path.of(config.outputDir()) : Path.of("./output");
            DuckDbExporter exporter = new DuckDbExporter(conn, outputDir, eventId);
            files = exporter.exportAll();
        } finally {
            if (ownsConn) {
                conn.close();
            }
        }

        long duration = System.nanoTime() - start;
        parseMetrics.recordExport(duration);
        return new ExportResult(files, duration);
    }

    private Connection createConnection() throws Exception {
        DuckDbFactory factory = new DuckDbFactory();
        if ("file".equals(properties.duckdb().mode()) && properties.duckdb().file() != null) {
            return factory.newConnection(properties.duckdb().file());
        }
        return factory.newConnection();
    }

    public record ExportResult(List<Path> files, long durationNanos) {
        public long durationMs() { return durationNanos / 1_000_000; }
    }
}
