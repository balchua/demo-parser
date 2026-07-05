package com.payment.infrastructure.persistence.duckdb;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class DuckDbExporter {

    private static final String[] TABLES = {"message", "remittance", "transaction"};

    private final Connection conn;
    private final Path outputDir;
    private final String eventId;

    public DuckDbExporter(Connection conn, Path outputDir, String eventId) {
        this.conn = conn;
        this.outputDir = outputDir;
        this.eventId = eventId;
    }

    public List<Path> exportAll() {
        try {
            Path out = outputDir.resolve(eventId);
            Files.createDirectories(out);
            List<Path> files = new ArrayList<>(TABLES.length);
            try (Statement stmt = conn.createStatement()) {
                for (String table : TABLES) {
                    Path file = out.resolve(table + ".parquet");
                    stmt.execute("COPY " + table + " TO '" + file.toAbsolutePath()
                        + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
                    files.add(file);
                }
            }
            return Collections.unmodifiableList(files);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to export tables to Parquet", e);
        } catch (java.io.IOException e) {
            throw new RuntimeException("Failed to create output directory", e);
        }
    }
}
