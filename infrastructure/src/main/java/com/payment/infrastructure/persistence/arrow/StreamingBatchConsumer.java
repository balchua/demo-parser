package com.payment.infrastructure.persistence.arrow;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Schema;
import org.duckdb.DuckDBConnection;

public class StreamingBatchConsumer implements BatchConsumer, AutoCloseable {

    private final Connection conn;
    private final RootAllocator allocator;
    private int batchCounter;

    public StreamingBatchConsumer(Connection conn, RootAllocator allocator, String eventId) {
        this.conn = conn;
        this.allocator = allocator;
        this.batchCounter = 0;
    }

    @Override
    public void accept(TableType tableType, VectorSchemaRoot root) {
        String tmpName = tableType.name().toLowerCase() + "_batch_" + batchCounter++;
        SingleBatchArrowReader reader = new SingleBatchArrowReader(root, allocator);
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator);
        try {
            Data.exportArrayStream(allocator, reader, stream);
            DuckDBConnection duckConn = conn.unwrap(DuckDBConnection.class);
            duckConn.registerArrowStream(tmpName, stream);
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("INSERT INTO " + tableType.name().toLowerCase()
                    + " SELECT * FROM " + tmpName);
                stmt.execute("DROP VIEW IF EXISTS " + tmpName);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to insert batch into DuckDB", e);
        } finally {
            closeSilently(stream);
            closeSilently(reader);
        }
    }

    @Override
    public void close() {
    }

    private static void closeSilently(AutoCloseable c) {
        if (c != null) {
            try { c.close(); } catch (Exception ignored) {}
        }
    }

    private static final class SingleBatchArrowReader extends ArrowReader {
        private final VectorSchemaRoot source;
        private final VectorSchemaRoot sharedRoot;
        private boolean loaded;

        SingleBatchArrowReader(VectorSchemaRoot source, BufferAllocator allocator) {
            super(allocator);
            this.source = source;
            this.sharedRoot = VectorSchemaRoot.create(source.getSchema(), allocator);
        }

        @Override
        public boolean loadNextBatch() throws IOException {
            if (loaded) return false;
            loaded = true;
            try (ArrowRecordBatch rb = new VectorUnloader(source).getRecordBatch()) {
                new VectorLoader(sharedRoot).load(rb);
                sharedRoot.setRowCount(source.getRowCount());
            }
            return true;
        }

        @Override
        public VectorSchemaRoot getVectorSchemaRoot() {
            return sharedRoot;
        }

        @Override
        public long bytesRead() {
            return 0;
        }

        @Override
        protected void closeReadSource() throws IOException {
            sharedRoot.close();
        }

        @Override
        protected Schema readSchema() {
            return sharedRoot.getSchema();
        }
    }
}
