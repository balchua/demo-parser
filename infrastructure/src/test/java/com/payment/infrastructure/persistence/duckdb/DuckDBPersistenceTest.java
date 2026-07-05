package com.payment.infrastructure.persistence.duckdb;

import com.payment.domain.model.*;
import com.payment.domain.repository.PaymentRepository;
import com.payment.infrastructure.persistence.arrow.PaymentArrowSchema;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.junit.jupiter.api.*;
import java.math.BigDecimal;
import java.sql.Connection;
import java.util.List;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DuckDBPersistenceTest {

    private Connection conn;
    private DuckDbTableManager tableManager;
    private PaymentRepository repository;

    @BeforeAll
    void setup() throws Exception {
        DuckDbFactory factory = new DuckDbFactory();
        conn = factory.newConnection();
        conn.createStatement().execute("SET memory_limit='128MB'");
        tableManager = new DuckDbTableManager();
        tableManager.createTables(conn);
        repository = new DuckDbPaymentRepository(conn);
    }

    @AfterAll
    void cleanup() throws Exception {
        if (conn != null) conn.close();
    }

    @Order(1)
    @Test
    void tablesExist() throws Exception {
        var rs = conn.createStatement().executeQuery(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name");
        assertTrue(rs.next());
    }

    @Order(2)
    @Test
    void insertAndQueryMessage() throws Exception {
        conn.createStatement().execute(
            "INSERT INTO message (msg_id, creation_datetime, number_of_transactions, control_sum, message_format) VALUES ('MSG-TEST-1', '2026-07-05T10:00:00', 3, 150.00, 'PAIN.001')");
        var msgList = repository.streamMessages().collect(Collectors.toList());
        assertTrue(msgList.stream().anyMatch(m -> "MSG-TEST-1".equals(m.msgId())));
    }

    @Order(3)
    @Test
    void insertAndQueryRemittance() throws Exception {
        conn.createStatement().execute(
            "INSERT INTO message (msg_id, creation_datetime, number_of_transactions, control_sum, message_format) " +
            "VALUES ('MSG-REM-TEST', '2026-07-05T10:00:00', 3, 150.00, 'PAIN.001')");
        conn.createStatement().execute(
            "INSERT INTO remittance (remittance_id, msg_id, payment_method, number_of_transactions) " +
            "VALUES ('REM-TEST-1', 'MSG-REM-TEST', 'TRF', 1)");
        var list = repository.streamRemittances().collect(Collectors.toList());
        assertTrue(list.stream().anyMatch(r -> "REM-TEST-1".equals(r.remittanceId())));
    }

    @Order(4)
    @Test
    void insertAndQueryTransaction() throws Exception {
        conn.createStatement().execute(
            "INSERT INTO message (msg_id, creation_datetime, number_of_transactions, control_sum, message_format) " +
            "VALUES ('MSG-TX-TEST', '2026-07-05T10:00:00', 3, 150.00, 'PAIN.001')");
        conn.createStatement().execute(
            "INSERT INTO remittance (remittance_id, msg_id, payment_method, number_of_transactions) " +
            "VALUES ('REM-TX-TEST', 'MSG-TX-TEST', 'TRF', 1)");
        conn.createStatement().execute(
            "INSERT INTO transaction (transaction_id, remittance_id, instruction_id, end_to_end_id) " +
            "VALUES ('TX-TEST-1', 'REM-TX-TEST', 'INSTR-1', 'E2E-1')");
        var list = repository.streamTransactions().collect(Collectors.toList());
        assertTrue(list.stream().anyMatch(t -> "TX-TEST-1".equals(t.transactionId())));
    }

    @Order(5)
    @Test
    void countMethods() {
        assertTrue(repository.countMessages() >= 1);
        assertTrue(repository.countRemittances() >= 1);
        assertTrue(repository.countTransactions() >= 1);
    }

    @Order(6)
    @Test
    void exportToParquet() throws Exception {
        var exporter = new DuckDbExporter(conn, java.nio.file.Path.of("target/test-output"), "test-run");
        List<java.nio.file.Path> files = exporter.exportAll();
        assertEquals(3, files.size());
        files.forEach(f -> assertTrue(java.nio.file.Files.exists(f)));
    }
}
