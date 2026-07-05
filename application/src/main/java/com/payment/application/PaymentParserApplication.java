package com.payment.application;

import com.payment.application.config.PaymentParserProperties;
import com.payment.application.reporting.RunReporter;
import com.payment.application.service.ExportService;
import com.payment.application.service.ParseAndLoadService;
import com.payment.infrastructure.persistence.duckdb.DuckDbFactory;
import java.sql.Connection;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class PaymentParserApplication implements CommandLineRunner {

    private final PaymentParserProperties properties;
    private final ParseAndLoadService parseAndLoadService;
    private final ExportService exportService;
    private final RunReporter runReporter;

    public PaymentParserApplication(PaymentParserProperties properties,
                                    ParseAndLoadService parseAndLoadService,
                                    ExportService exportService,
                                    RunReporter runReporter) {
        this.properties = properties;
        this.parseAndLoadService = parseAndLoadService;
        this.exportService = exportService;
        this.runReporter = runReporter;
    }

    public static void main(String[] args) {
        SpringApplication.run(PaymentParserApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        boolean hasInput = properties.input() != null;
        boolean hasExport = properties.export() != null;
        DuckDbFactory factory = new DuckDbFactory();
        if (hasInput && hasExport) {
            try (Connection conn = createSharedConnection(factory)) {
                var parseResult = parseAndLoadService.execute(properties.input(), conn);
                runReporter.reportParse(parseResult);
                // debug: check DuckDB content after load
                try (var stmt = conn.createStatement()) {
                    for (String tbl : new String[]{"message", "remittance", "transaction"}) {
                        try (var rs = stmt.executeQuery("SELECT * FROM " + tbl + " LIMIT 3")) {
                            int cols = rs.getMetaData().getColumnCount();
                            while (rs.next()) {
                                var sb = new StringBuilder(tbl + ":");
                                for (int i = 1; i <= cols; i++) {
                                    Object v = rs.getObject(i);
                                    sb.append(" ").append(rs.getMetaData().getColumnName(i)).append("=")
                                      .append(v == null ? "NULL" : "'" + v.toString().substring(0, Math.min(v.toString().length(), 40)) + "'");
                                }
                                System.out.println("[DEBUG] " + sb);
                            }
                        }
                    }
                }
                var exportResult = exportService.execute(properties.export(), conn);
                runReporter.reportExport(exportResult);
            }
        } else {
            if (hasInput) {
                var parseResult = parseAndLoadService.execute(properties.input());
                runReporter.reportParse(parseResult);
            }
            if (hasExport) {
                var exportResult = exportService.execute(properties.export());
                runReporter.reportExport(exportResult);
            }
        }
    }

    private Connection createSharedConnection(DuckDbFactory factory) throws Exception {
        if ("file".equals(properties.duckdb().mode()) && properties.duckdb().file() != null) {
            return factory.newConnection(properties.duckdb().file());
        }
        return factory.newConnection();
    }
}
