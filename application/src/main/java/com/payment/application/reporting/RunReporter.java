package com.payment.application.reporting;

import com.payment.application.service.ExportService;
import com.payment.application.service.ParseAndLoadService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class RunReporter {
    private static final Logger log = LoggerFactory.getLogger(RunReporter.class);

    public void reportParse(ParseAndLoadService.ParseResult result) {
        log.info("=== Payment Parser Summary ===");
        log.info("Input file:   {}", result.inputFile());
        log.info("Format:       {}", result.format());
        log.info("Parse time:   {} ms", result.parseDurationMs());
        log.info("Load time:    {} ms", result.loadDurationMs());
        log.info("Messages:     {}", result.stats().messageRows());
        log.info("Remittances:  {}", result.stats().remittanceRows());
        log.info("Transactions: {}", result.stats().transactionRows());
        log.info("Total rows:   {}", result.stats().totalRows());
        log.info("==============================");
    }

    public void reportExport(ExportService.ExportResult result) {
        log.info("=== Export Summary ===");
        result.files().forEach(f -> log.info("Exported: {}", f));
        log.info("Export time: {} ms", result.durationMs());
        log.info("======================");
    }

}
