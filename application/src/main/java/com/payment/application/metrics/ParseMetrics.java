package com.payment.application.metrics;

import com.payment.domain.model.PaymentFormat;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class ParseMetrics {
    private final MeterRegistry registry;
    private final Timer parseTimer;
    private final Timer loadTimer;
    private final Timer exportTimer;
    private final Timer generateTimer;
    private final Counter rowsParsed;

    public ParseMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.parseTimer = Timer.builder("payment.parser.parse.duration")
            .description("Time to parse input file")
            .register(registry);
        this.loadTimer = Timer.builder("payment.parser.load.duration")
            .description("Time to load data into DuckDB")
            .register(registry);
        this.exportTimer = Timer.builder("payment.parser.export.duration")
            .description("Time to export DuckDB to Parquet")
            .register(registry);
        this.generateTimer = Timer.builder("payment.parser.generate.duration")
            .description("Time to generate test data")
            .register(registry);
        this.rowsParsed = Counter.builder("payment.parser.rows.parsed")
            .description("Rows parsed per table type")
            .register(registry);
    }

    public void recordParse(PaymentFormat format, long nanos, ParseStats stats) {
        parseTimer.record(Duration.ofNanos(nanos));
        rowsParsed.increment(stats.messageRows());
    }

    public void recordLoad(long nanos, ParseStats stats) {
        loadTimer.record(Duration.ofNanos(nanos));
    }

    public void recordExport(long nanos) {
        exportTimer.record(Duration.ofNanos(nanos));
    }

    public void recordGenerate(PaymentFormat format, long nanos) {
        generateTimer.record(Duration.ofNanos(nanos));
    }
}
