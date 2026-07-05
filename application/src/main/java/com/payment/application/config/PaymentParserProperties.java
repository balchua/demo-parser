package com.payment.application.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "payment-parser")
public record PaymentParserProperties(
    InputConfig input,
    BatchConfig batch,
    DuckDbConfig duckdb,
    ExportConfig export,
    MetricsConfig metrics
) {
    public record InputConfig(String file, String format) {}
    public record BatchConfig(int size) {}
    public record DuckDbConfig(String memoryLimit, int threads, String mode, String file) {}
    public record ExportConfig(String outputDir, String compression) {}
    public record MetricsConfig(boolean enabled, boolean prometheus) {
        public MetricsConfig { if (!enabled) prometheus = false; }
    }
}
