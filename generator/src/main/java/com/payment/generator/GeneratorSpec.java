package com.payment.generator;

import com.payment.domain.model.PaymentFormat;
import java.nio.file.Path;

public record GeneratorSpec(
    PaymentFormat format,
    int remittanceCount,
    int transactionsPerRemittance,
    Path outputDir
) {}
