package com.payment.generator;

import java.nio.file.Path;

public interface PaymentFileGenerator {
    Path generate(GeneratorSpec spec) throws Exception;
}
