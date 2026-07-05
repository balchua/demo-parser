package com.payment.generator;

import com.payment.domain.model.PaymentFormat;
import com.payment.generator.cfonb160.Cfonb160Generator;
import com.payment.generator.mt101.Mt101Generator;
import com.payment.generator.pain001.Pain001Generator;
import com.payment.generator.pain008.Pain008Generator;
import java.nio.file.Files;
import java.nio.file.Path;

public class GeneratorMain {
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: java -jar payment-generator.jar <format> <remittance-count> <tx-count> [output-dir]");
            System.err.println("  format: pain001 | pain008 | cfonb160 | mt101");
            System.exit(1);
        }

        PaymentFormat format = switch (args[0].toLowerCase()) {
            case "pain001" -> PaymentFormat.PAIN_001;
            case "pain008" -> PaymentFormat.PAIN_008;
            case "cfonb160" -> PaymentFormat.CFONB_160;
            case "mt101" -> PaymentFormat.MT101;
            default -> PaymentFormat.valueOf(args[0].toUpperCase().replace('-', '_'));
        };
        int remittanceCount = Integer.parseInt(args[1]);
        int txCount = Integer.parseInt(args[2]);
        Path outputDir = args.length > 3 ? Path.of(args[3]) : Path.of("./test-data");

        Files.createDirectories(outputDir);
        GeneratorSpec spec = new GeneratorSpec(format, remittanceCount, txCount, outputDir);
        PaymentFileGenerator generator = switch (format) {
            case PAIN_001 -> new Pain001Generator();
            case PAIN_008 -> new Pain008Generator();
            case CFONB_160 -> new Cfonb160Generator();
            case MT101 -> new Mt101Generator();
        };

        long start = System.nanoTime();
        Path file = generator.generate(spec);
        long elapsed = (System.nanoTime() - start) / 1_000_000;

        System.out.println("=== Generation Summary ===");
        System.out.println("File:         " + file);
        System.out.println("Format:       " + format);
        System.out.println("Remittances:  " + remittanceCount);
        System.out.println("Transactions: " + txCount + " per remittance");
        System.out.println("Gen time:     " + elapsed + " ms");
        System.out.println("==========================");
    }
}
