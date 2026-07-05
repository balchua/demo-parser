package com.payment.generator.mt101;

import com.payment.generator.GeneratorSpec;
import com.payment.generator.PaymentFileGenerator;
import java.io.FileWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Random;

public class Mt101Generator implements PaymentFileGenerator {

    private static final List<String> NAMES = List.of(
        "Anna Schmidt", "Max Mustermann", "Erika Musterfrau", "John Doe", "Jane Smith",
        "Pierre Dubois", "Maria Garcia", "Luca Rossi", "Yuki Tanaka", "Olga Ivanova");

    private static final List<String> ACCOUNTS = List.of(
        "DE89370400440532013000", "FR1420041010050500013M02606",
        "GB29NWBK60161331926819", "ES9121000418450200051332",
        "IT60X0542811101000000123456");

    private static final List<String> CURRENCIES = List.of("EUR", "USD", "GBP", "CHF");

    private static final List<BigDecimal> AMOUNTS = List.of(
        new BigDecimal("1250.00"), new BigDecimal("3200.50"), new BigDecimal("980.75"),
        new BigDecimal("5000.00"), new BigDecimal("750.25"), new BigDecimal("12345.67"),
        new BigDecimal("890.10"), new BigDecimal("2345.60"), new BigDecimal("6789.99"),
        new BigDecimal("150.00"));

    private static final List<String> REMITTANCE_INFOS = List.of(
        "Invoice 2024-001", "Order #12345", "Membership fee 2024",
        "Consulting services January", "Software license renewal",
        "Monthly subscription", "Payment for goods delivered",
        "Service charge Q1 2024", "Refund overpayment", "Advance payment");

    private static final List<String> CHARGE_BEARERS = List.of("BEN", "OUR", "SHA");

    private static final Random RANDOM = new Random();

    @Override
    public Path generate(GeneratorSpec spec) throws Exception {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String senderRef = "SR" + timestamp;
        String filename = "mt101_" + timestamp + ".txt";
        Path outputPath = spec.outputDir().resolve(filename);

        try (FileWriter writer = new FileWriter(outputPath.toFile())) {
            int remittanceCount = spec.remittanceCount();
            int maxTx = spec.transactionsPerRemittance();

            int totalTxCount = remittanceCount * maxTx;

            writer.write("{1:F01SENDERBXXX0000000000}{2:O101TIME DESTBXXX0000000000N}");
            writer.write("{4:\n");

            writer.write(":20:" + senderRef + "\n");
            writer.write(":28D:1/1\n");

            String debtorName = pickRandom(NAMES);
            String debtorAccount = pickRandom(ACCOUNTS);
            writer.write(":50H:/" + debtorAccount + "\n");
            writer.write(debtorName + "\n");

            String dateStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyMMdd"));
            writer.write(":30:" + dateStr + "\n");

            int globalTxIndex = 0;
            for (int r = 0; r < remittanceCount; r++) {
                int txCount = maxTx;

                for (int t = 0; t < txCount; t++) {
                    BigDecimal amount = pickRandom(AMOUNTS);
                    String currency = pickRandom(CURRENCIES);
                    String amountStr = amount.setScale(2, RoundingMode.HALF_UP)
                        .toString().replace('.', ',');

                    String txRef = senderRef + String.format("%04d", globalTxIndex);
                    writer.write(":21:" + txRef + "\n");
                    writer.write(":32B:" + currency + amountStr + "\n");

                    String beneficiaryAccount = pickRandom(ACCOUNTS);
                    String beneficiaryName = pickRandom(NAMES);
                    writer.write(":57A:/" + beneficiaryAccount + "\n");
                    writer.write(beneficiaryName + "\n");
                    writer.write(":59" + beneficiaryAccount + "\n");
                    writer.write(beneficiaryName + "\n");

                    String remittanceInfo = pickRandom(REMITTANCE_INFOS);
                    writer.write(":70:/" + remittanceInfo + "\n");
                    writer.write(":71A:" + pickRandom(CHARGE_BEARERS) + "\n");

                    globalTxIndex++;
                }
            }

            writer.write("-}");
            writer.flush();
        }

        return outputPath;
    }

    private static <T> T pickRandom(List<T> list) {
        return list.get(RANDOM.nextInt(list.size()));
    }
}
