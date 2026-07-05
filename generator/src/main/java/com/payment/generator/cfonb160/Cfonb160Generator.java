package com.payment.generator.cfonb160;

import com.payment.generator.GeneratorSpec;
import com.payment.generator.PaymentFileGenerator;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Random;

public class Cfonb160Generator implements PaymentFileGenerator {

    private static final List<String> NAMES = List.of(
        "Anna Schmidt", "Max Mustermann", "Erika Musterfrau", "John Doe", "Jane Smith",
        "Pierre Dubois", "Maria Garcia", "Luca Rossi", "Yuki Tanaka", "Olga Ivanova");

    private static final List<String> ACCOUNTS = List.of(
        "1234567890123456789012345678901234",
        "2345678901234567890123456789012345",
        "3456788901234567890123456789012345",
        "4567890123456789012345678901234567",
        "5678901234567890123456789012345678");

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

    private static final Random RANDOM = new Random();

    @Override
    public Path generate(GeneratorSpec spec) throws Exception {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String filename = "cfonb160_" + timestamp + ".txt";
        Path outputPath = spec.outputDir().resolve(filename);

        try (var writer = new OutputStreamWriter(new FileOutputStream(outputPath.toFile()), StandardCharsets.ISO_8859_1)) {
            int remittanceCount = spec.remittanceCount();
            int maxTx = spec.transactionsPerRemittance();

            String bankCode = String.format("%02d", RANDOM.nextInt(99) + 1);
            String dateMMdd = LocalDate.now().format(DateTimeFormatter.ofPattern("MMdd"));
            String senderName = pickRandom(NAMES);
            String senderAccount = pickRandom(ACCOUNTS);

            String record03 = buildRecord03(bankCode, dateMMdd, senderName, senderAccount);
            writer.write(record03 + "\n");

            BigDecimal totalCtrl = BigDecimal.ZERO;
            int globalTxIndex = 0;
            String batchRef = timestamp.substring(4);

            for (int r = 0; r < remittanceCount; r++) {
                int txCount = maxTx;

                for (int t = 0; t < txCount; t++) {
                    BigDecimal amount = pickRandom(AMOUNTS);
                    totalCtrl = totalCtrl.add(amount);

                    String opCode = pickRandom(List.of("01", "04", "05"));
                    String beneficiaryName = pickRandom(NAMES);
                    String beneficiaryAccount = pickRandom(ACCOUNTS);
                    String label = pickRandom(REMITTANCE_INFOS);

                    String record06 = buildRecord06(opCode, beneficiaryName, beneficiaryAccount, amount, dateMMdd, label);
                    writer.write(record06 + "\n");

                    String record07 = buildRecord07(label, batchRef, globalTxIndex);
                    writer.write(record07 + "\n");

                    globalTxIndex++;
                }
            }

            String record08 = buildRecord08(bankCode, dateMMdd, totalCtrl, globalTxIndex);
            writer.write(record08 + "\n");

            writer.flush();
        }

        return outputPath;
    }

    /** 03 header: op=08, bank(6), date(5=MMdd+space), name(24), account(34), currency(3=EUR), filler(84) */
    private String buildRecord03(String bankCode, String dateMMdd, String name, String account) {
        StringBuilder sb = new StringBuilder();
        sb.append("03");
        sb.append("08");
        sb.append(padLeft(bankCode, 6, '0'));
        sb.append(padRight(dateMMdd, 5));
        sb.append(padRight(name, 24));
        sb.append(padRight(account, 34));
        sb.append("EUR");
        sb.append(padRight("", 84));
        return padRight(sb.toString(), 160);
    }

    /** 06 transaction: opcode(2), name(24), account(34), amount(15), date(5=MMdd+space), label(78) */
    private String buildRecord06(String opCode, String name, String account, BigDecimal amount, String dateMMdd, String label) {
        StringBuilder sb = new StringBuilder();
        sb.append("06");
        sb.append(padRight(opCode, 2));
        sb.append(padRight(name, 24));
        sb.append(padRight(account, 34));
        sb.append(encodeCfonbAmount(amount, 15));
        sb.append(padRight(dateMMdd, 5));
        sb.append(padRight(label, 78));
        return padRight(sb.toString(), 160);
    }

    /** 07 complementary: filler(2), ref(16), remittance_info(140) */
    private String buildRecord07(String remittanceInfo, String batchRef, int txIndex) {
        StringBuilder sb = new StringBuilder();
        sb.append("07");
        sb.append(padRight("", 2));
        sb.append(padRight(batchRef + String.format("%04d", txIndex), 16));
        sb.append(padRight(remittanceInfo, 140));
        return padRight(sb.toString(), 160);
    }

    /** 08 footer: op=08, bank(6), date(5=MMdd+space), total(15), count(8), currency(3=EUR), filler */
    private String buildRecord08(String bankCode, String dateMMdd, BigDecimal totalAmount, int txCount) {
        StringBuilder sb = new StringBuilder();
        sb.append("08");
        sb.append("08");
        sb.append(padLeft(bankCode, 6, '0'));
        sb.append(padRight(dateMMdd, 5));
        sb.append(encodeCfonbAmount(totalAmount, 15));
        sb.append(padLeft(String.valueOf(txCount), 8, '0'));
        sb.append("EUR");
        sb.append(padRight("", 119));
        return padRight(sb.toString(), 160);
    }

    private String encodeCfonbAmount(BigDecimal amount, int length) {
        String plain = amount.setScale(2, RoundingMode.HALF_UP).toString().replace(".", "").replace(",", "");
        String padded = "0".repeat(Math.max(0, length - plain.length())) + plain;
        char[] chars = padded.toCharArray();
        if (chars.length > 0) {
            int lastIdx = chars.length - 1;
            char last = chars[lastIdx];
            if (last >= '0' && last <= '9') {
                int val = last - '0';
                if (amount.signum() >= 0) {
                    val = val | 0xC0;
                } else {
                    val = val | 0xD0;
                }
                chars[lastIdx] = (char) val;
            }
        }
        return new String(chars);
    }

    private String padRight(String value, int length) {
        if (value == null) {
            value = "";
        }
        if (value.length() > length) {
            return value.substring(0, length);
        }
        StringBuilder sb = new StringBuilder(value);
        while (sb.length() < length) {
            sb.append(' ');
        }
        return sb.toString();
    }

    private String padLeft(String value, int length, char padChar) {
        if (value == null) {
            value = "";
        }
        if (value.length() >= length) {
            return value;
        }
        return String.valueOf(padChar).repeat(length - value.length()) + value;
    }

    private static <T> T pickRandom(List<T> list) {
        return list.get(RANDOM.nextInt(list.size()));
    }
}
