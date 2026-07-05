package com.payment.generator.pain008;

import com.payment.generator.GeneratorSpec;
import com.payment.generator.PaymentFileGenerator;
import java.io.FileOutputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamWriter;

public class Pain008Generator implements PaymentFileGenerator {

    private static final List<String> NAMES = List.of(
        "Anna Schmidt", "Max Mustermann", "Erika Musterfrau", "John Doe", "Jane Smith",
        "Pierre Dubois", "Maria Garcia", "Luca Rossi", "Yuki Tanaka", "Olga Ivanova");

    private static final List<String> IBANS = List.of(
        "DE89370400440532013000", "FR1420041010050500013M02606",
        "GB29NWBK60161331926819", "ES9121000418450200051332",
        "IT60X0542811101000000123456", "NL91ABNA0417164300",
        "CH9300762011623852957", "AT611904300234573201",
        "BE68539007547034", "DK5000400440116243");

    private static final List<String> BICS = List.of(
        "COBADEFFXXX", "BNPAFRPPXXX", "NWBKGB2LXXX", "BBVAESMMXXX",
        "UNCRITMMXXX", "ABNANL2AXXX", "CRESCHZZXXX", "BKAUATWWXXX",
        "GEBABEBBXXX", "DABADKKKXXX");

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

    private static final List<String> MANDATE_IDS = List.of(
        "MD-2024-001", "MD-2024-002", "MD-2024-003", "MD-2024-004", "MD-2024-005");

    private static final Random RANDOM = new Random();

    @Override
    public Path generate(GeneratorSpec spec) throws Exception {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String filename = "pain008_" + timestamp + ".xml";
        Path outputPath = spec.outputDir().resolve(filename);

        try (FileOutputStream fos = new FileOutputStream(outputPath.toFile())) {
            XMLOutputFactory factory = XMLOutputFactory.newInstance();
            XMLStreamWriter writer = factory.createXMLStreamWriter(fos, "UTF-8");

            writer.writeStartDocument("UTF-8", "1.0");
            writer.writeStartElement("CstmrDrctDbtInitn");
            writer.writeDefaultNamespace("urn:iso:std:iso:20022:tech:xsd:pain.008.001.09");

            int remittanceCount = spec.remittanceCount();
            int maxTx = spec.transactionsPerRemittance();
            int totalTxs = remittanceCount * maxTx;

            List<BigDecimal> allAmounts = new ArrayList<>(totalTxs);
            BigDecimal ctrlSum = BigDecimal.ZERO;
            for (int i = 0; i < totalTxs; i++) {
                BigDecimal amount = pickRandom(AMOUNTS);
                allAmounts.add(amount);
                ctrlSum = ctrlSum.add(amount);
            }

            int amountIdx = 0;

            writer.writeStartElement("GrpHdr");
            writer.writeStartElement("MsgId");
            writer.writeCharacters(UUID.randomUUID().toString().replace("-", "").substring(0, 16));
            writer.writeEndElement();
            writer.writeStartElement("CreDtTm");
            writer.writeCharacters(LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")));
            writer.writeEndElement();
            writer.writeStartElement("NbOfTxs");
            writer.writeCharacters(String.valueOf(totalTxs));
            writer.writeEndElement();
            writer.writeStartElement("CtrlSum");
            writer.writeCharacters(ctrlSum.setScale(2, RoundingMode.HALF_UP).toString());
            writer.writeEndElement();
            writer.writeStartElement("InitgPty");
            writer.writeStartElement("Nm");
            writer.writeCharacters("ACME Payments Inc.");
            writer.writeEndElement();
            writer.writeStartElement("Id");
            writer.writeCharacters("ACC-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase());
            writer.writeEndElement();
            writer.writeEndElement();
            writer.writeEndElement();

            for (int r = 0; r < remittanceCount; r++) {
                int txCount = maxTx;

                writer.writeStartElement("PmtInf");
                writer.writeStartElement("PmtInfId");
                writer.writeCharacters("PMT-" + timestamp + "-" + r);
                writer.writeEndElement();
                writer.writeStartElement("PmtMtd");
                writer.writeCharacters("DD");
                writer.writeEndElement();
                writer.writeStartElement("ReqdExctnDt");
                writer.writeCharacters(LocalDateTime.now().plusDays(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")));
                writer.writeEndElement();

                writer.writeStartElement("Cdtr");
                writer.writeStartElement("Nm");
                writer.writeCharacters(pickRandom(NAMES));
                writer.writeEndElement();
                writer.writeEndElement();

                writer.writeStartElement("CdtrAcct");
                writer.writeStartElement("Id");
                writer.writeStartElement("IBAN");
                writer.writeCharacters(pickRandom(IBANS));
                writer.writeEndElement();
                writer.writeEndElement();
                writer.writeEndElement();

                writer.writeStartElement("CdtrAgt");
                writer.writeStartElement("FinInstnId");
                writer.writeStartElement("BICFI");
                writer.writeCharacters(pickRandom(BICS));
                writer.writeEndElement();
                writer.writeEndElement();
                writer.writeEndElement();

                for (int t = 0; t < txCount; t++) {
                    BigDecimal amount = allAmounts.get(amountIdx++);

                    writer.writeStartElement("DrctDbtTxInf");
                    writer.writeStartElement("PmtId");
                    writer.writeStartElement("EndToEndId");
                    writer.writeCharacters("E2E-" + r + "-" + t);
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("DrctDbtTx");
                    writer.writeStartElement("MndtId");
                    writer.writeCharacters(pickRandom(MANDATE_IDS));
                    writer.writeEndElement();
                    writer.writeStartElement("DtOfSgntr");
                    writer.writeCharacters(LocalDate.now().minusMonths(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")));
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("Amt");
                    writer.writeStartElement("InstdAmt");
                    writer.writeAttribute("Ccy", pickRandom(CURRENCIES));
                    writer.writeCharacters(amount.setScale(2, RoundingMode.HALF_UP).toString());
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("Dbtr");
                    writer.writeStartElement("Nm");
                    writer.writeCharacters(pickRandom(NAMES));
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("DbtrAcct");
                    writer.writeStartElement("Id");
                    writer.writeStartElement("IBAN");
                    writer.writeCharacters(pickRandom(IBANS));
                    writer.writeEndElement();
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("DbtrAgt");
                    writer.writeStartElement("FinInstnId");
                    writer.writeStartElement("BICFI");
                    writer.writeCharacters(pickRandom(BICS));
                    writer.writeEndElement();
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeStartElement("RmtInf");
                    writer.writeStartElement("Ustrd");
                    writer.writeCharacters(pickRandom(REMITTANCE_INFOS));
                    writer.writeEndElement();
                    writer.writeEndElement();

                    writer.writeEndElement();
                }

                writer.writeEndElement();
            }

            writer.writeEndElement();
            writer.writeEndDocument();
            writer.flush();
            writer.close();
        }

        return outputPath;
    }

    private static <T> T pickRandom(List<T> list) {
        return list.get(RANDOM.nextInt(list.size()));
    }
}
