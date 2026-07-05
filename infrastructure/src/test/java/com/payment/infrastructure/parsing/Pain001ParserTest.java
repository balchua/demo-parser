package com.payment.infrastructure.parsing;

import com.payment.infrastructure.persistence.arrow.BatchCollector;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.parsing.pain001.Pain001Parser;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;

class Pain001ParserTest {

    @Test
    void parseSimplePain001() throws Exception {
        String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            + "<Document xmlns=\"urn:iso:std:iso:20022:tech:xsd:pain.001.001.09\">"
            + "<CstmrCdtTrfInitn>"
            + "<GrpHdr>"
            + "<MsgId>MSG-20260705-001</MsgId>"
            + "<CreDtTm>2026-07-05T10:00:00</CreDtTm>"
            + "<NbOfTxs>1</NbOfTxs>"
            + "<CtrlSum>100.50</CtrlSum>"
            + "<InitgPty><Nm>Test Corp</Nm></InitgPty>"
            + "</GrpHdr>"
            + "<PmtInf>"
            + "<PmtInfId>REM-001</PmtInfId>"
            + "<PmtMtd>TRF</PmtMtd>"
            + "<ReqdExctnDt><Dt>2026-07-06</Dt></ReqdExctnDt>"
            + "<Dbtr><Nm>Debtor Inc</Nm></Dbtr>"
            + "<DbtrAcct><Id><IBAN>FR7630001007941234567890185</IBAN></Id></DbtrAcct>"
            + "<CdtTrfTxInf>"
            + "<PmtId><InstrId>INSTR-001</InstrId><EndToEndId>E2E-001</EndToEndId></PmtId>"
            + "<Amt><InstdAmt Ccy=\"EUR\">100.50</InstdAmt></Amt>"
            + "<Cdtr><Nm>Creditor SARL</Nm></Cdtr>"
            + "<CdtrAcct><Id><IBAN>DE89370400440532013000</IBAN></Id></CdtrAcct>"
            + "</CdtTrfTxInf>"
            + "</PmtInf>"
            + "</CstmrCdtTrfInitn>"
            + "</Document>";

        Path tempFile = Files.createTempFile("pain001-test-", ".xml");
        Files.writeString(tempFile, xml);

        try (var allocator = new RootAllocator(Long.MAX_VALUE);
             var collector = new BatchCollector()) {

            Pain001Parser parser = new Pain001Parser();
            ParseStats stats = parser.parse(tempFile, allocator, collector);

            assertEquals(1, stats.messageRows());
            assertEquals(1, stats.remittanceRows());
            assertEquals(1, stats.transactionRows());
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }
}
