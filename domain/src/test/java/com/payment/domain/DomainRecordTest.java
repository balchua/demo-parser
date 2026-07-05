package com.payment.domain;

import com.payment.domain.model.*;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import static org.junit.jupiter.api.Assertions.*;

class DomainRecordTest {

    @Test
    void partyCreation() {
        Party party = new Party("Test Corp", "ID123", "FR", "Paris");
        assertEquals("Test Corp", party.name());
        assertEquals("FR", party.country());
    }

    @Test
    void accountCreation() {
        Account acc = new Account("FR7630001007941234567890185", null, "EUR");
        assertEquals("FR7630001007941234567890185", acc.iban());
        assertEquals("EUR", acc.currency());
    }

    @Test
    void agentCreation() {
        Agent agent = new Agent("BNPAFRPP", "BNP Paribas", "BNPA");
        assertEquals("BNPAFRPP", agent.bic());
    }

    @Test
    void amountCreation() {
        Amount amt = new Amount(new BigDecimal("100.50"), "EUR",
            new BigDecimal("100.50"), "EUR", null);
        assertEquals(0, new BigDecimal("100.50").compareTo(amt.instructed()));
    }

    @Test
    void paymentTypeInfoCreation() {
        PaymentTypeInfo pti = new PaymentTypeInfo("HIGH", "SEPA", null, "CASH", null);
        assertEquals("SEPA", pti.serviceLevelCode());
    }

    @Test
    void messageCreation() {
        Message msg = new Message(
            "MSG001", "2026-07-05T10:00:00", 5, new BigDecimal("500.00"),
            new Party("Corp", "ID1", "FR", null), "PAIN.001",
            null, null, null, null, null, null, null, null, null, null, null, null
        );
        assertEquals("MSG001", msg.msgId());
        assertEquals(5, msg.numberOfTransactions());
    }

    @Test
    void remittanceCreation() {
        Remittance rem = new Remittance(
            "REM001", "MSG001", "TRF", "2026-07-06", null, false,
            2, new BigDecimal("200.00"), "SLEV", null,
            new PaymentTypeInfo(null, null, null, null, null),
            new Party("Debtor", "D1", "DE", null),
            new Account("DE89370400440532013000", null, "EUR"),
            new Agent("DEUTDEFF", null, null),
            null, null, null, null, null, null, null
        );
        assertEquals("REM001", rem.remittanceId());
        assertEquals("TRF", rem.paymentMethod());
    }

    @Test
    void transactionCreation() {
        Transaction tx = new Transaction(
            "TX001", "REM001",
            "INSTR001", "E2E001", null, null,
            new Amount(new BigDecimal("100.00"), "EUR", null, null, null),
            "SLEV", null, null, null, null,
            new PaymentTypeInfo(null, null, null, null, null),
            null, null, null, null, null,
            new Party("Creditor", "C1", "ES", null),
            new Account("ES9121000418450200051332", null, "EUR"),
            new Agent("BBVAESMM", null, null),
            null, null,
            null, null, null, null, null,
            "Payment for invoice INV-2024-001", null,
            null, null, null, null, null,
            null, null, null, null, null,
            null, null, null, null, null,
            null, null
        );
        assertEquals("TX001", tx.transactionId());
        assertEquals("INSTR001", tx.instructionId());
        assertEquals(0, new BigDecimal("100.00").compareTo(tx.amount().instructed()));
    }

    @Test
    void paymentFormatValues() {
        assertEquals(4, PaymentFormat.values().length);
        assertNotNull(PaymentFormat.valueOf("PAIN_001"));
        assertNotNull(PaymentFormat.valueOf("MT101"));
        assertNotNull(PaymentFormat.valueOf("PAIN_008"));
        assertNotNull(PaymentFormat.valueOf("CFONB_160"));
    }
}
