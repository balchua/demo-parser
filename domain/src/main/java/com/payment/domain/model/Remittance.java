package com.payment.domain.model;

import java.math.BigDecimal;

public record Remittance(
    String remittanceId,
    String msgId,
    String paymentMethod,
    String requestedExecutionDate,
    String requestedCollectionDate,
    Boolean batchBooking,
    Integer numberOfTransactions,
    BigDecimal controlSum,
    String chargeBearer,
    String chargesAccount,
    PaymentTypeInfo paymentTypeInfo,
    Party debtor,
    Account debtorAccount,
    Agent debtorAgent,
    Party creditor,
    Account creditorAccount,
    Agent creditorAgent,
    String emitterNationalNumber,
    String emitterName,
    String emitterAccountIban,
    String remittanceReference
) {
}
