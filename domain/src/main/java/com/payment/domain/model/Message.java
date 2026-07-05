package com.payment.domain.model;

import java.math.BigDecimal;

public record Message(
    String msgId,
    String creationDateTime,
    Integer numberOfTransactions,
    BigDecimal controlSum,
    Party initiatingParty,
    String messageFormat,
    String senderReference,
    String customerSpecifiedReference,
    String messageIndexTotal,
    String instructingParty,
    String orderingCustomerId,
    String orderingCustomerName,
    String accountServicingInstitution,
    String sendingInstitution,
    String requestedExecutionDate,
    String authorisation,
    String bankCode,
    String accountNumber
) {
}
