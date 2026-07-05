package com.payment.domain.model;

public record PaymentTypeInfo(String priority, String serviceLevelCode,
                              String localInstrumentCode, String categoryPurposeCode,
                              String categoryPurposeProprietary) {
}
