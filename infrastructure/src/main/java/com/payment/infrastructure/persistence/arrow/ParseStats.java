package com.payment.infrastructure.persistence.arrow;

public record ParseStats(long messageRows, long remittanceRows, long transactionRows) {
    public long totalRows() { return messageRows + remittanceRows + transactionRows; }
}
