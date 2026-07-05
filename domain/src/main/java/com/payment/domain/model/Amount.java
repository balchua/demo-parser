package com.payment.domain.model;

import java.math.BigDecimal;

public record Amount(BigDecimal instructed, String instructedCurrency,
                     BigDecimal equivalent, String equivalentCurrency,
                     BigDecimal exchangeRate) {
}
