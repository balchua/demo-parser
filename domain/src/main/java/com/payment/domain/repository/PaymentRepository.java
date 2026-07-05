package com.payment.domain.repository;

import com.payment.domain.model.Message;
import com.payment.domain.model.Remittance;
import com.payment.domain.model.Transaction;
import java.util.stream.Stream;

public interface PaymentRepository {
    Stream<Message> streamMessages();
    Stream<Remittance> streamRemittances();
    Stream<Transaction> streamTransactions();
    long countMessages();
    long countRemittances();
    long countTransactions();
}
