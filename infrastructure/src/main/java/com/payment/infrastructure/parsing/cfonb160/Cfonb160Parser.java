package com.payment.infrastructure.parsing.cfonb160;

import com.payment.infrastructure.parsing.PaymentParser;
import com.payment.infrastructure.persistence.arrow.BatchConsumer;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.persistence.arrow.PaymentArrowSchema;
import com.payment.infrastructure.persistence.arrow.TableType;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.StructVector;
import java.io.BufferedReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public class Cfonb160Parser implements PaymentParser {

    private static final int DEFAULT_BATCH_SIZE = 65536;
    private static final int LINE_LENGTH = 160;

    private final int batchSize;

    private VectorSchemaRoot messageRoot;
    private VectorSchemaRoot remittanceRoot;
    private VectorSchemaRoot transactionRoot;

    private DecimalVector msgCtrlSumV;

    private VarCharVector remittanceIdV;
    private VarCharVector remRequestedExctnDtV;
    private StructVector remEmitter;
    private VarCharVector remEmitterNneV;
    private VarCharVector remEmitterNameV;
    private VarCharVector remEmitterAcctIbanV;
    private VarCharVector remReferenceV;
    private VarCharVector remBankCodeV;

    private VarCharVector txnIdV;
    private VarCharVector txnRemittanceIdV;
    private StructVector txnAmount;
    private DecimalVector txnAmtInstdV;
    private VarCharVector txnAmtCcyV;
    private VarCharVector txnOperationCodeV;
    private VarCharVector txnDueDateV;
    private VarCharVector txnLabelV;
    private VarCharVector txnRecipientNameV;
    private VarCharVector txnRecipientAcctIbanV;
    private DecimalVector txnRecipientAmtV;
    private VarCharVector txnUstrdV;
    private VarCharVector txnStrdV;

    private int msgRow;
    private int remRow;
    private int txnRow;

    public Cfonb160Parser() {
        this(DEFAULT_BATCH_SIZE);
    }

    public Cfonb160Parser(int batchSize) {
        this.batchSize = batchSize;
    }

    @Override
    public ParseStats parse(Path file, BufferAllocator allocator, BatchConsumer consumer) throws Exception {
        messageRoot = VectorSchemaRoot.create(PaymentArrowSchema.messageSchema(), allocator);
        remittanceRoot = VectorSchemaRoot.create(PaymentArrowSchema.remittanceSchema(), allocator);
        transactionRoot = VectorSchemaRoot.create(PaymentArrowSchema.transactionSchema(), allocator);
        cacheMessageVectors();
        cacheRemittanceVectors();
        cacheTransactionVectors();

        messageRoot.allocateNew();
        remittanceRoot.allocateNew();
        transactionRoot.allocateNew();
        msgRow = 0;
        remRow = 0;
        txnRow = 0;

        long msgCount;
        long remCount;
        long txnCount;
        try {
            try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.length() < 2) continue;
                    String recordType = line.substring(0, 2);
                    switch (recordType) {
                        case "03" -> parseRecord03(line);
                        case "06" -> parseRecord06(line);
                        case "07" -> parseRecord07(line);
                        case "08" -> parseRecord08(line);
                    }
                    checkFlush(consumer);
                }
            }

            msgCount = msgRow;
            remCount = remRow;
            txnCount = txnRow;
            flushAll(consumer);
        } finally {
            try { messageRoot.close(); } catch (Exception ignored) {}
            try { remittanceRoot.close(); } catch (Exception ignored) {}
            try { transactionRoot.close(); } catch (Exception ignored) {}
        }
        return new ParseStats(msgCount, remCount, txnCount);
    }

    private void cacheMessageVectors() {
        msgCtrlSumV = (DecimalVector) messageRoot.getVector("control_sum");
    }

    private void cacheRemittanceVectors() {
        remittanceIdV = (VarCharVector) remittanceRoot.getVector("remittance_id");
        remRequestedExctnDtV = (VarCharVector) remittanceRoot.getVector("requested_execution_date");
        remEmitter = (StructVector) remittanceRoot.getVector("emitter");
        remEmitterNneV = (VarCharVector) remEmitter.getChild("national_number");
        remEmitterNameV = (VarCharVector) remEmitter.getChild("name");
        remEmitterAcctIbanV = (VarCharVector) remEmitter.getChild("account_iban");
        remReferenceV = (VarCharVector) remittanceRoot.getVector("remittance_reference");
        remBankCodeV = (VarCharVector) remittanceRoot.getVector("bank_code");
    }

    private void cacheTransactionVectors() {
        txnIdV = (VarCharVector) transactionRoot.getVector("transaction_id");
        txnRemittanceIdV = (VarCharVector) transactionRoot.getVector("remittance_id");
        txnAmount = (StructVector) transactionRoot.getVector("amount");
        txnAmtInstdV = (DecimalVector) txnAmount.getChild("instructed");
        txnAmtCcyV = (VarCharVector) txnAmount.getChild("instructed_currency");
        txnOperationCodeV = (VarCharVector) transactionRoot.getVector("operation_code");
        txnDueDateV = (VarCharVector) transactionRoot.getVector("due_date");
        txnLabelV = (VarCharVector) transactionRoot.getVector("label");
        txnRecipientNameV = (VarCharVector) transactionRoot.getVector("recipient_name");
        txnRecipientAcctIbanV = (VarCharVector) transactionRoot.getVector("recipient_account_iban");
        txnRecipientAmtV = (DecimalVector) transactionRoot.getVector("recipient_amount");
        txnUstrdV = (VarCharVector) transactionRoot.getVector("remittance_info_unstructured");
        txnStrdV = (VarCharVector) transactionRoot.getVector("remittance_info_structured");
    }

    private void parseRecord03(String line) {
        String bankCode = padField(line, 4, 10);
        String dueDate = padField(line, 10, 15);
        String name = padField(line, 15, 39);
        String account = padField(line, 39, 73);

        setVarChar(remBankCodeV, remRow, bankCode);
        setVarChar(remRequestedExctnDtV, remRow, dueDate);
        setVarChar(remEmitterNameV, remRow, name);
        setVarChar(remEmitterAcctIbanV, remRow, account);
        remEmitter.setIndexDefined(remRow);
        remRow++;
    }

    private void parseRecord06(String line) {
        String opCode = padField(line, 2, 4);
        String name = padField(line, 4, 28);
        String account = padField(line, 28, 62);
        String rawAmount = padField(line, 62, 77);
        String dueDate = padField(line, 77, 82);
        String label = padField(line, 82, 160);

        BigDecimal amount = parseCfonbAmount(rawAmount);
        setVarChar(txnRecipientNameV, txnRow, name);
        setVarChar(txnRecipientAcctIbanV, txnRow, account);
        setDecimal(txnRecipientAmtV, txnRow, amount);
        setDecimal(txnAmtInstdV, txnRow, amount);
        if (amount != null) {
            txnAmount.setIndexDefined(txnRow);
        }
        setVarChar(txnDueDateV, txnRow, dueDate);
        setVarChar(txnLabelV, txnRow, label);
        setVarChar(txnOperationCodeV, txnRow, opCode);
        txnRow++;
    }

    private void parseRecord07(String line) {
        String rmtInfo = line.length() > 20 ? line.substring(20).strip() : "";
        setVarChar(txnStrdV, txnRow - 1, rmtInfo);
    }

    private void parseRecord08(String line) {
        String rawSum = line.length() > 15 ? padField(line, 15, 30) : "";
        BigDecimal sum = parseCfonbAmount(rawSum);
        if (sum != null && msgCtrlSumV != null) {
            msgCtrlSumV.setSafe(msgRow, sum);
        }
        msgRow++;
    }

    private static String padField(String line, int start, int end) {
        if (start >= line.length()) return "";
        int actualEnd = Math.min(end, line.length());
        return line.substring(start, actualEnd).strip();
    }

    private static BigDecimal parseCfonbAmount(String raw) {
        if (raw == null) return null;
        String s = raw.strip();
        if (s.isEmpty()) return null;
        char last = s.charAt(s.length() - 1);
        boolean negative = false;
        String numPart;
        if (last == 'C' || last == 'c') {
            numPart = s.substring(0, s.length() - 1);
        } else if (last == 'D' || last == 'd') {
            numPart = s.substring(0, s.length() - 1);
            negative = true;
        } else if (last > 127) {
            byte[] bytes = s.getBytes(StandardCharsets.ISO_8859_1);
            byte lastByte = bytes[bytes.length - 1];
            int unsigned = lastByte & 0xFF;
            int highNibble = (unsigned >> 4) & 0x0F;
            int digitVal = unsigned & 0x0F;
            if (digitVal > 9) digitVal = 0;
            if (highNibble == 0x0D) {
                negative = true;
            }
            numPart = s.substring(0, s.length() - 1) + (char) ('0' + digitVal);
        } else {
            numPart = s.replaceAll("[^0-9]", "");
        }
        numPart = numPart.replaceAll("[^0-9]", "");
        if (numPart.isEmpty()) return null;
        BigDecimal amount = new BigDecimal(numPart);
        amount = amount.movePointLeft(2);
        return negative ? amount.negate() : amount;
    }

    private void checkFlush(BatchConsumer consumer) throws Exception {
        if (remRow >= batchSize) {
            flushRemittances(consumer);
        }
        if (txnRow >= batchSize) {
            flushTransactions(consumer);
        }
        if (msgRow >= batchSize) {
            flushMessages(consumer);
        }
    }

    private void flushMessages(BatchConsumer consumer) throws Exception {
        if (msgRow > 0) {
            messageRoot.setRowCount(msgRow);
            consumer.accept(TableType.MESSAGE, messageRoot);
            messageRoot.allocateNew();
            msgRow = 0;
        }
    }

    private void flushRemittances(BatchConsumer consumer) throws Exception {
        if (remRow > 0) {
            remittanceRoot.setRowCount(remRow);
            consumer.accept(TableType.REMITTANCE, remittanceRoot);
            remittanceRoot.allocateNew();
            remRow = 0;
        }
    }

    private void flushTransactions(BatchConsumer consumer) throws Exception {
        if (txnRow > 0) {
            transactionRoot.setRowCount(txnRow);
            consumer.accept(TableType.TRANSACTION, transactionRoot);
            transactionRoot.allocateNew();
            txnRow = 0;
        }
    }

    private void flushAll(BatchConsumer consumer) throws Exception {
        flushMessages(consumer);
        flushRemittances(consumer);
        flushTransactions(consumer);
    }

    private static void setVarChar(VarCharVector v, int index, String value) {
        if (value != null && !value.isEmpty() && v != null) {
            v.setSafe(index, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void setDecimal(DecimalVector v, int index, BigDecimal value) {
        if (value != null && v != null) {
            v.setSafe(index, value);
        }
    }
}
