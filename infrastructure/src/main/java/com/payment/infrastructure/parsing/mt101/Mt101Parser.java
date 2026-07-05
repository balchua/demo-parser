package com.payment.infrastructure.parsing.mt101;

import com.payment.infrastructure.parsing.PaymentParser;
import com.payment.infrastructure.persistence.arrow.BatchConsumer;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.persistence.arrow.PaymentArrowSchema;
import com.payment.infrastructure.persistence.arrow.TableType;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.StructVector;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

public class Mt101Parser implements PaymentParser {

    private static final int DEFAULT_BATCH_SIZE = 65536;

    private final int batchSize;

    private VectorSchemaRoot messageRoot;
    private VectorSchemaRoot transactionRoot;

    private VarCharVector msgIdV;
    private VarCharVector senderRefV;
    private VarCharVector custSpecRefV;
    private VarCharVector msgIdxTotalV;
    private VarCharVector orderingCustNameV;
    private VarCharVector orderingCustIdV;
    private VarCharVector instructingPtyV;
    private VarCharVector sendingInstV;
    private VarCharVector reqdExctnDtV;
    private VarCharVector accountNumberV;
    private VarCharVector msgFormatV;

    private VarCharVector txnIdV;
    private VarCharVector txnInstrIdV;
    private VarCharVector txnEndToEndIdV;
    private StructVector txnAmount;
    private DecimalVector txnAmtInstdV;
    private VarCharVector txnAmtCcyV;
    private VarCharVector txnChargeBearerV;
    private VarCharVector txnPurpCodeV;
    private StructVector txnDbtr;
    private VarCharVector txnDbtrNameV;
    private VarCharVector txnDbtrIdV;
    private StructVector txnDbtrAcct;
    private VarCharVector txnDbtrAcctIbanV;
    private VarCharVector txnUltmtDbtrNameV;
    private VarCharVector txnUltmtDbtrIdV;
    private StructVector txnCdtr;
    private VarCharVector txnCdtrNameV;
    private StructVector txnCdtrAcct;
    private VarCharVector txnCdtrAcctIbanV;
    private VarCharVector txnIntermed1BicV;
    private VarCharVector txnAcctWithInstV;
    private VarCharVector txnUstrdV;
    private VarCharVector txnRgltryRptV;
    private DecimalVector txnOrigAmtV;
    private VarCharVector txnOrigCcyV;
    private DecimalVector txnChargesAmtV;
    private VarCharVector txnBenefNameV;
    private VarCharVector txnBenefAcctV;

    private int msgRow;
    private int txnRow;
    private long totalTxnRows;

    public Mt101Parser() {
        this(DEFAULT_BATCH_SIZE);
    }

    public Mt101Parser(int batchSize) {
        this.batchSize = batchSize;
    }

    @Override
    public ParseStats parse(Path file, BufferAllocator allocator, BatchConsumer consumer) throws Exception {
        messageRoot = VectorSchemaRoot.create(PaymentArrowSchema.messageSchema(), allocator);
        transactionRoot = VectorSchemaRoot.create(PaymentArrowSchema.transactionSchema(), allocator);
        cacheMessageVectors();
        cacheTransactionVectors();

        messageRoot.allocateNew();
        transactionRoot.allocateNew();
        msgRow = 0;
        txnRow = 0;
        totalTxnRows = 0;

        long msgCount;
        long txnCount;
        try {
            String content;
            try {
                content = Files.readString(file);
            } catch (IOException e) {
                throw new RuntimeException("Failed to read file: " + file, e);
            }

            String textBlock = extractTextBlock(content);
            List<String> lines = List.of(textBlock.split("\n", -1));
            boolean inSequenceB = false;
            String currentTag = null;
            StringBuilder currentValue = new StringBuilder();

            for (String rawLine : lines) {
                String line = rawLine.stripTrailing();
                if (line.startsWith(":")) {
                    if (currentTag != null) {
                        String val = currentValue.toString().strip();
                        if (!val.isEmpty()) {
                            if ("21".equals(currentTag)) {
                                if (inSequenceB) {
                                    txnRow++;
                                    flushTransactionIfNeeded(consumer);
                                }
                                inSequenceB = true;
                            }
                            if (inSequenceB) {
                                setTransactionField(currentTag, val);
                            } else {
                                setMessageField(currentTag, val);
                            }
                        }
                    }
                    int sep = line.indexOf(':', 1);
                    if (sep > 1) {
                        currentTag = line.substring(1, sep);
                        String rest = line.substring(sep + 1).strip();
                        currentValue = new StringBuilder(rest);
                    } else {
                        currentTag = null;
                        currentValue = new StringBuilder();
                    }
                } else if (currentTag != null) {
                    if (!line.isEmpty() && !line.equals("-")) {
                        if (!currentValue.isEmpty()) currentValue.append('\n');
                        currentValue.append(line.strip());
                    }
                }
            }

            if (currentTag != null) {
                String val = currentValue.toString().strip();
                if (!val.isEmpty()) {
                    if (inSequenceB) {
                        setTransactionField(currentTag, val);
                    } else {
                        setMessageField(currentTag, val);
                    }
                }
            }

            msgRow = 1;
            if (inSequenceB) {
                txnRow++;
            }
            msgCount = msgRow;
            txnCount = totalTxnRows + txnRow;
            flushAll(consumer);
        } finally {
            try { messageRoot.close(); } catch (Exception ignored) {}
            try { transactionRoot.close(); } catch (Exception ignored) {}
        }
        return new ParseStats(msgCount, 0, txnCount);
    }

    private String extractTextBlock(String content) {
        int start = content.indexOf("{4:");
        int end;
        if (start >= 0) {
            start += 3;
            end = content.indexOf("-}", start);
            if (end < 0) end = content.length();
        } else {
            start = 0;
            end = content.length();
        }
        return content.substring(start, end);
    }

    private void cacheMessageVectors() {
        msgIdV = (VarCharVector) messageRoot.getVector("msg_id");
        senderRefV = (VarCharVector) messageRoot.getVector("sender_reference");
        custSpecRefV = (VarCharVector) messageRoot.getVector("customer_specified_ref");
        msgIdxTotalV = (VarCharVector) messageRoot.getVector("message_index_total");
        orderingCustNameV = (VarCharVector) messageRoot.getVector("ordering_customer_name");
        orderingCustIdV = (VarCharVector) messageRoot.getVector("ordering_customer_id");
        instructingPtyV = (VarCharVector) messageRoot.getVector("instructing_party");
        sendingInstV = (VarCharVector) messageRoot.getVector("sending_institution");
        reqdExctnDtV = (VarCharVector) messageRoot.getVector("requested_execution_date");
        accountNumberV = (VarCharVector) messageRoot.getVector("account_number");
        msgFormatV = (VarCharVector) messageRoot.getVector("message_format");
    }

    private void cacheTransactionVectors() {
        txnIdV = (VarCharVector) transactionRoot.getVector("transaction_id");
        txnInstrIdV = (VarCharVector) transactionRoot.getVector("instruction_id");
        txnEndToEndIdV = (VarCharVector) transactionRoot.getVector("end_to_end_id");
        txnAmount = (StructVector) transactionRoot.getVector("amount");
        txnAmtInstdV = (DecimalVector) txnAmount.getChild("instructed");
        txnAmtCcyV = (VarCharVector) txnAmount.getChild("instructed_currency");
        txnChargeBearerV = (VarCharVector) transactionRoot.getVector("charge_bearer");
        txnPurpCodeV = (VarCharVector) transactionRoot.getVector("purpose_code");
        txnDbtr = (StructVector) transactionRoot.getVector("debtor");
        txnDbtrNameV = (VarCharVector) txnDbtr.getChild("name");
        txnDbtrIdV = (VarCharVector) txnDbtr.getChild("id");
        txnDbtrAcct = (StructVector) transactionRoot.getVector("debtor_account");
        txnDbtrAcctIbanV = (VarCharVector) txnDbtrAcct.getChild("iban");
        txnUltmtDbtrNameV = (VarCharVector) transactionRoot.getVector("ultimate_debtor_name");
        txnUltmtDbtrIdV = (VarCharVector) transactionRoot.getVector("ultimate_debtor_id");
        txnCdtr = (StructVector) transactionRoot.getVector("creditor");
        txnCdtrNameV = (VarCharVector) txnCdtr.getChild("name");
        txnCdtrAcct = (StructVector) transactionRoot.getVector("creditor_account");
        txnCdtrAcctIbanV = (VarCharVector) txnCdtrAcct.getChild("iban");
        txnIntermed1BicV = (VarCharVector) transactionRoot.getVector("intermediary_agent1_bic");
        txnAcctWithInstV = (VarCharVector) transactionRoot.getVector("account_with_institution");
        txnUstrdV = (VarCharVector) transactionRoot.getVector("remittance_info_unstructured");
        txnRgltryRptV = (VarCharVector) transactionRoot.getVector("regulatory_reporting");
        txnOrigAmtV = (DecimalVector) transactionRoot.getVector("original_amount");
        txnOrigCcyV = (VarCharVector) transactionRoot.getVector("original_currency");
        txnChargesAmtV = (DecimalVector) transactionRoot.getVector("charges_amount");
        txnBenefNameV = (VarCharVector) transactionRoot.getVector("beneficiary_name");
        txnBenefAcctV = (VarCharVector) transactionRoot.getVector("beneficiary_account");
    }

    private void setMessageField(String tag, String value) {
        switch (tag) {
            case "20" -> setVarChar(senderRefV, msgRow, value);
            case "21R" -> setVarChar(custSpecRefV, msgRow, value);
            case "28D" -> setVarChar(msgIdxTotalV, msgRow, value);
            case "50H", "50a" -> {
                setVarChar(orderingCustNameV, msgRow, cleanName(value));
                String id = extractSlashId(value);
                if (id != null) setVarChar(orderingCustIdV, msgRow, id);
            }
            case "52A" -> setVarChar(instructingPtyV, msgRow, value);
            case "51A" -> setVarChar(sendingInstV, msgRow, value);
            case "30" -> setVarChar(reqdExctnDtV, msgRow, parseDate(value));
            case "25" -> setVarChar(accountNumberV, msgRow, value);
        }
    }

    private void setTransactionField(String tag, String value) {
        switch (tag) {
            case "21" -> setVarChar(txnIdV, txnRow, value);
            case "21F" -> setVarChar(txnInstrIdV, txnRow, value);
            case "23E" -> setVarChar(txnPurpCodeV, txnRow, value);
            case "32B" -> {
                String ccy = parseCurrency(value);
                BigDecimal amt = parseSwiftAmount(value);
                setVarChar(txnAmtCcyV, txnRow, ccy);
                setDecimal(txnAmtInstdV, txnRow, amt);
                txnAmount.setIndexDefined(txnRow);
            }
            case "50H", "50a" -> {
                setVarChar(txnDbtrNameV, txnRow, cleanName(value));
                String id = extractSlashId(value);
                if (id != null) setVarChar(txnDbtrIdV, txnRow, id);
                txnDbtr.setIndexDefined(txnRow);
            }
            case "52A" -> {
                setVarChar(txnDbtrIdV, txnRow, value);
                txnDbtr.setIndexDefined(txnRow);
            }
            case "56A" -> setVarChar(txnIntermed1BicV, txnRow, value);
            case "57A" -> setVarChar(txnAcctWithInstV, txnRow, value);
            case "59", "59a" -> {
                String[] parts = value.split("\n", 2);
                String acct = extractSlashId(value);
                String name;
                if (parts.length > 1) {
                    name = parts[1].strip();
                } else {
                    name = acct != null ? value.replace("/" + acct, "").strip() : value;
                }
                setVarChar(txnCdtrAcctIbanV, txnRow, acct);
                setVarChar(txnCdtrNameV, txnRow, cleanName(name));
                txnCdtr.setIndexDefined(txnRow);
            }
            case "70" -> setVarChar(txnUstrdV, txnRow, value);
            case "77B" -> setVarChar(txnRgltryRptV, txnRow, value);
            case "33B" -> {
                String ccy = parseCurrency(value);
                BigDecimal amt = parseSwiftAmount(value);
                setVarChar(txnOrigCcyV, txnRow, ccy);
                setDecimal(txnOrigAmtV, txnRow, amt);
            }
            case "71A" -> setVarChar(txnChargeBearerV, txnRow, value);
            case "25A" -> {
                setVarChar(txnDbtrAcctIbanV, txnRow, value);
                txnDbtrAcct.setIndexDefined(txnRow);
            }
            case "36" -> {
                // exchange rate - could store as structured field
            }
        }
    }

    private static String cleanName(String value) {
        if (value == null) return null;
        int slashIdx = value.indexOf('/');
        if (slashIdx == 0) {
            value = value.substring(1);
            int nlIdx = value.indexOf('\n');
            if (nlIdx > 0) {
                value = value.substring(nlIdx + 1).strip();
            } else {
                int nextSlash = value.indexOf('/');
                if (nextSlash > 0) {
                    value = value.substring(nextSlash + 1).strip();
                }
            }
        }
        return value.isEmpty() ? null : value;
    }

    private static String extractSlashId(String value) {
        if (value == null) return null;
        if (value.startsWith("/")) {
            value = value.substring(1);
            int nl = value.indexOf('\n');
            int slash = value.indexOf('/');
            int end = (nl > 0 && (slash < 0 || nl < slash)) ? nl :
                      (slash > 0 ? slash : value.length());
            return end > 0 ? value.substring(0, end).strip() : null;
        }
        return null;
    }

    private static String parseCurrency(String value) {
        if (value == null || value.length() < 3) return null;
        return value.substring(0, 3);
    }

    private static BigDecimal parseSwiftAmount(String value) {
        if (value == null || value.length() < 4) return null;
        String numPart = value.substring(3).replace(',', '.').strip();
        try {
            return new BigDecimal(numPart);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String parseDate(String yymmdd) {
        if (yymmdd == null || yymmdd.length() < 6) return yymmdd;
        String yy = yymmdd.substring(0, 2);
        String mm = yymmdd.substring(2, 4);
        String dd = yymmdd.substring(4, 6);
        int year = Integer.parseInt(yy);
        year += (year >= 70) ? 1900 : 2000;
        return String.format("%04d-%s-%s", year, mm, dd);
    }

    private void flushTransactionIfNeeded(BatchConsumer consumer) throws Exception {
        if (txnRow > 0) {
            totalTxnRows += txnRow;
            transactionRoot.setRowCount(txnRow);
            consumer.accept(TableType.TRANSACTION, transactionRoot);
            transactionRoot.allocateNew();
            txnRow = 0;
        }
    }

    private void flushAll(BatchConsumer consumer) throws Exception {
        if (msgRow > 0) {
            setVarChar(msgFormatV, 0, "MT101");
            messageRoot.setRowCount(msgRow);
            consumer.accept(TableType.MESSAGE, messageRoot);
        }
        if (txnRow > 0) {
            transactionRoot.setRowCount(txnRow);
            consumer.accept(TableType.TRANSACTION, transactionRoot);
        }
    }

    private static void setVarChar(VarCharVector v, int index, String value) {
        if (value != null && v != null) {
            v.setSafe(index, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void setDecimal(DecimalVector v, int index, BigDecimal value) {
        if (value != null && v != null) {
            v.setSafe(index, value);
        }
    }
}
