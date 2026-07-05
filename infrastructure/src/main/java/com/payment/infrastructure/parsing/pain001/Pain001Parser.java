package com.payment.infrastructure.parsing.pain001;

import com.payment.infrastructure.parsing.PaymentParser;
import com.payment.infrastructure.persistence.arrow.BatchConsumer;
import com.payment.infrastructure.persistence.arrow.ParseStats;
import com.payment.infrastructure.persistence.arrow.PaymentArrowSchema;
import com.payment.infrastructure.persistence.arrow.TableType;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.StructVector;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.XMLStreamException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public class Pain001Parser implements PaymentParser {

    private static final int DEFAULT_BATCH_SIZE = 65536;

    private final int batchSize;

    private VectorSchemaRoot messageRoot;
    private VectorSchemaRoot remittanceRoot;
    private VectorSchemaRoot transactionRoot;

    private VarCharVector msgIdV;
    private VarCharVector senderRefV;
    private VarCharVector creationDtV;
    private IntVector nbOfTxsV;
    private DecimalVector ctrlSumV;
    private StructVector initiatingParty;
    private VarCharVector ipNameV;
    private VarCharVector ipIdV;
    private VarCharVector ipPostalAddrV;

    private VarCharVector remittanceIdV;
    private VarCharVector remMsgIdV;
    private VarCharVector pmtMtdV;
    private VarCharVector reqdExctnDtV;
    private VarCharVector chargeBearerV;
    private StructVector remDebtor;
    private VarCharVector remDebtorNameV;
    private VarCharVector remDebtorIdV;
    private VarCharVector remDebtorCountryV;
    private VarCharVector remDebtorPostalV;
    private StructVector remDebtorAcct;
    private VarCharVector remDebtorAcctIbanV;
    private VarCharVector remDebtorAcctOtherV;
    private VarCharVector remDebtorAcctCcyV;
    private StructVector remDebtorAgt;
    private VarCharVector remDebtorAgtBicV;
    private VarCharVector remDebtorAgtNameV;
    private VarCharVector remDebtorAgtClearingV;

    private VarCharVector txnInstrIdV;
    private VarCharVector txnEndToEndIdV;
    private VarCharVector txnIdFieldV;
    private StructVector txnAmount;
    private DecimalVector txnAmtInstdV;
    private VarCharVector txnAmtCcyV;
    private VarCharVector txnChargeBearerV;
    private VarCharVector txnPurpCodeV;
    private VarCharVector txnPurpPropV;
    private StructVector txnCdtr;
    private VarCharVector txnCdtrNameV;
    private VarCharVector txnCdtrIdV;
    private VarCharVector txnCdtrCountryV;
    private VarCharVector txnCdtrPostalV;
    private StructVector txnCdtrAcct;
    private VarCharVector txnCdtrAcctIbanV;
    private VarCharVector txnCdtrAcctOtherV;
    private VarCharVector txnCdtrAcctCcyV;
    private StructVector txnCdtrAgt;
    private VarCharVector txnCdtrAgtBicV;
    private VarCharVector txnCdtrAgtNameV;
    private StructVector txnPmtTypeInfo;
    private VarCharVector txnPmtPriV;
    private VarCharVector txnPmtSvcLvlV;
    private VarCharVector txnPmtLocInstV;
    private VarCharVector txnPmtCatPurpV;
    private VarCharVector txnPmtCatPurpPropV;
    private VarCharVector txnUstrdV;
    private VarCharVector txnStrdV;
    private VarCharVector txnUltmtDbtrNameV;
    private VarCharVector txnUltmtDbtrIdV;
    private VarCharVector txnUltmtCdtrNameV;
    private VarCharVector txnUltmtCdtrIdV;

    private int msgRow;
    private int remRow;
    private int txnRow;

    private final StringBuilder pathBuf = new StringBuilder();
    private String currentPath = "";
    private final StringBuilder textBuf = new StringBuilder();
    private String pendingAmtCcy;

    public Pain001Parser() {
        this(DEFAULT_BATCH_SIZE);
    }

    public Pain001Parser(int batchSize) {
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
        pathBuf.setLength(0);
        currentPath = "";

        long msgCount;
        long remCount;
        long txnCount;
        try {
            XMLInputFactory factory = XMLInputFactory.newInstance();
            factory.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true);
            factory.setProperty(XMLInputFactory.IS_COALESCING, true);

            InputStream in = Files.newInputStream(file);
            XMLStreamReader reader = factory.createXMLStreamReader(in, StandardCharsets.UTF_8.name());
            try {
                parseEvents(reader, consumer);
            } finally {
                try { reader.close(); } catch (XMLStreamException ignored) {}
                try { in.close(); } catch (Exception ignored) {}
            }

            msgCount = msgRow + (messageRoot.getRowCount() > 0 ? 1 : 0);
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
        msgIdV = (VarCharVector) messageRoot.getVector("msg_id");
        senderRefV = (VarCharVector) messageRoot.getVector("sender_reference");
        creationDtV = (VarCharVector) messageRoot.getVector("creation_datetime");
        nbOfTxsV = (IntVector) messageRoot.getVector("number_of_transactions");
        ctrlSumV = (DecimalVector) messageRoot.getVector("control_sum");
        initiatingParty = (StructVector) messageRoot.getVector("initiating_party");
        ipNameV = (VarCharVector) initiatingParty.getChild("name");
        ipIdV = (VarCharVector) initiatingParty.getChild("id");
        ipPostalAddrV = (VarCharVector) initiatingParty.getChild("postal_address");
    }

    private void cacheRemittanceVectors() {
        remittanceIdV = (VarCharVector) remittanceRoot.getVector("remittance_id");
        remMsgIdV = (VarCharVector) remittanceRoot.getVector("msg_id");
        pmtMtdV = (VarCharVector) remittanceRoot.getVector("payment_method");
        reqdExctnDtV = (VarCharVector) remittanceRoot.getVector("requested_execution_date");
        chargeBearerV = (VarCharVector) remittanceRoot.getVector("charge_bearer");
        remDebtor = (StructVector) remittanceRoot.getVector("debtor");
        remDebtorNameV = (VarCharVector) remDebtor.getChild("name");
        remDebtorIdV = (VarCharVector) remDebtor.getChild("id");
        remDebtorCountryV = (VarCharVector) remDebtor.getChild("country");
        remDebtorPostalV = (VarCharVector) remDebtor.getChild("postal_address");
        remDebtorAcct = (StructVector) remittanceRoot.getVector("debtor_account");
        remDebtorAcctIbanV = (VarCharVector) remDebtorAcct.getChild("iban");
        remDebtorAcctOtherV = (VarCharVector) remDebtorAcct.getChild("other_id");
        remDebtorAcctCcyV = (VarCharVector) remDebtorAcct.getChild("currency");
        remDebtorAgt = (StructVector) remittanceRoot.getVector("debtor_agent");
        remDebtorAgtBicV = (VarCharVector) remDebtorAgt.getChild("bic");
        remDebtorAgtNameV = (VarCharVector) remDebtorAgt.getChild("name");
        remDebtorAgtClearingV = (VarCharVector) remDebtorAgt.getChild("clearing_member_id");
    }

    private void cacheTransactionVectors() {
        txnInstrIdV = (VarCharVector) transactionRoot.getVector("instruction_id");
        txnEndToEndIdV = (VarCharVector) transactionRoot.getVector("end_to_end_id");
        txnIdFieldV = (VarCharVector) transactionRoot.getVector("transaction_id_field");
        txnAmount = (StructVector) transactionRoot.getVector("amount");
        txnAmtInstdV = (DecimalVector) txnAmount.getChild("instructed");
        txnAmtCcyV = (VarCharVector) txnAmount.getChild("instructed_currency");
        txnChargeBearerV = (VarCharVector) transactionRoot.getVector("charge_bearer");
        txnPurpCodeV = (VarCharVector) transactionRoot.getVector("purpose_code");
        txnPurpPropV = (VarCharVector) transactionRoot.getVector("purpose_proprietary");
        txnCdtr = (StructVector) transactionRoot.getVector("creditor");
        txnCdtrNameV = (VarCharVector) txnCdtr.getChild("name");
        txnCdtrIdV = (VarCharVector) txnCdtr.getChild("id");
        txnCdtrCountryV = (VarCharVector) txnCdtr.getChild("country");
        txnCdtrPostalV = (VarCharVector) txnCdtr.getChild("postal_address");
        txnCdtrAcct = (StructVector) transactionRoot.getVector("creditor_account");
        txnCdtrAcctIbanV = (VarCharVector) txnCdtrAcct.getChild("iban");
        txnCdtrAcctOtherV = (VarCharVector) txnCdtrAcct.getChild("other_id");
        txnCdtrAcctCcyV = (VarCharVector) txnCdtrAcct.getChild("currency");
        txnCdtrAgt = (StructVector) transactionRoot.getVector("creditor_agent");
        txnCdtrAgtBicV = (VarCharVector) txnCdtrAgt.getChild("bic");
        txnCdtrAgtNameV = (VarCharVector) txnCdtrAgt.getChild("name");
        txnPmtTypeInfo = (StructVector) transactionRoot.getVector("payment_type_info");
        txnPmtPriV = (VarCharVector) txnPmtTypeInfo.getChild("priority");
        txnPmtSvcLvlV = (VarCharVector) txnPmtTypeInfo.getChild("service_level_code");
        txnPmtLocInstV = (VarCharVector) txnPmtTypeInfo.getChild("local_instrument_code");
        txnPmtCatPurpV = (VarCharVector) txnPmtTypeInfo.getChild("category_purpose_code");
        txnPmtCatPurpPropV = (VarCharVector) txnPmtTypeInfo.getChild("category_purpose_prop");
        txnUstrdV = (VarCharVector) transactionRoot.getVector("remittance_info_unstructured");
        txnStrdV = (VarCharVector) transactionRoot.getVector("remittance_info_structured");
        txnUltmtDbtrNameV = (VarCharVector) transactionRoot.getVector("ultimate_debtor_name");
        txnUltmtDbtrIdV = (VarCharVector) transactionRoot.getVector("ultimate_debtor_id");
        txnUltmtCdtrNameV = (VarCharVector) transactionRoot.getVector("ultimate_creditor_name");
        txnUltmtCdtrIdV = (VarCharVector) transactionRoot.getVector("ultimate_creditor_id");
    }

    private void parseEvents(XMLStreamReader reader, BatchConsumer consumer) throws Exception {
        while (reader.hasNext()) {
            int event = reader.next();
            switch (event) {
                case XMLStreamConstants.START_ELEMENT -> {
                    String name = reader.getLocalName();
                    pathBuf.append('/').append(name);
                    currentPath = pathBuf.toString();
                    if ("InstdAmt".equals(name)) {
                        pendingAmtCcy = reader.getAttributeValue(null, "Ccy");
                    }
                }
                case XMLStreamConstants.CHARACTERS -> {
                    textBuf.append(reader.getText());
                }
                case XMLStreamConstants.END_ELEMENT -> {
                    String name = reader.getLocalName();
                    String text = textBuf.toString().strip();
                    textBuf.setLength(0);
                    if (!text.isEmpty()) {
                        dispatchText(name, text);
                    }
                    if (isMessageEnd(name)) {
                        msgRow++;
                        if (msgRow >= batchSize) flushMessages(consumer);
                    } else if (isTransactionEnd(name)) {
                        txnRow++;
                        if (txnRow >= batchSize) flushTransactions(consumer);
                    } else if (isRemittanceEnd(name)) {
                        remRow++;
                        if (remRow >= batchSize) flushRemittances(consumer);
                    }
                    int len = pathBuf.length();
                    pathBuf.setLength(len - name.length() - 1);
                    currentPath = pathBuf.toString();
                }
            }
        }
    }

    private boolean isMessageEnd(String name) {
        return "GrpHdr".equals(name);
    }

    private boolean isRemittanceEnd(String name) {
        return "PmtInf".equals(name);
    }

    private boolean isTransactionEnd(String name) {
        return "CdtTrfTxInf".equals(name);
    }

    private void dispatchText(String element, String text) throws Exception {
        int row = txnRow;
        if (currentPath.contains("/CdtTrfTxInf/")) {
            row = txnRow;
        } else if (currentPath.contains("/PmtInf/")) {
            row = remRow;
        } else {
            row = msgRow;
        }

        String path = currentPath.startsWith("/Document") ? currentPath.substring(9) : currentPath;
        switch (path) {
            case "/CstmrCdtTrfInitn/GrpHdr/MsgId" -> {
                setVarChar(msgIdV, msgRow, text);
                setVarChar(senderRefV, msgRow, text);
            }
            case "/CstmrCdtTrfInitn/GrpHdr/CreDtTm" -> setVarChar(creationDtV, msgRow, text);
            case "/CstmrCdtTrfInitn/GrpHdr/NbOfTxs" -> {
                if (nbOfTxsV != null) nbOfTxsV.setSafe(msgRow, parseInt(text));
            }
            case "/CstmrCdtTrfInitn/GrpHdr/CtrlSum" -> {
                if (ctrlSumV != null) ctrlSumV.setSafe(msgRow, new BigDecimal(text).setScale(ctrlSumV.getScale()));
            }
            case "/CstmrCdtTrfInitn/GrpHdr/InitgPty/Nm" -> {
                setVarChar(ipNameV, msgRow, text);
                initiatingParty.setIndexDefined(msgRow);
            }
            case "/CstmrCdtTrfInitn/GrpHdr/InitgPty/Id" -> {
                setVarChar(ipIdV, msgRow, text);
                initiatingParty.setIndexDefined(msgRow);
            }

            case "/CstmrCdtTrfInitn/PmtInf/PmtInfId" -> setVarChar(remittanceIdV, remRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/PmtMtd" -> setVarChar(pmtMtdV, remRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/ReqdExctnDt/Dt" -> setVarChar(reqdExctnDtV, remRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/ChrgBr" -> setVarChar(chargeBearerV, remRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/Dbtr/Nm" -> {
                setVarChar(remDebtorNameV, remRow, text);
                remDebtor.setIndexDefined(remRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/Dbtr/Id" -> {
                setVarChar(remDebtorIdV, remRow, text);
                remDebtor.setIndexDefined(remRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/DbtrAcct/Id/IBAN" -> {
                setVarChar(remDebtorAcctIbanV, remRow, text);
                remDebtorAcct.setIndexDefined(remRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/DbtrAgt/FinInstnId/BIC" -> {
                setVarChar(remDebtorAgtBicV, remRow, text);
                remDebtorAgt.setIndexDefined(remRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/DbtrAgt/FinInstnId/Nm" -> {
                setVarChar(remDebtorAgtNameV, remRow, text);
                remDebtorAgt.setIndexDefined(remRow);
            }

            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/PmtId/InstrId" ->
                setVarChar(txnInstrIdV, txnRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/PmtId/EndToEndId" ->
                setVarChar(txnEndToEndIdV, txnRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/Amt/InstdAmt" -> {
                setDecimal(txnAmtInstdV, txnRow, text);
                setVarChar(txnAmtCcyV, txnRow, pendingAmtCcy);
                txnAmount.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/Cdtr/Nm" -> {
                setVarChar(txnCdtrNameV, txnRow, text);
                txnCdtr.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/Cdtr/Id" -> {
                setVarChar(txnCdtrIdV, txnRow, text);
                txnCdtr.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/CdtrAcct/Id/IBAN" -> {
                setVarChar(txnCdtrAcctIbanV, txnRow, text);
                txnCdtrAcct.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/CdtrAgt/FinInstnId/BIC" -> {
                setVarChar(txnCdtrAgtBicV, txnRow, text);
                txnCdtrAgt.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/CdtrAgt/FinInstnId/Nm" -> {
                setVarChar(txnCdtrAgtNameV, txnRow, text);
                txnCdtrAgt.setIndexDefined(txnRow);
            }
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/RmtInf/Ustrd" ->
                setVarChar(txnUstrdV, txnRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/RmtInf/Strd" ->
                setVarChar(txnStrdV, txnRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/UltmtDbtr/Nm" ->
                setVarChar(txnUltmtDbtrNameV, txnRow, text);
            case "/CstmrCdtTrfInitn/PmtInf/CdtTrfTxInf/UltmtCdtr/Nm" ->
                setVarChar(txnUltmtCdtrNameV, txnRow, text);
        }
    }

    private static void setVarChar(VarCharVector v, int index, String value) {
        if (value != null && v != null) {
            v.setSafe(index, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void setDecimal(DecimalVector v, int index, String value) {
        if (value != null && v != null) {
            v.setSafe(index, new BigDecimal(value).setScale(v.getScale()));
        }
    }

    private static int parseInt(String s) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return 0;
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
}
