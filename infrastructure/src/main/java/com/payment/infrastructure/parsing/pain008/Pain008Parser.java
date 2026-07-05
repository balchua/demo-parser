package com.payment.infrastructure.parsing.pain008;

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

public class Pain008Parser implements PaymentParser {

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

    private VarCharVector remittanceIdV;
    private VarCharVector pmtMtdV;
    private VarCharVector reqdColltnDtV;
    private VarCharVector chargeBearerV;
    private StructVector remCreditor;
    private VarCharVector remCreditorNameV;
    private VarCharVector remCreditorIdV;
    private StructVector remCreditorAcct;
    private VarCharVector remCreditorAcctIbanV;
    private StructVector remCreditorAgt;
    private VarCharVector remCreditorAgtBicV;
    private VarCharVector remCreditorAgtNameV;
    private StructVector remPmtTypeInfo;
    private VarCharVector remPmtPriV;
    private VarCharVector remPmtSvcLvlV;
    private VarCharVector remPmtLocInstV;
    private VarCharVector remPmtCatPurpV;
    private VarCharVector remPmtCatPurpPropV;

    private VarCharVector txnInstrIdV;
    private VarCharVector txnEndToEndIdV;
    private StructVector txnAmount;
    private DecimalVector txnAmtInstdV;
    private VarCharVector txnAmtCcyV;
    private VarCharVector txnChargeBearerV;
    private StructVector txnDbtr;
    private VarCharVector txnDbtrNameV;
    private VarCharVector txnDbtrIdV;
    private StructVector txnDbtrAcct;
    private VarCharVector txnDbtrAcctIbanV;
    private StructVector txnDbtrAgt;
    private VarCharVector txnDbtrAgtBicV;
    private VarCharVector txnDbtrAgtNameV;
    private VarCharVector txnMndtIdV;
    private VarCharVector txnDtOfSgntrV;
    private BitVector txnAmdmntIndV;
    private VarCharVector txnUstrdV;
    private VarCharVector txnStrdV;

    private int msgRow;
    private int remRow;
    private int txnRow;

    private final StringBuilder pathBuf = new StringBuilder();
    private String currentPath = "";
    private final StringBuilder textBuf = new StringBuilder();
    private String pendingAmtCcy;

    public Pain008Parser() {
        this(DEFAULT_BATCH_SIZE);
    }

    public Pain008Parser(int batchSize) {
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
        msgIdV = (VarCharVector) messageRoot.getVector("msg_id");
        senderRefV = (VarCharVector) messageRoot.getVector("sender_reference");
        creationDtV = (VarCharVector) messageRoot.getVector("creation_datetime");
        nbOfTxsV = (IntVector) messageRoot.getVector("number_of_transactions");
        ctrlSumV = (DecimalVector) messageRoot.getVector("control_sum");
        initiatingParty = (StructVector) messageRoot.getVector("initiating_party");
        ipNameV = (VarCharVector) initiatingParty.getChild("name");
        ipIdV = (VarCharVector) initiatingParty.getChild("id");
    }

    private void cacheRemittanceVectors() {
        remittanceIdV = (VarCharVector) remittanceRoot.getVector("remittance_id");
        pmtMtdV = (VarCharVector) remittanceRoot.getVector("payment_method");
        reqdColltnDtV = (VarCharVector) remittanceRoot.getVector("requested_collection_date");
        chargeBearerV = (VarCharVector) remittanceRoot.getVector("charge_bearer");
        remCreditor = (StructVector) remittanceRoot.getVector("creditor");
        remCreditorNameV = (VarCharVector) remCreditor.getChild("name");
        remCreditorIdV = (VarCharVector) remCreditor.getChild("id");
        remCreditorAcct = (StructVector) remittanceRoot.getVector("creditor_account");
        remCreditorAcctIbanV = (VarCharVector) remCreditorAcct.getChild("iban");
        remCreditorAgt = (StructVector) remittanceRoot.getVector("creditor_agent");
        remCreditorAgtBicV = (VarCharVector) remCreditorAgt.getChild("bic");
        remCreditorAgtNameV = (VarCharVector) remCreditorAgt.getChild("name");
        remPmtTypeInfo = (StructVector) remittanceRoot.getVector("payment_type_info");
        remPmtPriV = (VarCharVector) remPmtTypeInfo.getChild("priority");
        remPmtSvcLvlV = (VarCharVector) remPmtTypeInfo.getChild("service_level_code");
        remPmtLocInstV = (VarCharVector) remPmtTypeInfo.getChild("local_instrument_code");
        remPmtCatPurpV = (VarCharVector) remPmtTypeInfo.getChild("category_purpose_code");
        remPmtCatPurpPropV = (VarCharVector) remPmtTypeInfo.getChild("category_purpose_prop");
    }

    private void cacheTransactionVectors() {
        txnInstrIdV = (VarCharVector) transactionRoot.getVector("instruction_id");
        txnEndToEndIdV = (VarCharVector) transactionRoot.getVector("end_to_end_id");
        txnAmount = (StructVector) transactionRoot.getVector("amount");
        txnAmtInstdV = (DecimalVector) txnAmount.getChild("instructed");
        txnAmtCcyV = (VarCharVector) txnAmount.getChild("instructed_currency");
        txnChargeBearerV = (VarCharVector) transactionRoot.getVector("charge_bearer");
        txnDbtr = (StructVector) transactionRoot.getVector("debtor");
        txnDbtrNameV = (VarCharVector) txnDbtr.getChild("name");
        txnDbtrIdV = (VarCharVector) txnDbtr.getChild("id");
        txnDbtrAcct = (StructVector) transactionRoot.getVector("debtor_account");
        txnDbtrAcctIbanV = (VarCharVector) txnDbtrAcct.getChild("iban");
        txnDbtrAgt = (StructVector) transactionRoot.getVector("debtor_agent");
        txnDbtrAgtBicV = (VarCharVector) txnDbtrAgt.getChild("bic");
        txnDbtrAgtNameV = (VarCharVector) txnDbtrAgt.getChild("name");
        txnMndtIdV = (VarCharVector) transactionRoot.getVector("mandate_id");
        txnDtOfSgntrV = (VarCharVector) transactionRoot.getVector("mandate_date_of_signature");
        txnAmdmntIndV = (BitVector) transactionRoot.getVector("amendment_indicator");
        txnUstrdV = (VarCharVector) transactionRoot.getVector("remittance_info_unstructured");
        txnStrdV = (VarCharVector) transactionRoot.getVector("remittance_info_structured");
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
                case XMLStreamConstants.CHARACTERS -> textBuf.append(reader.getText());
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
        return "DrctDbtTxInf".equals(name);
    }

    private void dispatchText(String element, String text) {
        String path = currentPath.startsWith("/Document") ? currentPath.substring(9) : currentPath;
        switch (path) {
            case "/CstmrDrctDbtInitn/GrpHdr/MsgId" -> {
                setVarChar(msgIdV, msgRow, text);
                setVarChar(senderRefV, msgRow, text);
            }
            case "/CstmrDrctDbtInitn/GrpHdr/CreDtTm" -> setVarChar(creationDtV, msgRow, text);
            case "/CstmrDrctDbtInitn/GrpHdr/NbOfTxs" -> {
                if (nbOfTxsV != null) nbOfTxsV.setSafe(msgRow, parseInt(text));
            }
            case "/CstmrDrctDbtInitn/GrpHdr/CtrlSum" -> {
                if (ctrlSumV != null) ctrlSumV.setSafe(msgRow, new BigDecimal(text).setScale(ctrlSumV.getScale()));
            }
            case "/CstmrDrctDbtInitn/GrpHdr/InitgPty/Nm" -> {
                setVarChar(ipNameV, msgRow, text);
                initiatingParty.setIndexDefined(msgRow);
            }
            case "/CstmrDrctDbtInitn/GrpHdr/InitgPty/Id" -> {
                setVarChar(ipIdV, msgRow, text);
                initiatingParty.setIndexDefined(msgRow);
            }

            case "/Document/CstmrDrctDbtInitn/PmtInf/PmtInfId" -> setVarChar(remittanceIdV, remRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/PmtMtd" -> setVarChar(pmtMtdV, remRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/ReqdColltnDt/Dt" -> setVarChar(reqdColltnDtV, remRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/ChrgBr" -> setVarChar(chargeBearerV, remRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/Cdtr/Nm" -> {
                setVarChar(remCreditorNameV, remRow, text);
                remCreditor.setIndexDefined(remRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/Cdtr/Id" -> {
                setVarChar(remCreditorIdV, remRow, text);
                remCreditor.setIndexDefined(remRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/CdtrAcct/Id/IBAN" -> {
                setVarChar(remCreditorAcctIbanV, remRow, text);
                remCreditorAcct.setIndexDefined(remRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/CdtrAgt/FinInstnId/BIC" -> {
                setVarChar(remCreditorAgtBicV, remRow, text);
                remCreditorAgt.setIndexDefined(remRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/CdtrAgt/FinInstnId/Nm" -> {
                setVarChar(remCreditorAgtNameV, remRow, text);
                remCreditorAgt.setIndexDefined(remRow);
            }

            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/PmtId/InstrId" ->
                setVarChar(txnInstrIdV, txnRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/PmtId/EndToEndId" ->
                setVarChar(txnEndToEndIdV, txnRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/Amt/InstdAmt" -> {
                setDecimal(txnAmtInstdV, txnRow, text);
                setVarChar(txnAmtCcyV, txnRow, pendingAmtCcy);
                txnAmount.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DrctDbtTx/MndtId" ->
                setVarChar(txnMndtIdV, txnRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DrctDbtTx/DtOfSgntr" ->
                setVarChar(txnDtOfSgntrV, txnRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DrctDbtTx/AmdmntInd" -> {
                if (txnAmdmntIndV != null) {
                    txnAmdmntIndV.setSafe(txnRow, "true".equalsIgnoreCase(text) ? 1 : 0);
                }
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/Dbtr/Nm" -> {
                setVarChar(txnDbtrNameV, txnRow, text);
                txnDbtr.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/Dbtr/Id" -> {
                setVarChar(txnDbtrIdV, txnRow, text);
                txnDbtr.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DbtrAcct/Id/IBAN" -> {
                setVarChar(txnDbtrAcctIbanV, txnRow, text);
                txnDbtrAcct.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DbtrAgt/FinInstnId/BIC" -> {
                setVarChar(txnDbtrAgtBicV, txnRow, text);
                txnDbtrAgt.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/DbtrAgt/FinInstnId/Nm" -> {
                setVarChar(txnDbtrAgtNameV, txnRow, text);
                txnDbtrAgt.setIndexDefined(txnRow);
            }
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/RmtInf/Ustrd" ->
                setVarChar(txnUstrdV, txnRow, text);
            case "/Document/CstmrDrctDbtInitn/PmtInf/DrctDbtTxInf/RmtInf/Strd" ->
                setVarChar(txnStrdV, txnRow, text);
        }
    }

    private static void setVarChar(VarCharVector v, int index, String value) {
        if (value != null && v != null) {
            v.setSafe(index, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void setDecimal(DecimalVector v, int index, String value) {
        if (value != null && v != null) {
            v.setSafe(index, new BigDecimal(value));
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
