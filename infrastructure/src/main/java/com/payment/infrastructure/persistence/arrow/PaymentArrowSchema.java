package com.payment.infrastructure.persistence.arrow;

import java.util.List;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

public final class PaymentArrowSchema {

    private PaymentArrowSchema() {}

    public static Schema messageSchema() {
        return new Schema(List.of(
            Field.nullable("msg_id", new ArrowType.Utf8()),
            Field.nullable("creation_datetime", new ArrowType.Utf8()),
            Field.nullable("number_of_transactions", new ArrowType.Int(32, true)),
            Field.nullable("control_sum", new ArrowType.Decimal(18, 2, 128)),
            new Field("initiating_party", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("id", new ArrowType.Utf8()),
                Field.nullable("postal_address", new ArrowType.Utf8())
            )),
            Field.nullable("message_format", new ArrowType.Utf8()),
            Field.nullable("sender_reference", new ArrowType.Utf8()),
            Field.nullable("customer_specified_ref", new ArrowType.Utf8()),
            Field.nullable("message_index_total", new ArrowType.Utf8()),
            Field.nullable("instructing_party", new ArrowType.Utf8()),
            Field.nullable("ordering_customer_id", new ArrowType.Utf8()),
            Field.nullable("ordering_customer_name", new ArrowType.Utf8()),
            Field.nullable("account_servicing_inst", new ArrowType.Utf8()),
            Field.nullable("sending_institution", new ArrowType.Utf8()),
            Field.nullable("requested_execution_date", new ArrowType.Utf8()),
            Field.nullable("authorisation", new ArrowType.Utf8()),
            Field.nullable("bank_code", new ArrowType.Utf8()),
            Field.nullable("account_number", new ArrowType.Utf8())
        ));
    }

    public static Schema remittanceSchema() {
        return new Schema(List.of(
            Field.nullable("remittance_id", new ArrowType.Utf8()),
            Field.nullable("msg_id", new ArrowType.Utf8()),
            Field.nullable("payment_method", new ArrowType.Utf8()),
            Field.nullable("requested_execution_date", new ArrowType.Utf8()),
            Field.nullable("requested_collection_date", new ArrowType.Utf8()),
            Field.nullable("batch_booking", new ArrowType.Bool()),
            Field.nullable("number_of_transactions", new ArrowType.Int(32, true)),
            Field.nullable("control_sum", new ArrowType.Decimal(18, 2, 128)),
            Field.nullable("charge_bearer", new ArrowType.Utf8()),
            Field.nullable("charges_account", new ArrowType.Utf8()),
            new Field("payment_type_info", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("priority", new ArrowType.Utf8()),
                Field.nullable("service_level_code", new ArrowType.Utf8()),
                Field.nullable("local_instrument_code", new ArrowType.Utf8()),
                Field.nullable("category_purpose_code", new ArrowType.Utf8()),
                Field.nullable("category_purpose_prop", new ArrowType.Utf8())
            )),
            new Field("debtor", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("id", new ArrowType.Utf8()),
                Field.nullable("country", new ArrowType.Utf8()),
                Field.nullable("postal_address", new ArrowType.Utf8())
            )),
            new Field("debtor_account", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("iban", new ArrowType.Utf8()),
                Field.nullable("other_id", new ArrowType.Utf8()),
                Field.nullable("currency", new ArrowType.Utf8())
            )),
            new Field("debtor_agent", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("bic", new ArrowType.Utf8()),
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("clearing_member_id", new ArrowType.Utf8())
            )),
            new Field("creditor", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("id", new ArrowType.Utf8()),
                Field.nullable("country", new ArrowType.Utf8()),
                Field.nullable("postal_address", new ArrowType.Utf8())
            )),
            new Field("creditor_account", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("iban", new ArrowType.Utf8()),
                Field.nullable("other_id", new ArrowType.Utf8()),
                Field.nullable("currency", new ArrowType.Utf8())
            )),
            new Field("creditor_agent", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("bic", new ArrowType.Utf8()),
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("clearing_member_id", new ArrowType.Utf8())
            )),
            new Field("emitter", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("national_number", new ArrowType.Utf8()),
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("account_iban", new ArrowType.Utf8())
            )),
            Field.nullable("remittance_reference", new ArrowType.Utf8())
        ));
    }

    public static Schema transactionSchema() {
        return new Schema(List.of(
            Field.nullable("transaction_id", new ArrowType.Utf8()),
            Field.nullable("remittance_id", new ArrowType.Utf8()),
            Field.nullable("instruction_id", new ArrowType.Utf8()),
            Field.nullable("end_to_end_id", new ArrowType.Utf8()),
            Field.nullable("transaction_id_field", new ArrowType.Utf8()),
            Field.nullable("uetr", new ArrowType.Utf8()),
            new Field("amount", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("instructed", new ArrowType.Decimal(18, 2, 128)),
                Field.nullable("instructed_currency", new ArrowType.Utf8()),
                Field.nullable("equivalent", new ArrowType.Decimal(18, 2, 128)),
                Field.nullable("equivalent_currency", new ArrowType.Utf8()),
                Field.nullable("exchange_rate", new ArrowType.Decimal(18, 6, 128))
            )),
            Field.nullable("charge_bearer", new ArrowType.Utf8()),
            Field.nullable("fx_deal_reference", new ArrowType.Utf8()),
            Field.nullable("instruction_code", new ArrowType.Utf8()),
            Field.nullable("purpose_code", new ArrowType.Utf8()),
            Field.nullable("purpose_proprietary", new ArrowType.Utf8()),
            new Field("payment_type_info", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("priority", new ArrowType.Utf8()),
                Field.nullable("service_level_code", new ArrowType.Utf8()),
                Field.nullable("local_instrument_code", new ArrowType.Utf8()),
                Field.nullable("category_purpose_code", new ArrowType.Utf8()),
                Field.nullable("category_purpose_prop", new ArrowType.Utf8())
            )),
            new Field("debtor", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("id", new ArrowType.Utf8()),
                Field.nullable("country", new ArrowType.Utf8()),
                Field.nullable("postal_address", new ArrowType.Utf8())
            )),
            new Field("debtor_account", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("iban", new ArrowType.Utf8()),
                Field.nullable("other_id", new ArrowType.Utf8()),
                Field.nullable("currency", new ArrowType.Utf8())
            )),
            new Field("debtor_agent", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("bic", new ArrowType.Utf8()),
                Field.nullable("name", new ArrowType.Utf8())
            )),
            Field.nullable("ultimate_debtor_name", new ArrowType.Utf8()),
            Field.nullable("ultimate_debtor_id", new ArrowType.Utf8()),
            new Field("creditor", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("name", new ArrowType.Utf8()),
                Field.nullable("id", new ArrowType.Utf8()),
                Field.nullable("country", new ArrowType.Utf8()),
                Field.nullable("postal_address", new ArrowType.Utf8())
            )),
            new Field("creditor_account", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("iban", new ArrowType.Utf8()),
                Field.nullable("other_id", new ArrowType.Utf8()),
                Field.nullable("currency", new ArrowType.Utf8())
            )),
            new Field("creditor_agent", FieldType.nullable(new ArrowType.Struct()), List.of(
                Field.nullable("bic", new ArrowType.Utf8()),
                Field.nullable("name", new ArrowType.Utf8())
            )),
            Field.nullable("ultimate_creditor_name", new ArrowType.Utf8()),
            Field.nullable("ultimate_creditor_id", new ArrowType.Utf8()),
            Field.nullable("intermediary_agent1_bic", new ArrowType.Utf8()),
            Field.nullable("intermediary_agent1_name", new ArrowType.Utf8()),
            Field.nullable("intermediary_agent2_bic", new ArrowType.Utf8()),
            Field.nullable("intermediary_agent3_bic", new ArrowType.Utf8()),
            Field.nullable("account_with_institution", new ArrowType.Utf8()),
            Field.nullable("beneficiary_name", new ArrowType.Utf8()),
            Field.nullable("beneficiary_account", new ArrowType.Utf8()),
            Field.nullable("remittance_info_unstructured", new ArrowType.Utf8()),
            Field.nullable("remittance_info_structured", new ArrowType.Utf8()),
            Field.nullable("instruction_for_cdtr_agent", new ArrowType.Utf8()),
            Field.nullable("instruction_for_dbtr_agent", new ArrowType.Utf8()),
            Field.nullable("regulatory_reporting", new ArrowType.Utf8()),
            Field.nullable("original_amount", new ArrowType.Decimal(18, 2, 128)),
            Field.nullable("original_currency", new ArrowType.Utf8()),
            Field.nullable("charges_amount", new ArrowType.Decimal(18, 2, 128)),
            Field.nullable("mandate_id", new ArrowType.Utf8()),
            Field.nullable("mandate_date_of_signature", new ArrowType.Utf8()),
            Field.nullable("amendment_indicator", new ArrowType.Bool()),
            Field.nullable("operation_code", new ArrowType.Utf8()),
            Field.nullable("recipient_name", new ArrowType.Utf8()),
            Field.nullable("recipient_account_iban", new ArrowType.Utf8()),
            Field.nullable("recipient_amount", new ArrowType.Decimal(18, 2, 128)),
            Field.nullable("due_date", new ArrowType.Utf8()),
            Field.nullable("label", new ArrowType.Utf8())
        ));
    }
}
