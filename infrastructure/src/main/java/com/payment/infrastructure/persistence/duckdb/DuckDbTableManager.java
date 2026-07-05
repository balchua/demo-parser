package com.payment.infrastructure.persistence.duckdb;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

public class DuckDbTableManager {

    private static final String CREATE_MESSAGE =
        "CREATE TABLE IF NOT EXISTS message (" +
        "    msg_id                    VARCHAR," +
        "    creation_datetime         VARCHAR," +
        "    number_of_transactions    INTEGER," +
        "    control_sum               DECIMAL(18,2)," +
        "    initiating_party          STRUCT(name VARCHAR, id VARCHAR, postal_address VARCHAR)," +
        "    message_format            VARCHAR," +
        "    sender_reference          VARCHAR," +
        "    customer_specified_ref    VARCHAR," +
        "    message_index_total       VARCHAR," +
        "    instructing_party         VARCHAR," +
        "    ordering_customer_id      VARCHAR," +
        "    ordering_customer_name    VARCHAR," +
        "    account_servicing_inst    VARCHAR," +
        "    sending_institution       VARCHAR," +
        "    requested_execution_date  VARCHAR," +
        "    authorisation             VARCHAR," +
        "    bank_code                 VARCHAR," +
        "    account_number            VARCHAR" +
        ")";

    private static final String CREATE_REMITTANCE =
        "CREATE TABLE IF NOT EXISTS remittance (" +
        "    remittance_id             VARCHAR," +
        "    msg_id                    VARCHAR," +
        "    payment_method            VARCHAR," +
        "    requested_execution_date  VARCHAR," +
        "    requested_collection_date VARCHAR," +
        "    batch_booking             BOOLEAN," +
        "    number_of_transactions    INTEGER," +
        "    control_sum               DECIMAL(18,2)," +
        "    charge_bearer             VARCHAR," +
        "    charges_account           VARCHAR," +
        "    payment_type_info         STRUCT(" +
        "        priority              VARCHAR," +
        "        service_level_code    VARCHAR," +
        "        local_instrument_code VARCHAR," +
        "        category_purpose_code VARCHAR," +
        "        category_purpose_prop VARCHAR" +
        "    )," +
        "    debtor                    STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR)," +
        "    debtor_account            STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR)," +
        "    debtor_agent              STRUCT(bic VARCHAR, name VARCHAR, clearing_member_id VARCHAR)," +
        "    creditor                  STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR)," +
        "    creditor_account          STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR)," +
        "    creditor_agent            STRUCT(bic VARCHAR, name VARCHAR, clearing_member_id VARCHAR)," +
        "    emitter                   STRUCT(national_number VARCHAR, name VARCHAR, account_iban VARCHAR)," +
        "    remittance_reference      VARCHAR" +
        ")";

    private static final String CREATE_TRANSACTION =
        "CREATE TABLE IF NOT EXISTS transaction (" +
        "    transaction_id            VARCHAR," +
        "    remittance_id             VARCHAR," +
        "    instruction_id            VARCHAR," +
        "    end_to_end_id             VARCHAR," +
        "    transaction_id_field      VARCHAR," +
        "    uetr                      VARCHAR(36)," +
        "    amount                    STRUCT(" +
        "        instructed            DECIMAL(18,2)," +
        "        instructed_currency   VARCHAR(3)," +
        "        equivalent            DECIMAL(18,2)," +
        "        equivalent_currency   VARCHAR(3)," +
        "        exchange_rate         DECIMAL(18,6)" +
        "    )," +
        "    charge_bearer             VARCHAR," +
        "    fx_deal_reference         VARCHAR," +
        "    instruction_code          VARCHAR," +
        "    purpose_code              VARCHAR," +
        "    purpose_proprietary       VARCHAR," +
        "    payment_type_info         STRUCT(" +
        "        priority              VARCHAR," +
        "        service_level_code    VARCHAR," +
        "        local_instrument_code VARCHAR," +
        "        category_purpose_code VARCHAR," +
        "        category_purpose_prop VARCHAR" +
        "    )," +
        "    debtor                    STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR)," +
        "    debtor_account            STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR)," +
        "    debtor_agent              STRUCT(bic VARCHAR, name VARCHAR)," +
        "    ultimate_debtor_name      VARCHAR," +
        "    ultimate_debtor_id        VARCHAR," +
        "    creditor                  STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR)," +
        "    creditor_account          STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR)," +
        "    creditor_agent            STRUCT(bic VARCHAR, name VARCHAR)," +
        "    ultimate_creditor_name    VARCHAR," +
        "    ultimate_creditor_id      VARCHAR," +
        "    intermediary_agent1_bic   VARCHAR," +
        "    intermediary_agent1_name  VARCHAR," +
        "    intermediary_agent2_bic   VARCHAR," +
        "    intermediary_agent3_bic   VARCHAR," +
        "    account_with_institution  VARCHAR," +
        "    beneficiary_name          VARCHAR," +
        "    beneficiary_account       VARCHAR," +
        "    remittance_info_unstructured VARCHAR," +
        "    remittance_info_structured VARCHAR," +
        "    instruction_for_cdtr_agent VARCHAR," +
        "    instruction_for_dbtr_agent VARCHAR," +
        "    regulatory_reporting      VARCHAR," +
        "    original_amount           DECIMAL(18,2)," +
        "    original_currency         VARCHAR," +
        "    charges_amount            DECIMAL(18,2)," +
        "    mandate_id                VARCHAR," +
        "    mandate_date_of_signature VARCHAR," +
        "    amendment_indicator       BOOLEAN," +
        "    operation_code            VARCHAR," +
        "    recipient_name            VARCHAR," +
        "    recipient_account_iban    VARCHAR," +
        "    recipient_amount          DECIMAL(18,2)," +
        "    due_date                  VARCHAR," +
        "    label                     VARCHAR" +
        ")";

    public void createTables(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(CREATE_MESSAGE);
            stmt.execute(CREATE_REMITTANCE);
            stmt.execute(CREATE_TRANSACTION);
        }
    }
}
