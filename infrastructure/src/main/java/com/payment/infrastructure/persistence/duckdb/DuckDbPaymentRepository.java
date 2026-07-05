package com.payment.infrastructure.persistence.duckdb;

import com.payment.domain.model.Account;
import com.payment.domain.model.Agent;
import com.payment.domain.model.Amount;
import com.payment.domain.model.Message;
import com.payment.domain.model.Party;
import com.payment.domain.model.PaymentTypeInfo;
import com.payment.domain.model.Remittance;
import com.payment.domain.model.Transaction;
import com.payment.domain.repository.PaymentRepository;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public class DuckDbPaymentRepository implements PaymentRepository {

    private static final String SELECT_MESSAGE =
        "SELECT msg_id, creation_datetime, number_of_transactions, control_sum," +
        "  initiating_party.name AS initiating_party_name," +
        "  initiating_party.id AS initiating_party_id," +
        "  initiating_party.postal_address AS initiating_party_postal_address," +
        "  message_format, sender_reference, customer_specified_ref," +
        "  message_index_total, instructing_party, ordering_customer_id," +
        "  ordering_customer_name, account_servicing_inst, sending_institution," +
        "  requested_execution_date, authorisation, bank_code, account_number" +
        " FROM message";

    private static final String SELECT_REMITTANCE =
        "SELECT remittance_id, msg_id, payment_method, requested_execution_date," +
        "  requested_collection_date, batch_booking, number_of_transactions, control_sum," +
        "  charge_bearer, charges_account," +
        "  payment_type_info.priority AS payment_type_info_priority," +
        "  payment_type_info.service_level_code AS payment_type_info_service_level_code," +
        "  payment_type_info.local_instrument_code AS payment_type_info_local_instrument_code," +
        "  payment_type_info.category_purpose_code AS payment_type_info_category_purpose_code," +
        "  payment_type_info.category_purpose_prop AS payment_type_info_category_purpose_prop," +
        "  debtor.name AS debtor_name, debtor.id AS debtor_id," +
        "  debtor.country AS debtor_country, debtor.postal_address AS debtor_postal_address," +
        "  debtor_account.iban AS debtor_account_iban," +
        "  debtor_account.other_id AS debtor_account_other_id," +
        "  debtor_account.currency AS debtor_account_currency," +
        "  debtor_agent.bic AS debtor_agent_bic," +
        "  debtor_agent.name AS debtor_agent_name," +
        "  debtor_agent.clearing_member_id AS debtor_agent_clearing_member_id," +
        "  creditor.name AS creditor_name, creditor.id AS creditor_id," +
        "  creditor.country AS creditor_country, creditor.postal_address AS creditor_postal_address," +
        "  creditor_account.iban AS creditor_account_iban," +
        "  creditor_account.other_id AS creditor_account_other_id," +
        "  creditor_account.currency AS creditor_account_currency," +
        "  creditor_agent.bic AS creditor_agent_bic," +
        "  creditor_agent.name AS creditor_agent_name," +
        "  creditor_agent.clearing_member_id AS creditor_agent_clearing_member_id," +
        "  emitter.national_number AS emitter_national_number," +
        "  emitter.name AS emitter_name," +
        "  emitter.account_iban AS emitter_account_iban," +
        "  remittance_reference" +
        " FROM remittance";

    private static final String SELECT_TRANSACTION =
        "SELECT transaction_id, remittance_id, instruction_id, end_to_end_id," +
        "  transaction_id_field, uetr," +
        "  amount.instructed AS amount_instructed," +
        "  amount.instructed_currency AS amount_instructed_currency," +
        "  amount.equivalent AS amount_equivalent," +
        "  amount.equivalent_currency AS amount_equivalent_currency," +
        "  amount.exchange_rate AS amount_exchange_rate," +
        "  charge_bearer, fx_deal_reference, instruction_code, purpose_code, purpose_proprietary," +
        "  payment_type_info.priority AS payment_type_info_priority," +
        "  payment_type_info.service_level_code AS payment_type_info_service_level_code," +
        "  payment_type_info.local_instrument_code AS payment_type_info_local_instrument_code," +
        "  payment_type_info.category_purpose_code AS payment_type_info_category_purpose_code," +
        "  payment_type_info.category_purpose_prop AS payment_type_info_category_purpose_prop," +
        "  debtor.name AS debtor_name, debtor.id AS debtor_id," +
        "  debtor.country AS debtor_country, debtor.postal_address AS debtor_postal_address," +
        "  debtor_account.iban AS debtor_account_iban," +
        "  debtor_account.other_id AS debtor_account_other_id," +
        "  debtor_account.currency AS debtor_account_currency," +
        "  debtor_agent.bic AS debtor_agent_bic," +
        "  debtor_agent.name AS debtor_agent_name," +
        "  ultimate_debtor_name, ultimate_debtor_id," +
        "  creditor.name AS creditor_name, creditor.id AS creditor_id," +
        "  creditor.country AS creditor_country, creditor.postal_address AS creditor_postal_address," +
        "  creditor_account.iban AS creditor_account_iban," +
        "  creditor_account.other_id AS creditor_account_other_id," +
        "  creditor_account.currency AS creditor_account_currency," +
        "  creditor_agent.bic AS creditor_agent_bic," +
        "  creditor_agent.name AS creditor_agent_name," +
        "  ultimate_creditor_name, ultimate_creditor_id," +
        "  intermediary_agent1_bic, intermediary_agent1_name," +
        "  intermediary_agent2_bic, intermediary_agent3_bic," +
        "  account_with_institution, beneficiary_name, beneficiary_account," +
        "  remittance_info_unstructured, remittance_info_structured," +
        "  instruction_for_cdtr_agent, instruction_for_dbtr_agent," +
        "  regulatory_reporting, original_amount, original_currency, charges_amount," +
        "  mandate_id, mandate_date_of_signature, amendment_indicator," +
        "  operation_code, recipient_name, recipient_account_iban," +
        "  recipient_amount, due_date, label" +
        " FROM transaction";

    private final Connection connection;

    public DuckDbPaymentRepository(Connection connection) {
        this.connection = connection;
    }

    @Override
    public Stream<Message> streamMessages() {
        return queryStream(SELECT_MESSAGE, this::mapMessage);
    }

    @Override
    public Stream<Remittance> streamRemittances() {
        return queryStream(SELECT_REMITTANCE, this::mapRemittance);
    }

    @Override
    public Stream<Transaction> streamTransactions() {
        return queryStream(SELECT_TRANSACTION, this::mapTransaction);
    }

    @Override
    public long countMessages() {
        return count("message");
    }

    @Override
    public long countRemittances() {
        return count("remittance");
    }

    @Override
    public long countTransactions() {
        return count("transaction");
    }

    private long count(String table) {
        String sql = "SELECT COUNT(*) FROM " + table;
        try (PreparedStatement stmt = connection.prepareStatement(sql);
             ResultSet rs = stmt.executeQuery()) {
            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to count " + table, e);
        }
    }

    private <T> Stream<T> queryStream(String sql, CheckedFunction<ResultSet, T> mapper) {
        try {
            PreparedStatement stmt = connection.prepareStatement(sql);
            stmt.setFetchSize(1000);
            ResultSet rs = stmt.executeQuery();
            return StreamSupport.stream(new Spliterators.AbstractSpliterator<T>(
                Long.MAX_VALUE, Spliterator.ORDERED) {
                @Override
                public boolean tryAdvance(Consumer<? super T> action) {
                    try {
                        if (rs.next()) {
                            action.accept(mapper.apply(rs));
                            return true;
                        }
                        rs.close();
                        stmt.close();
                        return false;
                    } catch (SQLException e) {
                        try { rs.close(); } catch (SQLException ignored) {}
                        try { stmt.close(); } catch (SQLException ignored) {}
                        throw new RuntimeException(e);
                    }
                }
            }, false);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to stream query", e);
        }
    }

    private Message mapMessage(ResultSet rs) throws SQLException {
        return new Message(
            rs.getString("msg_id"),
            rs.getString("creation_datetime"),
            getInteger(rs, "number_of_transactions"),
            rs.getBigDecimal("control_sum"),
            new Party(
                rs.getString("initiating_party_name"),
                rs.getString("initiating_party_id"),
                null,
                rs.getString("initiating_party_postal_address")
            ),
            rs.getString("message_format"),
            rs.getString("sender_reference"),
            rs.getString("customer_specified_ref"),
            rs.getString("message_index_total"),
            rs.getString("instructing_party"),
            rs.getString("ordering_customer_id"),
            rs.getString("ordering_customer_name"),
            rs.getString("account_servicing_inst"),
            rs.getString("sending_institution"),
            rs.getString("requested_execution_date"),
            rs.getString("authorisation"),
            rs.getString("bank_code"),
            rs.getString("account_number")
        );
    }

    private Remittance mapRemittance(ResultSet rs) throws SQLException {
        return new Remittance(
            rs.getString("remittance_id"),
            rs.getString("msg_id"),
            rs.getString("payment_method"),
            rs.getString("requested_execution_date"),
            rs.getString("requested_collection_date"),
            getBoolean(rs, "batch_booking"),
            getInteger(rs, "number_of_transactions"),
            rs.getBigDecimal("control_sum"),
            rs.getString("charge_bearer"),
            rs.getString("charges_account"),
            new PaymentTypeInfo(
                rs.getString("payment_type_info_priority"),
                rs.getString("payment_type_info_service_level_code"),
                rs.getString("payment_type_info_local_instrument_code"),
                rs.getString("payment_type_info_category_purpose_code"),
                rs.getString("payment_type_info_category_purpose_prop")
            ),
            new Party(
                rs.getString("debtor_name"),
                rs.getString("debtor_id"),
                rs.getString("debtor_country"),
                rs.getString("debtor_postal_address")
            ),
            new Account(
                rs.getString("debtor_account_iban"),
                rs.getString("debtor_account_other_id"),
                rs.getString("debtor_account_currency")
            ),
            new Agent(
                rs.getString("debtor_agent_bic"),
                rs.getString("debtor_agent_name"),
                rs.getString("debtor_agent_clearing_member_id")
            ),
            new Party(
                rs.getString("creditor_name"),
                rs.getString("creditor_id"),
                rs.getString("creditor_country"),
                rs.getString("creditor_postal_address")
            ),
            new Account(
                rs.getString("creditor_account_iban"),
                rs.getString("creditor_account_other_id"),
                rs.getString("creditor_account_currency")
            ),
            new Agent(
                rs.getString("creditor_agent_bic"),
                rs.getString("creditor_agent_name"),
                rs.getString("creditor_agent_clearing_member_id")
            ),
            rs.getString("emitter_national_number"),
            rs.getString("emitter_name"),
            rs.getString("emitter_account_iban"),
            rs.getString("remittance_reference")
        );
    }

    private Transaction mapTransaction(ResultSet rs) throws SQLException {
        return new Transaction(
            rs.getString("transaction_id"),
            rs.getString("remittance_id"),
            rs.getString("instruction_id"),
            rs.getString("end_to_end_id"),
            rs.getString("transaction_id_field"),
            rs.getString("uetr"),
            new Amount(
                rs.getBigDecimal("amount_instructed"),
                rs.getString("amount_instructed_currency"),
                rs.getBigDecimal("amount_equivalent"),
                rs.getString("amount_equivalent_currency"),
                rs.getBigDecimal("amount_exchange_rate")
            ),
            rs.getString("charge_bearer"),
            rs.getString("fx_deal_reference"),
            rs.getString("instruction_code"),
            rs.getString("purpose_code"),
            rs.getString("purpose_proprietary"),
            new PaymentTypeInfo(
                rs.getString("payment_type_info_priority"),
                rs.getString("payment_type_info_service_level_code"),
                rs.getString("payment_type_info_local_instrument_code"),
                rs.getString("payment_type_info_category_purpose_code"),
                rs.getString("payment_type_info_category_purpose_prop")
            ),
            new Party(
                rs.getString("debtor_name"),
                rs.getString("debtor_id"),
                rs.getString("debtor_country"),
                rs.getString("debtor_postal_address")
            ),
            new Account(
                rs.getString("debtor_account_iban"),
                rs.getString("debtor_account_other_id"),
                rs.getString("debtor_account_currency")
            ),
            new Agent(
                rs.getString("debtor_agent_bic"),
                rs.getString("debtor_agent_name"),
                null
            ),
            rs.getString("ultimate_debtor_name"),
            rs.getString("ultimate_debtor_id"),
            new Party(
                rs.getString("creditor_name"),
                rs.getString("creditor_id"),
                rs.getString("creditor_country"),
                rs.getString("creditor_postal_address")
            ),
            new Account(
                rs.getString("creditor_account_iban"),
                rs.getString("creditor_account_other_id"),
                rs.getString("creditor_account_currency")
            ),
            new Agent(
                rs.getString("creditor_agent_bic"),
                rs.getString("creditor_agent_name"),
                null
            ),
            rs.getString("ultimate_creditor_name"),
            rs.getString("ultimate_creditor_id"),
            rs.getString("intermediary_agent1_bic"),
            rs.getString("intermediary_agent1_name"),
            rs.getString("intermediary_agent2_bic"),
            rs.getString("intermediary_agent3_bic"),
            rs.getString("account_with_institution"),
            rs.getString("beneficiary_name"),
            rs.getString("beneficiary_account"),
            rs.getString("remittance_info_unstructured"),
            rs.getString("remittance_info_structured"),
            rs.getString("instruction_for_cdtr_agent"),
            rs.getString("instruction_for_dbtr_agent"),
            rs.getString("regulatory_reporting"),
            rs.getBigDecimal("original_amount"),
            rs.getString("original_currency"),
            rs.getBigDecimal("charges_amount"),
            rs.getString("mandate_id"),
            rs.getString("mandate_date_of_signature"),
            getBoolean(rs, "amendment_indicator"),
            rs.getString("operation_code"),
            rs.getString("recipient_name"),
            rs.getString("recipient_account_iban"),
            rs.getBigDecimal("recipient_amount"),
            rs.getString("due_date"),
            rs.getString("label")
        );
    }

    private static Integer getInteger(ResultSet rs, String column) throws SQLException {
        int val = rs.getInt(column);
        return rs.wasNull() ? null : val;
    }

    private static Boolean getBoolean(ResultSet rs, String column) throws SQLException {
        boolean val = rs.getBoolean(column);
        return rs.wasNull() ? null : val;
    }

    @FunctionalInterface
    private interface CheckedFunction<T, R> {
        R apply(T t) throws SQLException;
    }
}
