package com.payment.infrastructure.persistence.arrow;

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PaymentArrowSchemaTest {

    @Test
    void messageSchemaHasRequiredFields() {
        Schema schema = PaymentArrowSchema.messageSchema();
        assertNotNull(schema.getFields().stream()
            .filter(f -> "msg_id".equals(f.getName())).findFirst().orElse(null));
        assertNotNull(schema.getFields().stream()
            .filter(f -> "initiating_party".equals(f.getName())).findFirst().orElse(null));
    }

    @Test
    void remittanceSchemaHasStructs() {
        Schema schema = PaymentArrowSchema.remittanceSchema();
        Field debtorField = schema.getFields().stream()
            .filter(f -> "debtor".equals(f.getName())).findFirst().orElse(null);
        assertNotNull(debtorField);
        assertEquals(ArrowType.ArrowTypeID.Struct, debtorField.getType().getTypeID());
    }

    @Test
    void transactionSchemaHasAllStructs() {
        Schema schema = PaymentArrowSchema.transactionSchema();
        assertNotNull(schema.getFields().stream()
            .filter(f -> "amount".equals(f.getName())).findFirst().orElse(null));
        assertNotNull(schema.getFields().stream()
            .filter(f -> "debtor".equals(f.getName())).findFirst().orElse(null));
        assertNotNull(schema.getFields().stream()
            .filter(f -> "creditor".equals(f.getName())).findFirst().orElse(null));
    }
}
