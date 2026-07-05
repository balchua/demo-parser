# Payment Parser — System Design

## 1. Overview

A Spring Boot Java application that parses multiple payment message formats (MT101, PAIN.001, PAIN.008, CFONB 160) into a canonical data model stored in DuckDB, then exports to Parquet files. Designed following Domain-Driven Design with three-layer architecture.

## 2. Key Decisions from Prior Discussions (Session: playful-cactus)

- **CQRS for bulk ingest**: Parser writes directly to Arrow vectors → DuckDB via C Data Interface, bypassing domain object materialization. Domain model is only instantiated on the read side (lazy, one record at a time).
- **Fastest DuckDB insert**: Arrow C Data Interface (`registerArrowStream` + `INSERT INTO ... SELECT`) — zero-copy columnar transfer, no serialization overhead.
- **Schema enforcement**: Arrow schema classes serve as single source of truth. Test-level validation ensures domain records match DuckDB DDL.
- **Minimal memory**: Streaming batch processing (65K rows / batch), no full-file materialization.

## 3. Dependencies (Latest Versions as of July 2026)

| Dependency | Version | Purpose |
|---|---|---|
| Spring Boot | 4.1.0 | Application framework, metrics, configuration |
| Spring Boot Starter Actuator | 4.1.0 | Micrometer metrics (Prometheus) |
| DuckDB JDBC | 1.5.4 | In-process analytical database |
| Apache Arrow (Java) | 24.0.0 | Columnar format, C Data Interface for zero-copy DuckDB |
| SLF4J + Logback | 2.0.x | Logging |
| Micrometer | 1.15.x | Metrics collection |
| Micrometer Registry Prometheus | 1.15.x | Prometheus export |
| JUnit 5 | 5.12.x | Testing |
| Maven | 3.9+ | Build tool |
| Java | 25 | Target runtime |

## 4. Module Structure (DDD Three-Layer Architecture)

```
payment-parser/
├── pom.xml                              # Parent POM (pom packaging)
│
├── domain/                              # DOMAIN LAYER — pure Java, zero external deps
│   ├── pom.xml
│   └── src/main/java/com/payment/domain/
│       ├── model/
│       │   ├── Message.java             # Canonical message (GrpHdr equivalent)
│       │   ├── Remittance.java          # Canonical remittance (PmtInf equivalent)
│       │   ├── Transaction.java         # Canonical transaction (CdtTrfTxInf equivalent)
│       │   ├── Party.java               # Struct: name, id, country, address
│       │   ├── Account.java             # Struct: iban, other_id, currency
│       │   ├── Agent.java               # Struct: bic, name, clearing_member_id
│       │   ├── Amount.java              # Struct: instructed, equivalent, rate
│       │   ├── PaymentTypeInfo.java     # Struct: priority, svclvl, purpose, etc.
│       │   └── PaymentFormat.java       # Enum: MT101, PAIN_001, PAIN_008, CFONB_160
│       └── repository/
│           └── PaymentRepository.java   # Port: stream read methods
│
├── infrastructure/                      # INFRASTRUCTURE LAYER — implements domain ports
│   ├── pom.xml                          # Depends on domain module
│   └── src/main/java/com/payment/infrastructure/
│       ├── persistence/
│       │   ├── duckdb/
│       │   │   ├── DuckDbFactory.java       # In-process DuckDB connection
│       │   │   ├── DuckDbTableManager.java  # CREATE TABLE IF NOT EXISTS
│       │   │   ├── DuckDbPaymentRepository.java  # Implements PaymentRepository
│       │   │   └── DuckDbExporter.java      # DuckDB → Parquet
│       │   └── arrow/
│       │       ├── PaymentArrowSchema.java  # Canonical Arrow schemas (3 tables)
│       │       ├── BatchConsumer.java       # @FunctionalInterface
│       │       ├── TableType.java           # Enum: MESSAGE, REMITTANCE, TRANSACTION
│       │       └── StreamingBatchConsumer.java  # Arrow → DuckDB via C Data Interface
│       └── parsing/
│           ├── PaymentParser.java           # Interface: parseStreaming()
│           ├── ParseStats.java              # Record: row counts
│           ├── pain001/
│           │   ├── Pain001Parser.java       # StAX streaming XML parser
│           │   └── Pain001FieldMapper.java
│           ├── pain008/
│           │   ├── Pain008Parser.java       # StAX streaming XML parser
│           │   └── Pain008FieldMapper.java
│           ├── mt101/
│           │   ├── Mt101Parser.java         # Line-by-line tag parser
│           │   └── Mt101FieldMapper.java
│           └── cfonb160/
│               ├── Cfonb160Parser.java      # Fixed-width 160-char parser
│               └── Cfonb160FieldMapper.java
│
├── generator/                            # TEST DATA GENERATION — produces sample files
│   ├── pom.xml                           # Depends on domain module
│   └── src/main/java/com/payment/generator/
│       ├── GeneratorSpec.java            # Config: format, remittance count, tx per remittance
│       ├── PaymentFileGenerator.java     # Interface
│       ├── pain001/
│       │   └── Pain001Generator.java     # StAX-based PAIN.001 XML writer
│       ├── pain008/
│       │   └── Pain008Generator.java     # StAX-based PAIN.008 XML writer
│       ├── mt101/
│       │   └── Mt101Generator.java       # MT101 text file writer
│       └── cfonb160/
│           └── Cfonb160Generator.java    # CFONB 160 fixed-width writer
│
└── application/                           # APPLICATION LAYER — orchestrates + entry points
    ├── pom.xml                            # Depends on domain + infrastructure + generator
    └── src/main/java/com/payment/application/
        ├── PaymentParserApplication.java  # Spring Boot main class
        ├── service/
        │   ├── ParseAndLoadService.java   # Use case: parse → load, captures metrics
        │   ├── ExportService.java         # Use case: DuckDB → Parquet export
        │   └── GenerateService.java       # Use case: generate sample data file
        ├── reporting/
        │   └── RunReporter.java           # Post-run log summary (separate concern)
        ├── config/
        │   ├── PaymentParserProperties.java  # @ConfigurationProperties
        │   └── MetricsConfig.java            # Micrometer configuration
        └── metrics/
            └── ParseMetrics.java             # Micrometer timers + counters
```

### 4.1 Domain Layer (`domain/`)

Zero external dependencies. Contains the pure business model:
- **Core records**: `Message`, `Remittance`, `Transaction` — immutable Java records with all canonical fields
- **Group records**: `Party`, `Account`, `Agent`, `Amount`, `PaymentTypeInfo` — nested structs for logical aggregates
- **Repository port**: `PaymentRepository` interface with streaming read methods (`streamMessages()`, `streamRemittances()`, `streamTransactions()`)
- **Enum**: `PaymentFormat` — MT101, PAIN_001, PAIN_008, CFONB_160
- **No Value Objects, no Exceptions** — pure carrier records, validation at boundary

### 4.2 Infrastructure Layer (`infrastructure/`)

Depends on `domain` module plus external libraries (DuckDB, Arrow, SLF4J). Contains:
- **Persistence**: DuckDB connection, table management, `PaymentRepository` implementation, Parquet export
- **Arrow**: Canonical Arrow schemas, batch consumers, C Data Interface streaming
- **Parsing**: Format-specific parsers for MT101, PAIN.001, PAIN.008, CFONB 160 — all produce Arrow vectors directly (no domain object materialization on write path)

### 4.3 Generator Module (`generator/`)

Depends on `domain` module. Produces sample payment files for testing and benchmarking. Each format-specific generator implements `PaymentFileGenerator` and produces a valid file according to the spec (`GeneratorSpec`):

```yaml
payment-parser:
  generate:
    format: pain001           # mt101 | pain001 | pain008 | cfonb160
    remittance-count: 3       # number of PmtInf groups (or equivalent)
    transactions-per-remittance:
      min: 1
      max: 10                 # each remittance gets [min, max] transactions
    output-dir: ./test-data
```

The `GeneratorSpec` record captures all parameters. Generators use streaming writers (StAX for XML, line-by-line for MT101/CFONB) to produce files without materializing the full content in memory.

### 4.4 Application Layer (`application/`)

Spring Boot application that wires domain + infrastructure + generator together. Contains:
- **Entry points**: CLI-driven Spring Boot application
- **Use case services**: `ParseAndLoadService` orchestrates parsing → DuckDB loading; `ExportService` orchestrates DuckDB → Parquet
- **Configuration**: `@ConfigurationProperties` for YAML config, Micrometer metrics setup
- **Metrics**: Timers and counters for parse/load/export durations and row counts

## 5. Canonical Domain Model (Java Records)

Pure carrier records, no validation. Structs only where fields form a logical aggregate (Party with address, Account, Agent, Amount). Independent identifiers (instruction_id, uetr, mandate_id) remain flat for direct query access.

```java
// ── Group records (logical aggregates only) ──

public record Party(String name, String id, String country, String postalAddress) {}
public record Account(String iban, String otherId, String currency) {}
public record Agent(String bic, String name, String clearingMemberId) {}
public record Amount(BigDecimal instructed, String instructedCurrency,
    BigDecimal equivalent, String equivalentCurrency, BigDecimal exchangeRate) {}
public record PaymentTypeInfo(String priority, String serviceLevelCode,
    String localInstrumentCode, String categoryPurposeCode,
    String categoryPurposeProprietary) {}

// ── Core domain records (structs + flat fields) ──

public record Message(
    String msgId,
    String creationDateTime,
    Integer numberOfTransactions,
    BigDecimal controlSum,
    Party initiatingParty,             // STRUCT
    String messageFormat,
    // MT101 flat fields
    String senderReference,
    String customerSpecifiedReference,
    String messageIndexTotal,
    String instructingParty,
    String orderingCustomerId,
    String orderingCustomerName,
    String accountServicingInstitution,
    String sendingInstitution,
    String requestedExecutionDate,
    String authorisation,
    // CFONB flat fields
    String bankCode,
    String accountNumber
) {}

public record Remittance(
    String remittanceId,
    String msgId,
    String paymentMethod,
    String requestedExecutionDate,
    String requestedCollectionDate,
    Boolean batchBooking,
    Integer numberOfTransactions,
    BigDecimal controlSum,
    String chargeBearer,
    String chargesAccount,
    PaymentTypeInfo paymentTypeInfo,   // STRUCT
    // Debtor
    Party debtor,                      // STRUCT
    Account debtorAccount,             // STRUCT
    Agent debtorAgent,                 // STRUCT
    // Creditor (PAIN.008)
    Party creditor,                    // STRUCT
    Account creditorAccount,           // STRUCT
    Agent creditorAgent,              // STRUCT
    // CFONB flat fields
    String emitterNationalNumber,
    String emitterName,
    String emitterAccountIban,
    String remittanceReference
) {}

public record Transaction(
    String transactionId,
    String remittanceId,
    // Payment ID — flat (each field independently queried)
    String instructionId,
    String endToEndId,
    String transactionIdField,
    String uetr,
    // Amount — STRUCT (always queried together)
    Amount amount,
    // Flat fields
    String chargeBearer,
    String fxDealReference,
    String instructionCode,
    String purposeCode,
    String purposeProprietary,
    // PaymentTypeInfo — STRUCT
    PaymentTypeInfo paymentTypeInfo,
    // Debtor side
    Party debtor,                      // STRUCT
    Account debtorAccount,             // STRUCT
    Agent debtorAgent,                 // STRUCT
    String ultimateDebtorName,         // flat
    String ultimateDebtorId,           // flat
    // Creditor side
    Party creditor,                    // STRUCT
    Account creditorAccount,           // STRUCT
    Agent creditorAgent,               // STRUCT
    String ultimateCreditorName,       // flat
    String ultimateCreditorId,         // flat
    // Intermediary — flat
    String intermediaryAgent1Bic,
    String intermediaryAgent1Name,
    String intermediaryAgent2Bic,
    String intermediaryAgent3Bic,
    // MT101 flat fields
    String accountWithInstitution,
    String beneficiaryName,
    String beneficiaryAccount,
    // Remittance info — STRUCT (two complementary text fields)
    String remittanceInfoUnstructured,
    String remittanceInfoStructured,
    // Flat instruction fields
    String instructionForCreditorAgent,
    String instructionForDebtorAgent,
    String regulatoryReporting,
    BigDecimal originalAmount,
    String originalCurrency,
    BigDecimal chargesAmount,
    // PAIN.008 mandate — flat fields
    String mandateId,
    String mandateDateOfSignature,
    Boolean amendmentIndicator,
    // CFONB flat fields
    String operationCode,
    String recipientName,
    String recipientAccountIban,
    BigDecimal recipientAmount,
    String dueDate,
    String label
) {}
```

## 6. Canonical DuckDB Schema (with STRUCT Types)

DuckDB supports `STRUCT` natively. Each struct maps to a Java group record and produces a nested Parquet column group.

### 6.1 `message` Table

```sql
CREATE TABLE message (
    msg_id                    VARCHAR PRIMARY KEY,
    creation_datetime         VARCHAR,
    number_of_transactions    INTEGER,
    control_sum               DECIMAL(18,2),
    initiating_party          STRUCT(name VARCHAR, id VARCHAR, postal_address VARCHAR),
    message_format            VARCHAR,
    sender_reference          VARCHAR,         -- MT101 Field 20
    customer_specified_ref    VARCHAR,         -- MT101 Field 21R
    message_index_total       VARCHAR,         -- MT101 Field 28D
    instructing_party         VARCHAR,         -- MT101 Field 50a
    ordering_customer_id      VARCHAR,         -- MT101 Field 50a cust
    ordering_customer_name    VARCHAR,         -- MT101 Field 50H
    account_servicing_inst    VARCHAR,         -- MT101 Field 52a
    sending_institution       VARCHAR,         -- MT101 Field 51A
    requested_execution_date  VARCHAR,         -- MT101 Field 30
    authorisation             VARCHAR,         -- MT101 Field 25
    bank_code                 VARCHAR,         -- CFONB
    account_number            VARCHAR          -- CFONB
);
```

### 6.2 `remittance` Table

```sql
CREATE TABLE remittance (
    remittance_id             VARCHAR PRIMARY KEY,
    msg_id                    VARCHAR REFERENCES message(msg_id),
    payment_method            VARCHAR,
    requested_execution_date  VARCHAR,
    requested_collection_date VARCHAR,
    batch_booking             BOOLEAN,
    number_of_transactions    INTEGER,
    control_sum               DECIMAL(18,2),
    charge_bearer             VARCHAR,
    charges_account           VARCHAR,
    payment_type_info         STRUCT(
        priority              VARCHAR,
        service_level_code    VARCHAR,
        local_instrument_code VARCHAR,
        category_purpose_code VARCHAR,
        category_purpose_prop VARCHAR
    ),
    debtor                    STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR),
    debtor_account            STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR),
    debtor_agent              STRUCT(bic VARCHAR, name VARCHAR, clearing_member_id VARCHAR),
    creditor                  STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR),
    creditor_account          STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR),
    creditor_agent            STRUCT(bic VARCHAR, name VARCHAR, clearing_member_id VARCHAR),
    emitter                   STRUCT(national_number VARCHAR, name VARCHAR, account_iban VARCHAR),
    remittance_reference      VARCHAR
);
```

### 6.3 `transaction` Table

```sql
CREATE TABLE transaction (
    transaction_id            VARCHAR PRIMARY KEY,
    remittance_id             VARCHAR REFERENCES remittance(remittance_id),
    -- Payment identification — flat fields
    instruction_id            VARCHAR,
    end_to_end_id             VARCHAR,
    transaction_id_field      VARCHAR,
    uetr                      VARCHAR(36),
    -- Amount — STRUCT (monetary aggregate)
    amount                    STRUCT(
        instructed            DECIMAL(18,2),
        instructed_currency   VARCHAR(3),
        equivalent            DECIMAL(18,2),
        equivalent_currency   VARCHAR(3),
        exchange_rate         DECIMAL(18,6)
    ),
    -- Flat fields
    charge_bearer             VARCHAR,
    fx_deal_reference         VARCHAR,
    instruction_code          VARCHAR,
    purpose_code              VARCHAR,
    purpose_proprietary       VARCHAR,
    payment_type_info         STRUCT(
        priority              VARCHAR,
        service_level_code    VARCHAR,
        local_instrument_code VARCHAR,
        category_purpose_code VARCHAR,
        category_purpose_prop VARCHAR
    ),
    -- Debtor side
    debtor                    STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR),
    debtor_account            STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR),
    debtor_agent              STRUCT(bic VARCHAR, name VARCHAR),
    ultimate_debtor_name      VARCHAR,
    ultimate_debtor_id        VARCHAR,
    -- Creditor side
    creditor                  STRUCT(name VARCHAR, id VARCHAR, country VARCHAR, postal_address VARCHAR),
    creditor_account          STRUCT(iban VARCHAR, other_id VARCHAR, currency VARCHAR),
    creditor_agent            STRUCT(bic VARCHAR, name VARCHAR),
    ultimate_creditor_name    VARCHAR,
    ultimate_creditor_id      VARCHAR,
    -- Intermediary — flat
    intermediary_agent1_bic   VARCHAR,
    intermediary_agent1_name  VARCHAR,
    intermediary_agent2_bic   VARCHAR,
    intermediary_agent3_bic   VARCHAR,
    -- MT101 — flat
    account_with_institution  VARCHAR,
    beneficiary_name          VARCHAR,
    beneficiary_account       VARCHAR,
    -- Remittance info — flat
    remittance_info_unstructured VARCHAR,
    remittance_info_structured VARCHAR,
    -- Flat instruction fields
    instruction_for_cdtr_agent VARCHAR,
    instruction_for_dbtr_agent VARCHAR,
    regulatory_reporting      VARCHAR,
    original_amount           DECIMAL(18,2),
    original_currency         VARCHAR,
    charges_amount            DECIMAL(18,2),
    -- PAIN.008 mandate — flat
    mandate_id                VARCHAR,
    mandate_date_of_signature VARCHAR,
    amendment_indicator       BOOLEAN,
    -- CFONB — flat
    operation_code            VARCHAR,
    recipient_name            VARCHAR,
    recipient_account_iban    VARCHAR,
    recipient_amount          DECIMAL(18,2),
    due_date                  VARCHAR,
    label                     VARCHAR
);
```

### 6.4 Source Format Mapping Summary

| Canonical Field | PAIN.001 | PAIN.008 | MT101 | CFONB 160 |
|---|---|---|---|---|
| **STRUCT: Party (name, id, country, address)** | | | | |
| `initiating_party` | GrpHdr/InitgPty | GrpHdr/InitgPty | Field 50a | Record 03 |
| `debtor` | PmtInf/Dbtr | — | Field 50H | — |
| `creditor` | — | PmtInf/Cdtr | — | — |
| **STRUCT: Account (iban, other_id, currency)** | | | | |
| `debtor_account` | PmtInf/DbtrAcct | — | — | Record 03 |
| `creditor_account` | — | PmtInf/CdtrAcct | — | — |
| **STRUCT: Agent (bic, name, clearing_member)** | | | | |
| `debtor_agent` | PmtInf/DbtrAgt | — | — | — |
| `creditor_agent` | — | PmtInf/CdtrAgt | — | — |
| **STRUCT: Amount (instructed, equivalent, rate)** | | | | |
| `amount` | Amt/InstdAmt+EqvtAmt | Amt/InstdAmt | Field 32B+33B+36 | Record 06 |
| **STRUCT: PaymentTypeInfo (priority, svclvl, lclinstr, ctgypurp)** | | | | |
| `payment_type_info` | PmtTpInf | PmtTpInf | — | — |
| **FLAT: Payment identification** | | | | |
| `instruction_id` | PmtId/InstrId | PmtId/InstrId | Field 21 | — |
| `end_to_end_id` | PmtId/EndToEndId | PmtId/EndToEndId | — | — |
| `uetr` | PmtId/UETR | PmtId/UETR | — | — |
| **FLAT: Intermediary chain** | | | | |
| `intermediary_agent1_bic` | IntrmyAgt1 | — | Field 56a | — |
| **FLAT: Remittance** | | | | |
| `remittance_info_unstructured` | RmtInf/Ustrd | RmtInf/Ustrd | Field 70 | Record 06/07 |
| **FLAT: Mandate** | | | | |
| `mandate_id` | — | MndtId | — | — |
| **FLAT: CFONB** | | | | |
| `operation_code`, `recipient_name`, etc. | — | — | — | Record 06 |

## 6. Module Dependency Graph

```
application  ──depends on──▶  domain
application  ──depends on──▶  infrastructure  ──depends on──▶  domain
application  ──depends on──▶  generator       ──depends on──▶  domain
```

Domain has zero dependencies. Infrastructure and generator both depend on domain only. Application wires everything together.

## 7. Data Flow Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  APPLICATION LAYER                                                           │
│                                                                             │
│  ParseAndLoadService                                                        │
│    ├── 1. Resolve parser by format                                          │
│    ├── 2. Create DuckDB connection + tables                                 │
│    ├── 3. Parse file (streaming) → Micrometer timer                         │
│    ├── 4. Load into DuckDB (streaming) → Micrometer timer                   │
│    └── 5. Return stats + metrics                                            │
│                                                                             │
│  ExportService                                                              │
│    ├── 1. Connect to DuckDB                                                 │
│    ├── 2. COPY TO PARQUET → Micrometer timer                                │
│    └── 3. Return file paths                                                 │
└─────────────────────────────────────────────────────────────────────────────┘
         │                                │
         ▼                                ▼
┌─────────────────────────┐   ┌──────────────────────────┐
│  INFRASTRUCTURE LAYER   │   │  INFRASTRUCTURE LAYER    │
│                         │   │                          │
│  Parser (per format)    │   │  DuckDbExporter          │
│    → Arrow vectors      │   │    → COPY TO PARQUET     │
│    → BatchConsumer      │   │                          │
│    → C Data Interface   │   │                          │
│         │               │   │                          │
│         ▼               │   │                          │
│    DuckDB (in-memory)   │   │                          │
└─────────────────────────┘   └──────────────────────────┘
```

### Write Path (Infrastructure only — no domain objects)
1. Input file is opened as a stream by the format-specific parser
2. Parser produces Arrow `VectorSchemaRoot` batches (configurable batch size, default 65K rows)
3. `StreamingBatchConsumer.accept()` receives each batch and registers it via DuckDB C Data Interface
4. DuckDB `SET memory_limit` and `SET threads` configured before loading
5. Each batch is inserted into DuckDB via `registerArrowStream` + `INSERT INTO ... SELECT`
6. Timing is captured by `ParseAndLoadService` (application layer), not by infrastructure

### Read Path (Domain model — lazy materialization)
1. `DuckDbPaymentRepository` implements domain `PaymentRepository` interface
2. Streaming queries via JDBC cursor: `streamMessages()`, `streamRemittances()`, `streamTransactions()`
3. Each row cursor maps to a domain record (materialized one at a time, lazy)

### Metrics Flow (Application Layer Only)
```
ParseAndLoadService
  ├── timer.start()
  ├── parser.parse(file)            → ParseStats (pure row counts, no timing)
  ├── timer.stop()                  → parse_duration
  ├── timer.start()
  ├── consumer → DuckDB load
  ├── timer.stop()                  → load_duration
  ├── timer.start()
  ├── exporter → Parquet
  ├── timer.stop()                  → export_duration
  └── RunReporter.log(result)       → formatted summary to stdout/log

Infrastructure is never aware of timing or metrics.
```

## 8. Configuration

```yaml
payment-parser:
  input:
    file: /path/to/input
    format: auto                    # auto | mt101 | pain001 | pain008 | cfonb160
  batch:
    size: 65536                     # rows per Arrow batch
  duckdb:
    memory-limit: 1GB               # DuckDB memory pool
    threads: 4                      # DuckDB parallelism
    mode: in-memory                 # in-memory | file
    file: ./data/payments.db
  export:
    output-dir: ./output
    compression: zstd               # parquet compression
  generate:
    format: pain001                 # mt101 | pain001 | pain008 | cfonb160
    remittance-count: 3
    transactions-per-remittance:
      min: 1
      max: 10
    output-dir: ./test-data
  metrics:
    enabled: true
    prometheus: true
```

## 9. Metrics (Micrometer + Actuator + Prometheus)

| Metric Name | Type | Tags | Description |
|---|---|---|---|
| `payment.parser.parse.duration` | Timer | `format` | Time to parse input file |
| `payment.parser.load.duration` | Timer | `table` | Time to load data into DuckDB (per table) |
| `payment.parser.export.duration` | Timer | — | Time to export DuckDB to Parquet |
| `payment.parser.rows.parsed` | Counter | `table` | Rows parsed per table type |
| `payment.parser.bytes.read` | Counter | `format` | Input file bytes processed |
| `payment.parser.memory.duckdb` | Gauge | — | DuckDB memory usage |
| `payment.parser.memory.offheap` | Gauge | — | Arrow off-heap memory usage |
| `payment.parser.batch.size` | Gauge | `table` | Current batch size |
| `payment.parser.generate.duration` | Timer | `format` | Time to generate test data file |

Accessed via:
- Spring Boot Actuator: `/actuator/metrics/payment.parser.*`
- Prometheus: `/actuator/prometheus`

## 10. Payment Format Parsers

### 10.1 PAIN.001 ISO 20022 XML
- **Parser**: StAX streaming (`XMLStreamReader`)
- **Structure**: `GrpHdr` → Message, `PmtInf` → Remittance, `CdtTrfTxInf` → Transaction
- **Fields**: All ~50 data elements mapped to canonical fields per section 6 tables

### 10.2 PAIN.008 ISO 20022 XML
- **Parser**: StAX streaming
- **Structure**: `GrpHdr` → Message, `PmtInf` → Remittance, `DrctDbtTxInf` → Transaction
- **Key difference**: debtor/creditor roles reversed vs pain.001; adds mandate fields

### 10.3 MT101 SWIFT FIN
- **Parser**: Line-by-line tag parser (`{tag:value}`)
- **Structure**: Sequence A → Message (fields 20,28D,50a,30) + Remittance (52a,50H); Sequence B → Transaction (21,32B,59a,70,71A, etc.)
- **Fields**: All 25 tags mapped to canonical fields

### 10.4 CFONB 160 (AFB160) — French Domestic Transfer/Direct Debit
- **Parser**: Fixed-width record parser (160 chars/line)
- **Structure**:
  - Record 03 (Emitter) → Message + Remittance (bank code, NNE, emitter name, account, due date, ref)
  - Record 06 (Recipient) → Transaction (name, account, amount, operation code, label)
  - Record 07 (Recipient II) → Transaction complement (extended info)
  - Record 08 (Total) → Message control sum

## 11. DDD Layer Rules

| Layer | Depends On | Contains | External Dependencies |
|---|---|---|---|
| **Domain** | nothing | Core records + group records, PaymentFormat enum, PaymentRepository port | **None** |
| **Infrastructure** | domain | Parsers, DuckDB/Arrow (structs), repository implementations | DuckDB, Arrow, SLF4J |
| **Application** | domain + infra | Spring Boot main, use case services, config, metrics | Spring, Micrometer |
| **Generator** | domain | File generators for all 4 formats | — |

Key rules:
- Domain imports NOTHING from infrastructure or application
- Infrastructure implements domain ports (inversion of control)
- Application wires domain + infrastructure via Spring DI
- Write path bypasses domain objects for performance (CQRS)
- Domain model only materialized on read path

## 12. Performance Strategy

- **Streaming parsers** — StAX for XML, line-by-line for MT101, fixed-width for CFONB — no DOM materialization
- **Arrow vector reuse** — `VectorSchemaRoot` reused across batches, reset per batch
- **Struct vectors** — Arrow `StructVector` for nested groups; child vectors allocated once and reused
- **C Data Interface** — zero-copy Arrow → DuckDB, bypasses JDBC serialization
- **DuckDB in-memory** — avoids disk I/O during ingest; final export is single `COPY TO PARQUET`
- **Configurable batch size** — tune for memory/latency tradeoff
- **Off-heap allocation** — Arrow `RootAllocator` with bounded limit

## 13. Usage

```bash
# Generate test data
java -jar application/target/payment-parser-application-1.0.0.jar \
  --payment-parser.generate.format=pain001 \
  --payment-parser.generate.remittance-count=3 \
  --payment-parser.generate.transactions-per-remittance.min=1 \
  --payment-parser.generate.transactions-per-remittance.max=10

# Parse and load a file
java -jar application/target/payment-parser-application-1.0.0.jar \
  --payment-parser.input.file=path/to/pain001.xml \
  --payment-parser.input.format=pain001

# Export DuckDB to Parquet
java -jar application/target/payment-parser-application-1.0.0.jar \
  --payment-parser.export.output-dir=./output
```

## 15. Concurrent Processing & Isolation

Real-world usage: a Kafka consumer receives events (file paths), each producing an independent Parquet output set.

### Isolation Model

Each event gets its own isolated resources — no shared mutable state:

```
Event A ──▶ Allocator A ──▶ DuckDB conn A ──▶ output/A-message.parquet
Event B ──▶ Allocator B ──▶ DuckDB conn B ──▶ output/B-message.parquet
```

| Resource | Strategy | Race Condition? |
|---|---|---|
| `RootAllocator` | One per event, bounded limit (e.g. 512 MB) | No — local to thread |
| DuckDB connection | `jdbc:duckdb:` (in-memory), one per event | No — isolated per connection |
| Arrow vectors | Created per batch, reused within event | No — single thread per event |
| Parquet output | `{event-id}-{table}.parquet` naming | No — unique file names |
| File reads | Each event reads its own input file | No — read-only |

### Lifecycle Per Event

```java
// Pseudo-code — Kafka listener creates this per record
void onEvent(PaymentFileEvent event) {
    try (var allocator = new RootAllocator(512 * 1024 * 1024);
         var conn = DuckDbFactory.newConnection();
         var consumer = new StreamingBatchConsumer(conn, "event-" + event.id())) {

        var parser = ParserRegistry.resolve(event.format());
        var stats = parser.parse(event.path(), allocator, consumer);

        var exporter = new DuckDbExporter(conn, event.outputDir(), event.id());
        var files = exporter.exportAll();

        log.info("Processed {}: {} rows in {} files", event.id(), stats, files.size());
    }
}
```

### Thread Safety

- All infrastructure classes are **single-threaded by design** — no locks, no `synchronized`
- Application layer manages parallelism (virtual threads, thread pool)
- `ParseAndLoadService` / `ExportService` are **not singletons** — instantiated per event
- DuckDB in-memory connections are fully isolated — no table name collisions, no lock contention

### Output File Naming

```
{output-dir}/{event-id}/message.parquet
{output-dir}/{event-id}/remittance.parquet
{output-dir}/{event-id}/transaction.parquet
```

Subdirectory per event avoids file name collisions and simplifies cleanup.

## 16. Future Considerations

- Add camt.053/camt.054 statement parsing (complementary to CFONB 160)
- Add pain.002 status report parsing
- Multi-threaded parsing for large files (split by PmtInf boundaries)
- DuckDB persistent mode for cross-session analysis
