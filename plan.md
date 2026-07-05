# Implementation Plan — Payment Parser

**Reference**: `docs/design.md` for full architecture details.
**Approach**: Domain-Driven Design with CQRS. Each phase builds on the previous.

---

## Task Dependency Graph

```
Phase 1 (Domain)
    │
    ├──▶ Phase 2a (Persistence: Arrow schema, DuckDB)
    │         │
    │         ├──▶ Phase 2b (Parsers: 4 format parsers)
    │         │         │
    │         ▼         ▼
    │    Phase 3 (Integration: parse → DuckDB pipeline)
    │         │
    │         ├──▶ Phase 4 (Generator)
    │         │
    │         └──▶ Phase 5 (Application: Spring Boot, timings, reporting)
    │                    │
    │                    └──▶ Phase 6 (Testing)
    │
    └── independent tasks run in parallel
```

---

## Phase 1 — Domain Layer

*No external dependencies. Pure Java records.*

### 1.1 Root POM
- **File**: `pom.xml`
- **Action**: Multi-module parent with `<modules>` for domain, infrastructure, generator, application
- **Properties**: Java 25, Arrow 24.0.0, DuckDB 1.5.4, Spring Boot 4.1.0
- **Dependency management**: lock all versions in `<dependencyManagement>`
- **Build plugins**: `maven-compiler-plugin`, `maven-surefire-plugin` with `--add-opens`

### 1.2 Domain Module POM
- **File**: `domain/pom.xml`
- **Action**: `<parent>` = root pom, artifact = `payment-domain`
- **Note**: Zero dependencies. No Spring, no Arrow, no DuckDB.

### 1.3 Group Records (Structs)
- **Files**: `domain/src/main/java/com/payment/domain/model/*.java`
- **Classes**:
  - `Party` — `String name, id, country, postalAddress`
  - `Account` — `String iban, otherId, currency`
  - `Agent` — `String bic, name, clearingMemberId`
  - `Amount` — `BigDecimal instructed, String instructedCurrency, BigDecimal equivalent, String equivalentCurrency, BigDecimal exchangeRate`
  - `PaymentTypeInfo` — `String priority, serviceLevelCode, localInstrumentCode, categoryPurposeCode, categoryPurposeProprietary`
- **Note**: Pure records. No validation, no logic.

### 1.4 Core Domain Records
- **Files**: `domain/src/main/java/com/payment/domain/model/Message.java`, `Remittance.java`, `Transaction.java`
- **Message fields**: See design doc section 5
- **Remittance fields**: See design doc section 5
- **Transaction fields**: See design doc section 5
- **Note**: Use group records above as struct fields. Everything else is flat String/BigDecimal/Integer/Boolean.

### 1.5 PaymentFormat Enum
- **File**: `domain/src/main/java/com/payment/domain/model/PaymentFormat.java`
- **Values**: `MT101, PAIN_001, PAIN_008, CFONB_160`

### 1.6 PaymentRepository Port
- **File**: `domain/src/main/java/com/payment/domain/repository/PaymentRepository.java`
- **Methods**:
  ```java
  Stream<Message> streamMessages();
  Stream<Remittance> streamRemittances(String msgId);
  Stream<Transaction> streamTransactions(String remittanceId);
  long countMessages();
  long countRemittances();
  long countTransactions();
  ```
- **Note**: Interface only. Implementation in infrastructure.

---

## Phase 2 — Infrastructure: Persistence + Parsing

*These two tracks are independent and can run in parallel.*

### Track 2A — Persistence (Arrow/DuckDB)

#### 2A.1 Infrastructure Module POM
- **File**: `infrastructure/pom.xml`
- **Dependencies**: domain module, `duckdb_jdbc`, `arrow-vector`, `arrow-memory-unsafe`, `arrow-c-data`, SLF4J

#### 2A.2 Arrow Schema Definition
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/arrow/PaymentArrowSchema.java`
- **Content**: 3 `org.apache.arrow.vector.types.pojo.Schema` definitions (message, remittance, transaction)
- **Struct fields**: Use `ArrowType.Struct` for Party, Account, Agent, Amount, PaymentTypeInfo
- **Flat fields**: Use `Utf8`, `Decimal128(18,2)`, `DateDay`, etc.
- **Constants**: Field names as `String` constants for reuse

#### 2A.3 TableType + BatchConsumer + ParseStats
- **Files**:
  - `TableType.java` — enum: `MESSAGE, REMITTANCE, TRANSACTION`
  - `BatchConsumer.java` — `@FunctionalInterface void accept(TableType type, VectorSchemaRoot root)`
  - `ParseStats.java` — record `long messageRows, remittanceRows, transactionRows`

#### 2A.4 DuckDbFactory
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/duckdb/DuckDbFactory.java`
- **Method**: `DuckDBConnection newConnection()` via `DriverManager.getConnection("jdbc:duckdb:")`
- **Config**: Accept connection string (in-memory or file-based)

#### 2A.5 DuckDbTableManager
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/duckdb/DuckDbTableManager.java`
- **Action**: `CREATE TABLE IF NOT EXISTS` for message, remittance, transaction with DuckDB `STRUCT` types
- **DDL**: See design doc section 6.1–6.3

#### 2A.6 StreamingBatchConsumer
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/arrow/StreamingBatchConsumer.java`
- **Implements**: `BatchConsumer`
- **Logic**: On each `accept()`, convert `VectorSchemaRoot` → `ArrowArrayStream` via C Data Interface → `registerArrowStream` → `INSERT INTO ... SELECT`
- **Note**: Zero-copy, no JDBC row-by-row

#### 2A.7 DuckDbPaymentRepository
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/duckdb/DuckDbPaymentRepository.java`
- **Implements**: `PaymentRepository` (domain port)
- **Logic**: JDBC `PreparedStatement` + cursor streaming → map rows to domain records
- **Struct handling**: Extract struct fields with DOT notation (`debtor.name`, `debtor_account.iban`)

#### 2A.8 DuckDbExporter
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/persistence/duckdb/DuckDbExporter.java`
- **Action**: `COPY message TO 'output/message.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)` for each table
- **Config**: Output directory, compression, file naming

### Track 2B — Parsers

#### 2B.1 PaymentParser Interface
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/parsing/PaymentParser.java`
- **Method**: `ParseStats parse(Path file, BufferAllocator allocator, BatchConsumer consumer)`

#### 2B.2 Pain001Parser
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/parsing/pain001/Pain001Parser.java`
- **Parser**: StAX `XMLStreamReader` streaming
- **Mapping**:
  - `GrpHdr` → `BatchConsumer.accept(MESSAGE, root)`
  - `PmtInf` → `BatchConsumer.accept(REMITTANCE, root)`
  - `CdtTrfTxInf` → `BatchConsumer.accept(TRANSACTION, root)`
- **Structs**: Navigate XML children to populate Party, Account, Agent, Amount, PaymentTypeInfo vectors
- **Batch size**: Configurable (default 65,536 rows), flush on each batch

#### 2B.3 Pain008Parser
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/parsing/pain008/Pain008Parser.java`
- **Parser**: StAX streaming (same pattern as Pain001)
- **Differences**: `DrctDbtTxInf` instead of `CdtTrfTxInf`; mandate fields; creditor/debtor roles reversed

#### 2B.4 Mt101Parser
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/parsing/mt101/Mt101Parser.java`
- **Parser**: Line-by-line `{tag:value}` tokenizer
- **Structure**: Sequence A → Message + Remittance (batch-level), Sequence B → Transaction
- **Fields**: 20, 21R, 28D → Message; 30, 50H, 52A → Remittance; 21, 32B, 59a, 70, 71A → Transaction

#### 2B.5 Cfonb160Parser
- **File**: `infrastructure/src/main/java/com/payment/infrastructure/parsing/cfonb160/Cfonb160Parser.java`
- **Parser**: Fixed-width (160 chars/line), read line-by-line
- **Record types**: 03 → Remittance, 06 → Transaction, 07 → Transaction complement, 08 → Message control
- **Field positions**: Bank code (pos 3-4), NNE (13-18), account (various), amount (with hex sign marker)

---

## Phase 3 — Generator Module

#### 3.1 Generator Module POM
- **File**: `generator/pom.xml`
- **Dependencies**: domain module only

#### 3.2 GeneratorSpec
- **File**: `generator/src/main/java/com/payment/generator/GeneratorSpec.java`
- **Fields**: `PaymentFormat format, int remittanceCount, int minTransactions, int maxTransactions, Path outputDir`

#### 3.3 PaymentFileGenerator Interface
- **File**: `generator/src/main/java/com/payment/generator/PaymentFileGenerator.java`
- **Method**: `Path generate(GeneratorSpec spec)`

#### 3.4 Pain001Generator
- **File**: `generator/src/main/java/com/payment/generator/pain001/Pain001Generator.java`
- **Writer**: StAX `XMLStreamWriter`
- **Logic**: Write `GrpHdr` once, then `PmtInf` × remittanceCount, each with `CdtTrfTxInf` × random count in [min, max]
- **Data**: Generate realistic IBANs, BICs, amounts using rule-based approach

#### 3.5 Pain008Generator
- **File**: `generator/src/main/java/com/payment/generator/pain008/Pain008Generator.java`
- **Writer**: StAX; same pattern as Pain001 but with `DrctDbtTxInf` + mandate fields

#### 3.6 Mt101Generator
- **File**: `generator/src/main/java/com/payment/generator/mt101/Mt101Generator.java`
- **Writer**: Text line writer; produce `{tag:value}` format with Sequence A + B

#### 3.7 Cfonb160Generator
- **File**: `generator/src/main/java/com/payment/generator/cfonb160/Cfonb160Generator.java`
- **Writer**: Fixed-width line writer; produce Record 03 + Record 06 × transactions + Record 08

---

## Phase 4 — Application Layer (Spring Boot)

#### 4.1 Application Module POM
- **File**: `application/pom.xml`
- **Dependencies**: domain, infrastructure, generator, `spring-boot-starter`, `spring-boot-starter-actuator`, `micrometer-registry-prometheus`

#### 4.2 Spring Boot Main
- **File**: `application/src/main/java/com/payment/application/PaymentParserApplication.java`
- **Action**: `@SpringBootApplication`, `main()` -> `SpringApplication.run()`

#### 4.3 Configuration Properties
- **File**: `application/src/main/java/com/payment/application/config/PaymentParserProperties.java`
- **Binding**: `@ConfigurationProperties(prefix = "payment-parser")`
- **Fields**: Mirror YAML structure from design doc section 8

#### 4.4 ParseAndLoadService
- **File**: `application/src/main/java/com/payment/application/service/ParseAndLoadService.java`
- **Flow**:
  1. Resolve `PaymentParser` by format
  2. Create DuckDB connection + tables (`DuckDbFactory` + `DuckDbTableManager`)
  3. `timer.start()` → `parser.parse(file, allocator, batchConsumer)` → `timer.stop()`
  4. Return `ParseResult` with stats + durations
- **Note**: Infrastructure has no timing awareness

#### 4.5 ExportService
- **File**: `application/src/main/java/com/payment/application/service/ExportService.java`
- **Flow**: Connect DuckDB → `timer.start()` → `DuckDbExporter.export()` → `timer.stop()` → return paths

#### 4.6 GenerateService
- **File**: `application/src/main/java/com/payment/application/service/GenerateService.java`
- **Flow**: Build `GeneratorSpec` from config → resolve `PaymentFileGenerator` → call `generate()` → return path

#### 4.7 RunReporter
- **File**: `application/src/main/java/com/payment/application/reporting/RunReporter.java`
- **Input**: `ParseResult` (stats + durations)
- **Output**: Formatted log block at INFO level
- **Sample output**:
  ```
  === Payment Parser Summary ===
  Format:      PAIN.001
  File:        /data/pain001.xml
  Parse:       1,234 ms
  Load:        567 ms
  Export:      890 ms
  Messages:    1
  Remittances: 5
  Transactions: 12,500
  ==============================
  ```
- **Note**: Pure formatting concern. Zero infrastructure coupling.

#### 4.8 Metrics (Micrometer)
- **Files**:
  - `application/src/main/java/com/payment/application/metrics/ParseMetrics.java` — Timer/Counters for parse, load, export
  - `application/src/main/java/com/payment/application/config/MetricsConfig.java` — `MeterRegistry` customizations
- **Note**: Only enabled when `payment-parser.metrics.enabled=true`

#### 4.9 application.yml
- **File**: `application/src/main/resources/application.yml`
- **Content**: All `payment-parser.*` configuration with sensible defaults

---

## Phase 5 — End-to-End Integration

#### 5.1 CLI Integration
- **File**: `application/src/main/java/com/payment/application/PaymentParserApplication.java`
- **Logic**: `CommandLineRunner` bean that:
  - Reads `payment-parser.input.file` → calls `ParseAndLoadService`
  - Reads `payment-parser.export.output-dir` → calls `ExportService`
  - Reads `payment-parser.generate.format` → calls `GenerateService`
  - Prints `RunReporter` output

#### 5.2 Actuator Config
- **Expose**: `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus`
- **Security**: No auth (local tool)

---

## Phase 6 — Testing

#### 6.1 Domain Tests
- **Location**: `domain/src/test/java/`
- **Tests**: Record construction, nullability, all fields accessible

#### 6.2 Parser Tests
- **Location**: `infrastructure/src/test/java/`
- **Method**: Parse known-good sample files → verify ParseStats counts match
- **One test per format** (use generator-produced files or hand-crafted samples)

#### 6.3 Generator Round-Trip Tests
- **Location**: `generator/src/test/java/`
- **Action**: Generate → parse → compare struct-by-struct with expected values

#### 6.4 DuckDB Persistence Tests
- **Location**: `infrastructure/src/test/java/`
- **Action**: Parse → load → query DuckDB → verify row counts and field values

#### 6.5 Export Tests
- **Location**: `application/src/test/java/`
- **Action**: Generate → parse → load → export → verify Parquet file exists and has rows

#### 6.6 Schema Compliance Test
- **Location**: `infrastructure/src/test/java/`
- **Action**: Reflect domain records → compare with DuckDB `DESCRIBE` output → ensure column names, types, and STRUCT nesting match

---

## Effort Estimate

| Phase | Tasks | Est. Time |
|---|---|---|
| 1. Domain | 6 tasks (POM + 5 source files) | Small |
| 2A. Persistence | 8 tasks (Arrow schema, DuckDB DDL, batch consumer, repo, export) | Large |
| 2B. Parsers | 5 tasks (interface + 4 format parsers) | Largest |
| 3. Generator | 6 tasks (spec + interface + 4 generators) | Medium |
| 4. Application | 9 tasks (Spring Boot, services, reporter, metrics) | Medium |
| 5. Integration | 2 tasks (CLI runner, actuator) | Small |
| 6. Testing | 6 tasks | Medium |

**Total**: ~42 tasks across 7 phases.
