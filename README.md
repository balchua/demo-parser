# Payment Parser

PAIN.001 / PAIN.008 / CFONB 160 parser, DuckDB loader, and test data generator.

## Build

```bash
mvn install -DskipTests
```

## Generate Test Files

Generator is a standalone Spring Boot module.

First install all modules locally (once):

```bash
mvn install -DskipTests
```

Then run with `mvn spring-boot:run -pl generator`:

| Format        | `format` argument |
| ------------- | ----------------- |
| PAIN.001 XML  | `pain001`         |
| PAIN.008 XML  | `pain008`         |
| CFONB 160 TXT | `cfonb160`        |
| MT101 TXT     | `mt101`           |

Arguments: `<format> <remittance-count> <tx-count> [output-dir]`

### 1 msg, 10 remittances, 100 txn each (1 000 total)

```bash
mvn spring-boot:run -pl generator \
  -Dspring-boot.run.arguments="pain001 10 100 ../test-data"
```

### 1 msg, 100 remittances, 100 txn each (10 000 total)

```bash
mvn spring-boot:run -pl generator \
  -Dspring-boot.run.arguments="pain001 100 100 ../test-data"
```

### 1 msg, 1 remittance, 100 000 txn each

```bash
mvn spring-boot:run -pl generator \
  -Dspring-boot.run.arguments="pain001 1 100000 ../test-data"
```

### 1 msg, 1 remittance, 1 000 000 txn each

```bash
mvn spring-boot:run -pl generator \
  -Dspring-boot.run.arguments="pain001 1 1000000 ../test-data"
```

### 1 msg, 1 remittance, 2 000 000 txn each

```bash
mvn spring-boot:run -pl generator \
  -Dspring-boot.run.arguments="pain001 1 2000000 ../test-data"
```

> Swap `pain001` with `pain008` or `cfonb160` for other formats.
> MT101 is excluded from large tests — capped at 10 KB per message.

## Parse & Load into DuckDB

Replace `<file>` with the actual generated filename (e.g. `pain001_20260705111128.xml`).

```bash
mvn spring-boot:run -pl application \
  -Dspring-boot.run.arguments="--payment-parser.input.file=../test-data/<file>"
```

By default data stays in-memory. To persist:

```bash
mvn spring-boot:run -pl application \
  -Dspring-boot.run.arguments="--payment-parser.input.file=../test-data/<file> \
    --payment-parser.duckdb.mode=file"
```

## Export to Parquet

```bash
mvn spring-boot:run -pl application \
  -Dspring-boot.run.arguments="--payment-parser.input.file=../test-data/<file> \
    --payment-parser.export.output-dir=../output"
```

Output: `../output/<timestamp>/message.parquet`, `remittance.parquet`, `transaction.parquet`.