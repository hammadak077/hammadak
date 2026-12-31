# Incremental Transaction ETL & Dimensional Warehouse

A reproducible, end-to-end data engineering portfolio implementation that ingests multiple transaction file formats, validates data, and creates an analytics-ready dimensional warehouse. The runnable implementation uses Python and SQLite so reviewers can run it without paid cloud services. Optional Spark and Snowflake references show how the same staging/warehouse pattern can be adapted to cloud tools.

**All records are synthetic.** This is a new portfolio implementation, not the original UT Dallas academic project's dataset or performance measurement.

## Architecture

```mermaid
flowchart LR
    A[CSV batches] --> C[Python ingestion]
    B[JSONL batches] --> C
    C --> D[Schema and domain checks]
    D -->|Invalid| Q[Quarantine]
    D -->|Valid| E[Deduplicate]
    E --> F[SQLite star schema]
    F --> G[SQL reporting]
    C --> M[SHA-256 manifest]
    F --> M
```

## Data modeling

| Table | Grain / purpose |
|---|---|
| `fact_transaction` | One row per transaction ID; quantity and revenue in integer cents |
| `dim_customer` | One row per customer |
| `dim_product` | One row per product, with consistent category |
| `dim_date` | One row per calendar date |
| `ingestion_manifest` | One row per unique file hash, with reconciliation counts |
| `rejected_transaction` | Original payload and reason for each invalid record |

## Run it locally

Requires Python 3.10+; the local pipeline has **no third-party dependencies**.

```bash
git clone https://github.com/hammadak077/hammadak.git
cd hammadak/projects/transaction-warehouse
python generate_data.py --count 5000
python pipeline.py
python -m unittest -v
```

The database is created at `build/warehouse.db`. Generate deterministic data with `--seed`, specify a different raw folder using `--input`, or point to a separate database using `--warehouse`.

Use a SQLite client or Python to run `report.sql`:

```bash
python -c "import sqlite3; c=sqlite3.connect('build/warehouse.db'); print(c.execute('SELECT region, COUNT(*), SUM(revenue_cents)/100.0 FROM fact_transaction GROUP BY region').fetchall())"
```

### Verified demo results

Executed locally with a 5,000-transaction seed dataset, including four deliberately added problem rows:

| Metric | Result |
|---|---:|
| Source rows | 5,004 |
| Unique transactions inserted | 5,000 |
| Invalid rows quarantined | 3 |
| Cross-file duplicates skipped | 1 |
| Reconciliation gap | 0 |

Rerunning unchanged files skips them by SHA-256 fingerprint. A later file with new transaction IDs is ingested incrementally. Tests cover idempotency, referential integrity, monetary consistency, and conflicting product categories. A failed file transaction rolls back its writes and manifest entry.

## Technical decisions

- Parse CSV and JSONL with source filename and line number.
- Use primary keys and parameterized SQL for safe, repeatable loads.
- Store currency as integer cents, avoiding floating-point rounding during aggregation.
- Apply file-level transaction boundaries and row savepoints; isolate invalid data in quarantine.
- Index date and product foreign keys for common analytical joins.

## Optional cloud adaptation

- `spark_reference.py`: a PySpark batch staging reference that reads both formats, validates, deduplicates and writes Parquet staging/quarantine directories. It requires PySpark on a suitable runtime. Use dedicated output paths; the script replaces its demo staging outputs.
- `snowflake_reference.sql`: Snowflake dimensional table and merge reference. The validated staging table must be loaded first and validated against existing dimensions before executing merges.
- Neither cloud reference has been executed against a Databricks or Snowflake account. The measured results and test status above apply only to the local implementation.

## Files

| File | Description |
|---|---|
| `generate_data.py` | Repeatable synthetic input generator |
| `pipeline.py` | Incremental loader and warehouse schema |
| `report.sql` | Revenue, reconciliation, and quality queries |
| `test_pipeline.py` | Automated tests |
| `spark_reference.py` | Optional distributed staging example |
| `snowflake_reference.sql` | Optional cloud warehouse merge example |
