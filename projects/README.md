# Data Engineering Projects

Hands-on, reproducible data engineering examples by Hammad Abdul Karim's portfolio. Each project contains an executable local demonstration, deterministic synthetic data generation, data-quality checks, tests, architecture and cloud adaptation notes.

| Project | Core implementation | Evidence |
|---|---|---|
| [Incremental Transaction ETL & Dimensional Warehouse](transaction-warehouse/) | Python, SQL, SQLite, incremental load | 5,000 valid transactions; 3 invalid and 1 duplicate handled |
| [Industrial Telemetry Medallion Lakehouse](medallion-lakehouse/) | Python, Pandas, PyArrow, Parquet | 2,000 valid events; 99.75% valid-event rate |

Both local implementations passed their three automated tests. Spark, Snowflake and Fabric files are optional reference implementations that require appropriate cloud runtimes; they were not executed in those environments. No real employer or customer records are included.

[Return to the portfolio](https://hammadak077.github.io/hammadak/)
