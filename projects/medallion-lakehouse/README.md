# Industrial Telemetry Medallion Lakehouse

A reproducible lakehouse project that transforms raw industrial equipment telemetry into trustworthy, dashboard-ready insights. It demonstrates Bronze–Silver–Gold design, Parquet storage, validation, deduplication, partitioning, and KPI aggregation with a no-cloud-account local implementation. An optional Microsoft Fabric Spark notebook shows the Delta Lake equivalent.

**All telemetry is synthetic.** This public implementation is inspired by medallion lakehouse coursework; it is not employer data or a reproduction of an original academic dataset.

## Architecture

```mermaid
flowchart LR
    A[Synthetic JSONL telemetry] --> B[Bronze raw payload + lineage]
    B --> C[Quality and type checks]
    C -->|Invalid / duplicate| Q[Quarantine Parquet]
    C -->|Valid| S[Silver partitioned Parquet]
    S --> G[Gold daily machine KPIs]
    S --> D[Gold daily site KPIs]
    D --> P[CSV / BI reporting]
```

## Layer design

| Layer | Data contract |
|---|---|
| Bronze | Raw payload, source filename, content hash and line number; includes malformed records |
| Silver | Unique, typed UTC telemetry; partitioned by year and month |
| Quarantine | Raw payload and rejection reason, retaining lineage |
| Gold | Daily machine-level and site-level counts, alert rate, energy and operating metrics |

## Run locally

Requires Python 3.12 and the pinned Pandas/PyArrow dependencies.

```bash
git clone https://github.com/hammadak077/hammadak.git
cd hammadak/projects/medallion-lakehouse
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
python generate_data.py --count 2000
python pipeline.py
python -m unittest -v
```

The output is a complete snapshot at `build/lakehouse/`. The pipeline refuses to overwrite unrelated output directories, and replaces an earlier generated snapshot after validation.

```
build/lakehouse/
  bronze/telemetry.parquet
  silver/telemetry/year=2025/month=3/...
  gold/daily_machine.parquet
  gold/daily_site.parquet
  gold/daily_site.csv
  quarantine/rejected.parquet
  _medallion_snapshot.json
```

Load the Gold CSV into Power BI or use Python to inspect it:

```python
import pandas as pd
daily = pd.read_parquet("build/lakehouse/gold/daily_site.parquet")
print(daily.sort_values("alert_rate_pct", ascending=False).head())
```

### Verified local results

Executed with 2,000 synthetic telemetry events, plus five deliberately added problem rows.

| Metric | Result |
|---|---:|
| Bronze events retained | 2,005 |
| Silver valid unique events | 2,000 |
| Quality quarantine | 5 |
| Valid-event rate | 99.75% |
| Gold daily machine records | 252 |
| Gold daily site records | 42 |
| Gold total energy (kWh) | 6,292.332 |

The five quarantined events include one duplicate identifier, missing machine ID, invalid vibration, malformed timestamp, and invalid JSON. Tests cover Bronze/Silver/Gold reconciliation, deterministic reruns and protection of unrelated output directories.

## Data quality and KPI definitions

- Require all event attributes; timestamps must carry a timezone.
- Reject malformed JSON, invalid sites, invalid numeric ranges, and duplicate event IDs.
- Convert timestamp to UTC and derive the date/month/year partition.
- Compute the percentage of events meeting illustrative temperature or vibration thresholds. These are analytics examples, not equipment-specific safety or maintenance instructions.
- Reconcile Bronze rows against Silver plus quarantine; reconcile Gold counts and total energy against Silver.

## Microsoft Fabric adaptation

The optional `fabric_notebook.py` contains a Spark/Delta reference suitable for adaptation in a new Fabric Lakehouse.

1. Create a sandbox Lakehouse and attach it to a PySpark notebook.
2. Generate the sample files and upload both JSONL batches to `Files/telemetry/raw/`.
3. Copy the reference code into a notebook cell; call `gold = build_medallion(spark)`.
4. Explore the Delta demo tables and use the Gold daily machine table as the starting point of a Power BI semantic model.

The cloud notebook overwrites the named `demo_telemetry_*` demo tables and **has not been executed in a Fabric workspace**. The verified metrics come from the tested local Parquet version.

## Files

| File | Description |
|---|---|
| `generate_data.py` | Synthetic telemetry generator |
| `pipeline.py` | Tested medallion layers with typed data and data quality |
| `requirements.txt` | Reproducible local dependencies |
| `test_pipeline.py` | Reconciliation and rerun tests |
| `fabric_notebook.py` | Optional Spark/Delta reference |
