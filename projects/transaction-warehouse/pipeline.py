"""Incremental transaction ingestion into a dimensional SQLite warehouse."""
import argparse
import csv
import hashlib
import json
import logging
import sqlite3
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

SCHEMA = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INTEGER PRIMARY KEY, customer_id TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS dim_product (
    product_key INTEGER PRIMARY KEY, product_id TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, date TEXT NOT NULL UNIQUE,
    year INTEGER NOT NULL, month INTEGER NOT NULL, day INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS fact_transaction (
    transaction_id TEXT PRIMARY KEY, customer_key INTEGER NOT NULL REFERENCES dim_customer,
    product_key INTEGER NOT NULL REFERENCES dim_product,
    date_key INTEGER NOT NULL REFERENCES dim_date,
    region TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity > 0),
    unit_price_cents INTEGER NOT NULL CHECK(unit_price_cents > 0),
    revenue_cents INTEGER NOT NULL CHECK(revenue_cents = quantity * unit_price_cents),
    source_file TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_transaction(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_product ON fact_transaction(product_key);
CREATE TABLE IF NOT EXISTS ingestion_manifest (
    file_hash TEXT PRIMARY KEY, source_file TEXT NOT NULL,
    ingested_at TEXT NOT NULL, input_rows INTEGER NOT NULL,
    loaded_rows INTEGER NOT NULL, rejected_rows INTEGER NOT NULL,
    duplicate_rows INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS rejected_transaction (
    id INTEGER PRIMARY KEY, source_file TEXT NOT NULL, row_number INTEGER NOT NULL,
    reason TEXT NOT NULL, raw_payload TEXT NOT NULL);
"""
FIELDS = ("transaction_id", "customer_id", "product_id", "category", "date",
          "region", "quantity", "unit_price")
REGIONS = {"North", "South", "East", "West"}


def records(path):
    """Yield row numbers, decoded objects and optional parse errors."""
    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8", newline="") as stream:
            for n, row in enumerate(csv.DictReader(stream), start=2):
                yield n, row, None
    elif path.suffix.lower() == ".jsonl":
        with path.open(encoding="utf-8") as stream:
            for n, line in enumerate(stream, start=1):
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict):
                        raise ValueError("JSON row must be an object")
                    yield n, row, None
                except (json.JSONDecodeError, ValueError):
                    yield n, {"raw": line.rstrip()}, "invalid_json"
    else:
        raise ValueError(f"Unsupported file format: {path.suffix}")


def normalize(row):
    """Validate raw values and convert currency to exact integer cents."""
    if any(row.get(k) is None or str(row[k]).strip() == "" for k in FIELDS):
        raise ValueError("missing_required_field")
    result = {k: str(row[k]).strip() for k in FIELDS}
    try:
        d = date.fromisoformat(result["date"])
        quantity = int(result["quantity"])
        price = Decimal(result["unit_price"])
        cents = price * 100
        if not price.is_finite() or cents != cents.to_integral_value():
            raise ValueError
        if not 1 <= quantity <= 10_000 or not 1 <= cents <= 100_000_000:
            raise ValueError
    except (ValueError, InvalidOperation, OverflowError):
        raise ValueError("invalid_date_quantity_or_price") from None
    result["region"] = result["region"].title()
    if result["region"] not in REGIONS:
        raise ValueError("invalid_region")
    result.update(date=d, quantity=quantity, unit_price_cents=int(cents))
    return result


def dim_key(conn, table, key, natural_key, value, extra=None):
    # Table and column names are internal constants, not user inputs.
    if extra:
        conn.execute(f"INSERT OR IGNORE INTO {table} ({natural_key}, category) VALUES (?, ?)",
                     (value, extra))
    else:
        conn.execute(f"INSERT OR IGNORE INTO {table} ({natural_key}) VALUES (?)", (value,))
    return conn.execute(f"SELECT {key} FROM {table} WHERE {natural_key} = ?", (value,)).fetchone()[0]


def load_fact(conn, row, source):
    if conn.execute("SELECT 1 FROM fact_transaction WHERE transaction_id = ?",
                    (row["transaction_id"],)).fetchone():
        return False
    customer = dim_key(conn, "dim_customer", "customer_key", "customer_id", row["customer_id"])
    # Product category is a stable type-1 attribute in this example. Reject conflicts.
    existing = conn.execute("SELECT category FROM dim_product WHERE product_id = ?",
                            (row["product_id"],)).fetchone()
    if existing and existing[0] != row["category"]:
        raise ValueError("product_category_conflict")
    product = dim_key(conn, "dim_product", "product_key", "product_id", row["product_id"], row["category"])
    d = row["date"]
    date_key = int(d.strftime("%Y%m%d"))
    conn.execute("INSERT OR IGNORE INTO dim_date VALUES (?, ?, ?, ?, ?)",
                 (date_key, d.isoformat(), d.year, d.month, d.day))
    conn.execute("""INSERT INTO fact_transaction VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                 (row["transaction_id"], customer, product, date_key, row["region"],
                  row["quantity"], row["unit_price_cents"],
                  row["quantity"] * row["unit_price_cents"], source))
    return True


def ingest_file(conn, path):
    checksum = hashlib.sha256(path.read_bytes()).hexdigest()
    if conn.execute("SELECT 1 FROM ingestion_manifest WHERE file_hash = ?", (checksum,)).fetchone():
        logging.info("Skipping unchanged file %s", path.name)
        return {"files_skipped": 1, "input": 0, "loaded": 0, "rejected": 0, "duplicates": 0}
    counts = {"files_skipped": 0, "input": 0, "loaded": 0, "rejected": 0, "duplicates": 0}
    # One transaction per source file. File manifest is committed only if the load succeeds.
    with conn:
        for number, raw, parse_error in records(path):
            counts["input"] += 1
            conn.execute("SAVEPOINT transaction_row")
            try:
                if parse_error:
                    raise ValueError(parse_error)
                loaded = load_fact(conn, normalize(raw), path.name)
            except ValueError as error:
                conn.execute("ROLLBACK TO transaction_row")
                conn.execute("RELEASE transaction_row")
                conn.execute("INSERT INTO rejected_transaction(source_file, row_number, reason, raw_payload) VALUES (?,?,?,?)",
                             (path.name, number, str(error), json.dumps(raw, default=str)))
                counts["rejected"] += 1
            else:
                conn.execute("RELEASE transaction_row")
                counts["loaded" if loaded else "duplicates"] += 1
        conn.execute("INSERT INTO ingestion_manifest VALUES (?,?,?,?,?,?,?)",
                     (checksum, path.name, datetime.now(timezone.utc).isoformat(),
                      counts["input"], counts["loaded"], counts["rejected"], counts["duplicates"]))
    logging.info("Loaded %s: %s", path.name, counts)
    return counts


def run(input_dir, warehouse):
    input_dir, warehouse = Path(input_dir), Path(warehouse)
    files = sorted(p for p in input_dir.iterdir() if p.is_file() and p.suffix.lower() in {".csv", ".jsonl"})
    if not files:
        raise ValueError(f"No CSV or JSONL files found in {input_dir}")
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    totals = {"files_skipped": 0, "input": 0, "loaded": 0, "rejected": 0, "duplicates": 0}
    conn = sqlite3.connect(warehouse)
    try:
        conn.executescript(SCHEMA)
        for path in files:
            # Explicit BEGIN ensures a SAVEPOINT cannot become an outer transaction.
            conn.execute("BEGIN")
            result = ingest_file(conn, path)
            if result["files_skipped"]:
                conn.rollback()
            for key in totals:
                totals[key] += result[key]
        totals["warehouse_rows"] = conn.execute("SELECT COUNT(*) FROM fact_transaction").fetchone()[0]
        totals["warehouse_revenue_cents"] = conn.execute("SELECT COALESCE(SUM(revenue_cents),0) FROM fact_transaction").fetchone()[0]
        if conn.execute("PRAGMA foreign_key_check").fetchone():
            raise RuntimeError("Foreign-key validation failed")
        return totals
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw"))
    parser.add_argument("--warehouse", type=Path, default=Path("build/warehouse.db"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    print(json.dumps(run(args.input, args.warehouse), indent=2))


if __name__ == "__main__":
    main()
