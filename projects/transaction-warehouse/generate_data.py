"""Create deterministic, synthetic CSV and JSONL transaction batches."""
import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

from pipeline import FIELDS


def generate(destination, count=5000, seed=42):
    if count < 10:
        raise ValueError("count must be at least 10")
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    products = {f"P{i:03}": ["Electronics", "Home", "Office", "Outdoor"][i % 4]
                for i in range(1, 81)}
    rows = []
    for i in range(count):
        product = rng.choice(list(products))
        cents = rng.randint(499, 49999)
        rows.append(dict(transaction_id=f"T{i+1:06}", customer_id=f"C{rng.randint(1, 600):04}",
                         product_id=product, category=products[product],
                         date=(date(2025, 1, 1) + timedelta(days=rng.randrange(90))).isoformat(),
                         region=rng.choice(["North", "South", "East", "West"]),
                         quantity=rng.randint(1, 5), unit_price=f"{cents // 100}.{cents % 100:02}"))
    midpoint = count // 2
    with (destination / "batch_01.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows[:midpoint])
    # Cross-file duplicate plus three invalid input rows intentionally exercise quality rules.
    extra = [rows[0], dict(rows[1], transaction_id="BAD001", customer_id=""),
             dict(rows[2], transaction_id="BAD002", quantity="-1"),
             dict(rows[3], transaction_id="BAD003", unit_price="NaN")]
    with (destination / "batch_02.jsonl").open("w", encoding="utf-8") as file:
        for row in rows[midpoint:] + extra:
            file.write(json.dumps(row) + "\n")
    return count + len(extra)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data/raw"))
    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print(f"Generated {generate(args.output, args.count, args.seed):,} synthetic rows")
