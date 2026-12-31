"""Bronze -> Silver -> Gold industrial telemetry lakehouse using local Parquet."""
import argparse
import hashlib
import json
import math
import shutil
import tempfile
from pathlib import Path

import pandas as pd

FIELDS = ["event_id", "machine_id", "site", "event_ts", "temperature_c",
          "vibration_mm_s", "energy_kwh"]
NUMERIC_RANGES = {"temperature_c": (-40, 160), "vibration_mm_s": (0, 50), "energy_kwh": (0, 1000)}


def read_bronze(raw_dir):
    """Retain raw payload and lineage, including malformed JSON."""
    rows = []
    files_seen = set()
    for path in sorted(Path(raw_dir).glob("*.jsonl")):
        fingerprint = hashlib.sha256(path.read_bytes()).hexdigest()
        if fingerprint in files_seen:
            continue
        files_seen.add(fingerprint)
        with path.open(encoding="utf-8") as source:
            for line_number, line in enumerate(source, 1):
                payload = line.rstrip("\n")
                try:
                    record = json.loads(payload)
                    error = "" if isinstance(record, dict) else "non_object_json"
                except json.JSONDecodeError:
                    record, error = {}, "invalid_json"
                row = {field: None for field in FIELDS}
                if not error:
                    # Bronze preserves each raw value as text to avoid mixed Arrow types.
                    row.update({field: str(record[field]) if record.get(field) is not None else None
                                for field in FIELDS})
                rows.append(dict(row, source_file=path.name, source_sha256=fingerprint,
                                 line_number=line_number, raw_payload=payload, parse_error=error))
    if not rows:
        raise ValueError("No telemetry events found")
    return pd.DataFrame(rows)


def clean_silver(bronze):
    """Return typed, deduplicated events plus a complete quality quarantine."""
    silver = bronze.copy()
    reasons = silver["parse_error"].fillna("").copy()
    missing = silver[FIELDS].isna().any(axis=1) | silver[FIELDS].apply(
        lambda col: col.fillna("").str.strip().eq("")).any(axis=1)
    reasons = reasons.mask(reasons.eq("") & missing, "missing_required_field")
    # Enforce explicit timezone: unzoned timestamps are not silently treated as UTC.
    is_zoned = silver["event_ts"].fillna("").str.contains(r"(?:Z|[+-][0-9]{2}:[0-9]{2})$")
    silver["event_ts"] = pd.to_datetime(silver["event_ts"], utc=True, errors="coerce", format="ISO8601")
    reasons = reasons.mask(reasons.eq("") & (~is_zoned | silver["event_ts"].isna()), "invalid_timestamp")
    reasons = reasons.mask(reasons.eq("") & ~silver["site"].isin(["Plant-A", "Plant-B"]), "invalid_site")
    for field, (low, high) in NUMERIC_RANGES.items():
        silver[field] = pd.to_numeric(silver[field], errors="coerce")
        invalid = ~silver[field].between(low, high, inclusive="both")
        reasons = reasons.mask(reasons.eq("") & invalid, f"invalid_{field}")
    # First valid event wins in sorted filename and line-number order.
    valid_idx = reasons[reasons.eq("")].index
    duplicates = silver.loc[valid_idx, "event_id"].duplicated(keep="first")
    reasons.loc[duplicates[duplicates].index] = "duplicate_event_id"
    quarantine = bronze.loc[reasons.ne(""), ["source_file", "line_number", "source_sha256", "event_id", "raw_payload"]].copy()
    quarantine["reason"] = reasons[reasons.ne("")].values
    valid = silver.loc[reasons.eq(""), FIELDS + ["source_file", "line_number"]].copy()
    valid["event_date"] = valid["event_ts"].dt.strftime("%Y-%m-%d")
    valid["year"] = valid["event_ts"].dt.year.astype("int32")
    valid["month"] = valid["event_ts"].dt.month.astype("int32")
    # Illustrative thresholds for telemetry analytics, not machine-specific safety limits.
    valid["alert"] = (valid["temperature_c"] >= 85) | (valid["vibration_mm_s"] >= 6)
    return valid, quarantine


def aggregate_gold(silver):
    """Dashboard-ready daily site and machine KPIs, plus daily site summaries."""
    group = silver.groupby(["event_date", "site", "machine_id"], as_index=False, observed=True)
    machine = group.agg(event_count=("event_id", "size"), avg_temperature_c=("temperature_c", "mean"),
                        max_vibration_mm_s=("vibration_mm_s", "max"), energy_kwh=("energy_kwh", "sum"),
                        alert_count=("alert", "sum"))
    machine["alert_rate_pct"] = (100 * machine["alert_count"] / machine["event_count"]).round(2)
    machine["avg_temperature_c"] = machine["avg_temperature_c"].round(2)
    machine["energy_kwh"] = machine["energy_kwh"].round(3)
    site = silver.groupby(["event_date", "site"], as_index=False, observed=True).agg(
        event_count=("event_id", "size"), active_machines=("machine_id", "nunique"),
        energy_kwh=("energy_kwh", "sum"), alert_count=("alert", "sum"))
    site["alert_rate_pct"] = (100 * site["alert_count"] / site["event_count"]).round(2)
    site["energy_kwh"] = site["energy_kwh"].round(3)
    return machine, site


def run(raw_dir, output):
    """Build a repeatable snapshot. Existing output is replaced only after validation."""
    raw_dir, output = Path(raw_dir), Path(output)
    if output.resolve() == raw_dir.resolve() or output.resolve() in raw_dir.resolve().parents:
        raise ValueError("Output cannot contain the input directory")
    bronze = read_bronze(raw_dir)
    silver, quarantine = clean_silver(bronze)
    if silver.empty:
        raise ValueError("No valid silver events; refusing to publish an empty snapshot")
    machine, site = aggregate_gold(silver)
    if len(bronze) != len(silver) + len(quarantine) or silver["event_id"].duplicated().any():
        raise RuntimeError("Bronze/silver reconciliation failed")
    if int(machine["event_count"].sum()) != len(silver) or int(site["event_count"].sum()) != len(silver):
        raise RuntimeError("Gold row reconciliation failed")
    if not math.isclose(float(machine["energy_kwh"].sum()), float(silver["energy_kwh"].sum()), abs_tol=0.001):
        raise RuntimeError("Gold energy reconciliation failed")
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() and not (output / "_medallion_snapshot.json").is_file():
        raise ValueError("Refusing to overwrite a directory not generated by this pipeline")
    summary = {"bronze_rows": len(bronze), "silver_rows": len(silver), "quarantined_rows": len(quarantine),
               "valid_rate_pct": round(100 * len(silver) / len(bronze), 2),
               "gold_machine_rows": len(machine), "gold_site_rows": len(site),
               "energy_kwh": round(float(silver["energy_kwh"].sum()), 3),
               "quality_reasons": {str(k): int(v) for k, v in quarantine["reason"].value_counts().items()}}
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=".medallion-") as temp:
        stage = Path(temp) / "snapshot"
        for directory in ["bronze", "silver", "gold", "quarantine"]:
            (stage / directory).mkdir(parents=True, exist_ok=True)
        bronze.to_parquet(stage / "bronze" / "telemetry.parquet", index=False)
        silver.to_parquet(stage / "silver" / "telemetry", index=False, partition_cols=["year", "month"])
        machine.to_parquet(stage / "gold" / "daily_machine.parquet", index=False)
        site.to_parquet(stage / "gold" / "daily_site.parquet", index=False)
        site.to_csv(stage / "gold" / "daily_site.csv", index=False)
        quarantine.to_parquet(stage / "quarantine" / "rejected.parquet", index=False)
        (stage / "_medallion_snapshot.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        # Swap via a sibling backup; restore the prior valid snapshot if publication fails.
        backup = Path(temp) / "previous"
        if output.exists():
            output.rename(backup)
        try:
            stage.rename(output)
        except OSError:
            if backup.exists():
                backup.rename(output)
            raise
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw"))
    parser.add_argument("--output", type=Path, default=Path("build/lakehouse"))
    args = parser.parse_args()
    print(json.dumps(run(args.input, args.output), indent=2))
