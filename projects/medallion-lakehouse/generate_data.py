"""Create reproducible synthetic industrial equipment telemetry."""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate(destination, count=2000, seed=27):
    if count < 10:
        raise ValueError("count must be at least 10")
    directory = Path(destination)
    directory.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    start = datetime(2025, 3, 1, tzinfo=timezone.utc)
    events = []
    for i in range(count):
        machine = (i % 12) + 1
        event = {"event_id": f"E{i:07}", "machine_id": f"M{machine:03}",
                 "site": "Plant-A" if machine <= 6 else "Plant-B",
                 "event_ts": (start + timedelta(minutes=i * 15)).isoformat(),
                 "temperature_c": round(rng.uniform(45, 92), 2),
                 "vibration_mm_s": round(rng.uniform(0.1, 8.0), 2),
                 "energy_kwh": round(rng.uniform(0.1, 6.0), 3)}
        events.append(event)
    with (directory / "telemetry_01.jsonl").open("w", encoding="utf-8") as file:
        for e in events[:count // 2]:
            file.write(json.dumps(e) + "\n")
    with (directory / "telemetry_02.jsonl").open("w", encoding="utf-8") as file:
        for e in events[count // 2:] + [events[4], dict(events[5], event_id="BAD01", machine_id=""),
                                        dict(events[6], event_id="BAD02", vibration_mm_s=-2),
                                        dict(events[7], event_id="BAD03", event_ts="not-a-date")]:
            file.write(json.dumps(e) + "\n")
        file.write("{broken json}\n")
    return count + 5


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data/raw"))
    parser.add_argument("--count", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=27)
    args = parser.parse_args()
    print(f"Generated {generate(args.output, args.count, args.seed):,} synthetic event rows")
