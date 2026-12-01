#!/usr/bin/env python3
"""
Large Dataset Generator — TP07 Hadoop MapReduce  (Task 4 — Experiment D)

Generates a synthetic campus_events_large.csv with at least 10 000 data
rows.  Run locally, then upload to HDFS:

    python3 src/generate_large_dataset.py --rows 10000 \
        --output data/campus_events_large.csv
    hdfs dfs -put -f data/campus_events_large.csv /user/$USER/tp07/input/

Usage:
    python3 generate_large_dataset.py [--rows N] [--output PATH] [--seed S]
"""
import argparse
import csv
import random
import sys
from datetime import datetime, timedelta, timezone

DEPARTMENTS = ["Computer Science", "Mathematics", "Physics", "Chemistry", "Biology"]
EVENT_TYPES = ["check-in", "check-in", "check-in", "open-course", "library-entry"]

BASE_DATE = datetime(2026, 11, 10, 7, 0, 0, tzinfo=timezone.utc)


def random_timestamp(rng: random.Random) -> str:
    """Return an ISO 8601 UTC timestamp within a 12-hour window."""
    offset_seconds = rng.randint(0, 12 * 3600)
    ts = BASE_DATE + timedelta(seconds=offset_seconds)
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic campus event data.")
    parser.add_argument("--rows", type=int, default=10_000, help="Number of data rows (default: 10000).")
    parser.add_argument("--output", default="data/campus_events_large.csv", help="Output CSV file path.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    args = parser.parse_args()

    rng = random.Random(args.seed)

    try:
        out = open(args.output, "w", newline="", encoding="utf-8")
    except OSError as exc:
        sys.exit(f"Cannot open output file: {exc}")

    with out:
        writer = csv.writer(out)
        writer.writerow(["event_id", "student_id", "event_type", "department", "event_time"])
        for i in range(1, args.rows + 1):
            student_id = f"S{rng.randint(100, 999)}"
            event_type = rng.choice(EVENT_TYPES)
            department = rng.choice(DEPARTMENTS)
            event_time = random_timestamp(rng)
            writer.writerow([i, student_id, event_type, department, event_time])

    print(f"Generated {args.rows:,} rows → {args.output}")


if __name__ == "__main__":
    main()
