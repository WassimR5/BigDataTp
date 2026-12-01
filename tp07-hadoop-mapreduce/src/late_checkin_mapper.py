#!/usr/bin/env python3
"""
Late Check-in Mapper — TP07 Hadoop MapReduce  (Task 3 — Objective C)

Emits (student_id, department<TAB>event_time) for every check-in event
whose UTC time is strictly after 08:15:00.

Run with -D mapreduce.job.reduces=0 (map-only) or pair with the
identity reducer to pass records through unchanged.

Timestamps in campus_events.csv end with 'Z' (UTC); fromisoformat()
requires the offset to be replaced with '+00:00' for Python < 3.11.
"""
import sys
import csv
from datetime import datetime, time

THRESHOLD = time(8, 15, 0)

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0].strip() == "event_id" or len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() != "check-in":
        continue

    # Parse ISO 8601 UTC timestamp (ends with Z).
    ts = datetime.fromisoformat(event_time.strip().replace("Z", "+00:00"))
    # Compare UTC wall-clock time only (no tzinfo on THRESHOLD).
    if ts.time().replace(tzinfo=None) > THRESHOLD:
        print(f"{student_id.strip()}\t{department.strip()}\t{event_time.strip()}")
