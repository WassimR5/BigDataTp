#!/usr/bin/env python3
"""
Campus Analytics Mapper — TP07 Hadoop MapReduce

Objective A  (default): emit (department, 1) for every check-in event.
Objective B  (env var EVENT_TYPE_MODE=1): emit (event_type, 1) for every
             valid data row (all event types counted).

Skips the CSV header row and any rows with the wrong number of columns.
"""
import sys
import csv
import os

# Set EVENT_TYPE_MODE=1 to switch to Objective B behaviour.
event_type_mode = os.environ.get("EVENT_TYPE_MODE", "0") == "1"

reader = csv.reader(sys.stdin)
for row in reader:
    # Skip blank lines and the header.
    if not row or row[0].strip() == "event_id":
        continue
    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row
    event_type = event_type.strip()
    department = department.strip()

    if event_type_mode:
        # Objective B — count all event types.
        if event_type:
            print(f"{event_type}\t1")
    else:
        # Objective A — count check-ins by department.
        if event_type == "check-in":
            print(f"{department}\t1")
