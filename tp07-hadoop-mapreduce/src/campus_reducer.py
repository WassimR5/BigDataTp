#!/usr/bin/env python3
"""
Campus Analytics Reducer — TP07 Hadoop MapReduce

Generic sum reducer: reads sorted (key, count) pairs from stdin and
emits the total count per key.  Used for both Objective A (department
check-in counts) and Objective B (event-type counts).

Safe to use as a combiner because integer summation is associative and
commutative.
"""
import sys

current_key = None
total = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue

    key, value = line.split("\t", 1)
    value = int(value)

    if key == current_key:
        total += value
    else:
        if current_key is not None:
            print(f"{current_key}\t{total}")
        current_key = key
        total = value

if current_key is not None:
    print(f"{current_key}\t{total}")
