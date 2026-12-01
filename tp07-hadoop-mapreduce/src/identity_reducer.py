#!/usr/bin/env python3
"""
Identity Reducer — TP07 Hadoop MapReduce

Passes every line from stdin to stdout unchanged.
Used with late_checkin_mapper.py when a true map-only job
(-D mapreduce.job.reduces=0) is not available or convenient.
"""
import sys

for line in sys.stdin:
    sys.stdout.write(line)
