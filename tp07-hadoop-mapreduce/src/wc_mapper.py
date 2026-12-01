#!/usr/bin/env python3
"""
WordCount Mapper — TP07 Hadoop MapReduce
Reads lines from stdin, normalises to lowercase, extracts word tokens,
and emits (word, 1) pairs as tab-separated values on stdout.
"""
import sys
import re

for line in sys.stdin:
    # Normalize to lowercase and extract word tokens.
    for word in re.findall(r"[A-Za-z0-9']+", line.lower()):
        print(f"{word}\t1")
