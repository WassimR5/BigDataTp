#!/usr/bin/env python3
"""
WordCount Reducer — TP07 Hadoop MapReduce
Reads sorted (word, count) pairs from stdin and emits the total count
for each word.  Relies on Hadoop Shuffle & Sort to deliver all values
for the same key consecutively.
"""
import sys

current_word = None
current_count = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue

    word, value = line.split("\t", 1)
    count = int(value)

    if current_word == word:
        current_count += count
    else:
        if current_word is not None:
            print(f"{current_word}\t{current_count}")
        current_word = word
        current_count = count

if current_word is not None:
    print(f"{current_word}\t{current_count}")
