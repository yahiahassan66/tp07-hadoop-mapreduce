#!/usr/bin/env python3
"""Sum sorted counts for one department or event type."""
import sys

current_key = None
total = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    key, raw_value = line.split("\t", 1)
    value = int(raw_value)
    if key == current_key:
        total += value
    else:
        if current_key is not None:
            print(f"{current_key}\t{total}")
        current_key = key
        total = value

if current_key is not None:
    print(f"{current_key}\t{total}")
