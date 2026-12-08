#!/usr/bin/env python3
"""Count every valid event by event type."""
import csv
import sys

for row in csv.reader(sys.stdin):
    if not row or row[0].strip().lstrip("\ufeff") == "event_id":
        continue
    if len(row) != 5:
        continue
    _, _, event_type, _, _ = row
    event_type = event_type.strip()
    if event_type:
        print(f"{event_type}\t1")
