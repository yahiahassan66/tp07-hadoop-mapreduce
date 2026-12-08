#!/usr/bin/env python3
"""Emit check-in records strictly later than 08:15:00 UTC."""
import csv
import sys
from datetime import datetime, time, timezone

threshold = time(8, 15, 0)
for row in csv.reader(sys.stdin):
    if not row or row[0].strip().lstrip("\ufeff") == "event_id":
        continue
    if len(row) != 5:
        continue
    _, student_id, event_type, department, raw_timestamp = row
    if event_type.strip() != "check-in":
        continue
    try:
        timestamp = datetime.fromisoformat(raw_timestamp.strip().replace("Z", "+00:00"))
    except ValueError:
        continue
    if timestamp.tzinfo is None or timestamp.utcoffset() != timezone.utc.utcoffset(timestamp):
        continue
    if timestamp.time().replace(tzinfo=None) > threshold:
        # First field is the Streaming key; the remainder is retained as the value.
        print(f"{student_id.strip()}\t{department.strip()}\t{raw_timestamp.strip()}")
