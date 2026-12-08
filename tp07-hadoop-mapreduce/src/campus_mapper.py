#!/usr/bin/env python3
"""Count valid check-in records by department."""
import csv
import sys

for row in csv.reader(sys.stdin):
    if not row or row[0].strip().lstrip("\ufeff") == "event_id":
        continue
    if len(row) != 5:
        continue
    _, _, event_type, department, _ = row
    if event_type.strip() == "check-in" and department.strip():
        print(f"{department.strip()}\t1")
