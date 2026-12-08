#!/usr/bin/env python3
"""Generate reproducible synthetic campus events (10,000 rows by default)."""
import argparse
import csv
from datetime import datetime, timedelta, timezone

DEPARTMENTS = ("Computer Science", "Mathematics", "Physics")
EVENT_TYPES = ("check-in", "check-in", "check-in", "open-course", "library-entry")
BASE = datetime(2026, 11, 10, 7, 0, tzinfo=timezone.utc)

parser = argparse.ArgumentParser()
parser.add_argument("output", help="CSV output path")
parser.add_argument("--rows", type=int, default=10_000, help="number of data rows (default: 10000)")
args = parser.parse_args()
if args.rows < 1:
    parser.error("--rows must be positive")

with open(args.output, "w", newline="", encoding="utf-8") as stream:
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(("event_id", "student_id", "event_type", "department", "event_time"))
    for index in range(args.rows):
        timestamp = BASE + timedelta(seconds=index * 17)
        writer.writerow((
            index + 1,
            f"S{index % 1200 + 1:04d}",
            EVENT_TYPES[index % len(EVENT_TYPES)],
            DEPARTMENTS[index % len(DEPARTMENTS)],
            timestamp.isoformat().replace("+00:00", "Z"),
        ))
