#!/usr/bin/env python3
"""Pass map records through without aggregation for late-check-in extraction."""
import sys

for line in sys.stdin:
    sys.stdout.write(line)
