#!/usr/bin/env python3
"""Emit (word, 1) records for Hadoop Streaming WordCount."""
import re
import sys

TOKEN_RE = re.compile(r"[A-Za-z0-9']+")

for line in sys.stdin:
    for word in TOKEN_RE.findall(line.lower()):
        print(f"{word}\t1")
