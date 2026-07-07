#!/usr/bin/env python3
"""
pig/streaming_parser.py
Streaming parser for NASA HTTP log format — used by Pig STREAM operator.

Reads raw log lines from stdin (one per line).
Writes tab-separated parsed fields to stdout (one record per line).

Output format (9 tab-separated fields):
  host, log_date, log_hour, http_method, resource_path,
  protocol_version, status_code, bytes_transferred, is_malformed

This mirrors parser/log_parser.py exactly (semantic equivalence).
Pig STREAM spawns this as a real Python 3 subprocess, avoiding Jython entirely.
"""

import sys
import re

LOG_PATTERN = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "([^"]*)" (\d{3}) (\S+)$'
)
MONTH_MAP = {
    "Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04",
    "May": "05", "Jun": "06", "Jul": "07", "Aug": "08",
    "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12",
}

MALFORMED = "MALFORMED\t1900-01-01\t0\tUNKNOWN\tUNKNOWN\tUNKNOWN\t0\t0\t1"

for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue

    match = LOG_PATTERN.match(line)
    if not match:
        print(MALFORMED)
        continue

    host       = match.group(1)
    ts         = match.group(2)
    request    = match.group(3)
    status_str = match.group(4)
    bytes_str  = match.group(5)

    # Parse timestamp: "01/Jul/1995:00:00:01 -0400"
    try:
        day   = ts[0:2]
        month = MONTH_MAP.get(ts[3:6])
        year  = ts[7:11]
        hour  = int(ts[12:14])
        if not month:
            raise ValueError("unknown month")
        log_date = f"{year}-{month}-{day}"
    except Exception:
        print(MALFORMED)
        continue

    # Parse request string
    parts    = request.split()
    method   = parts[0] if len(parts) > 0 else "UNKNOWN"
    path     = parts[1] if len(parts) > 1 else "UNKNOWN"
    protocol = parts[2] if len(parts) > 2 else "UNKNOWN"

    # Parse status and bytes
    try:
        status_code = int(status_str)
    except ValueError:
        print(MALFORMED)
        continue

    bytes_val = 0 if bytes_str == "-" else int(bytes_str)

    print(f"{host}\t{log_date}\t{hour}\t{method}\t{path}\t{protocol}\t{status_code}\t{bytes_val}\t0")
