#!/usr/bin/env python3
"""
mapreduce/mapper_q3.py — Mapper for Query 3: Hourly Error Analysis

Reads PRE-PARSED TSV lines from stdin (8 tab-separated fields).
The shared parser (parser/log_parser.py) has already parsed the raw logs.

Input format (tab-separated):
  host  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes_transferred

Output format (tab-separated):
  log_date\tlog_hour\tstatus_code\t1\thost
"""

import sys


def main():
    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 8:
            continue

        host = parts[0]
        log_date = parts[1]
        log_hour = parts[2]
        status_code = parts[6]

        print(f"{log_date}\t{log_hour}\t{status_code}\t1\t{host}")


if __name__ == "__main__":
    main()
