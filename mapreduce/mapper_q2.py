#!/usr/bin/env python3
"""
mapreduce/mapper_q2.py — Mapper for Query 2: Top 20 Requested Resources

Reads PRE-PARSED TSV lines from stdin (8 tab-separated fields).
The shared parser (parser/log_parser.py) has already parsed the raw logs.

Input format (tab-separated):
  host  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes_transferred

Output format (tab-separated):
  resource_path\t1\tbytes_transferred\thost
"""

import sys


def main():
    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 8:
            continue

        host = parts[0]
        resource_path = parts[4]
        bytes_val = parts[7]

        print(f"{resource_path}\t1\t{bytes_val}\t{host}")


if __name__ == "__main__":
    main()
