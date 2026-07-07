#!/usr/bin/env python3
"""
mapreduce/mapper_q1.py — Mapper for Query 1: Daily Traffic Summary

Reads PRE-PARSED TSV lines from stdin (8 tab-separated fields).
The shared parser (parser/log_parser.py) has already parsed the raw logs
in the pipeline orchestration layer — ensuring identical parsing across
all 4 pipelines.

Input format (tab-separated, produced by the pipeline):
  host  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes_transferred

Output format (tab-separated):
  log_date\tstatus_code\t1\tbytes_transferred
"""

import sys


def main():
    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 8:
            continue

        # Fields: host, log_date, log_hour, http_method, resource_path,
        #         protocol_version, status_code, bytes_transferred
        log_date = parts[1]
        status_code = parts[6]
        bytes_val = parts[7]

        print(f"{log_date}\t{status_code}\t1\t{bytes_val}")


if __name__ == "__main__":
    main()
