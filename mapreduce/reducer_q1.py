#!/usr/bin/env python3
"""
mapreduce/reducer_q1.py — Reducer for Query 1: Daily Traffic Summary

Reads sorted key-value pairs from stdin (Hadoop shuffle output).
Groups by (log_date, status_code), accumulates request_count and total_bytes.
Handles the __MALFORMED__ sentinel key produced by mapper_q1.py.

Output format (tab-separated):
  log_date\tstatus_code\trequest_count\ttotal_bytes

Malformed record output:
  __MALFORMED__\t__MALFORMED__\tmalformed_count\t0
"""

import sys


def main():
    current_key     = None
    request_count   = 0
    total_bytes     = 0

    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 4:
            continue

        log_date, status_code, count_str, bytes_str = parts

        key = (log_date, status_code)

        if current_key is None:
            current_key = key

        if key == current_key:
            request_count += int(count_str)
            total_bytes   += int(bytes_str)
        else:
            # emit accumulated result for previous key
            print(f"{current_key[0]}\t{current_key[1]}\t{request_count}\t{total_bytes}")
            current_key   = key
            request_count = int(count_str)
            total_bytes   = int(bytes_str)

    # emit last group
    if current_key is not None:
        print(f"{current_key[0]}\t{current_key[1]}\t{request_count}\t{total_bytes}")


if __name__ == "__main__":
    main()
