#!/usr/bin/env python3
"""
mapreduce/reducer_q3.py — Reducer for Query 3: Hourly Error Analysis

Reads sorted key-value pairs from stdin.
Groups by (log_date, log_hour), computes:
  - error_request_count   : requests with status_code in [400, 599]
  - total_request_count   : ALL requests for that (date, hour)
  - error_rate            : error_request_count / total_request_count
  - distinct_error_hosts  : distinct hosts that made error requests

Output format (tab-separated):
  log_date\tlog_hour\terror_request_count\ttotal_request_count\terror_rate\tdistinct_error_hosts
"""

import sys


def main():
    current_key          = None
    error_request_count  = 0
    total_request_count  = 0
    error_hosts          = set()

    def emit(key, err_cnt, tot_cnt, err_hosts_set):
        if key[0] == "__MALFORMED__":
            return  # skip sentinel
        error_rate = err_cnt / tot_cnt if tot_cnt > 0 else 0.0
        dist_err   = len(err_hosts_set)
        print(f"{key[0]}\t{key[1]}\t{err_cnt}\t{tot_cnt}\t{error_rate:.6f}\t{dist_err}")

    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 5:
            continue

        log_date, log_hour_str, status_str, count_str, host = parts

        if log_date == "__MALFORMED__":
            continue   # malformed records ignored here; Q1 handles count

        try:
            log_hour    = int(log_hour_str)
            status_code = int(status_str)
        except ValueError:
            continue

        key = (log_date, log_hour)

        if current_key is None:
            current_key = key

        if key == current_key:
            total_request_count += 1
            if 400 <= status_code <= 599:
                error_request_count += 1
                error_hosts.add(host)
        else:
            emit(current_key, error_request_count, total_request_count, error_hosts)
            current_key          = key
            total_request_count  = 1
            error_request_count  = 1 if 400 <= status_code <= 599 else 0
            error_hosts          = {host} if 400 <= status_code <= 599 else set()

    if current_key is not None:
        emit(current_key, error_request_count, total_request_count, error_hosts)


if __name__ == "__main__":
    main()
