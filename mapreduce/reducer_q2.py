#!/usr/bin/env python3
"""
mapreduce/reducer_q2.py — Reducer for Query 2: Top 20 Requested Resources

Reads sorted key-value pairs from stdin.
Groups by resource_path, accumulates:
  - request_count (total requests)
  - total_bytes   (sum of bytes)
  - distinct hosts (via a set — valid per batch because one reducer
    handles all records for one key after the shuffle)

After all keys are processed, emits the TOP 20 by request_count.

Output format (tab-separated):
  resource_path\trequest_count\ttotal_bytes\tdistinct_host_count

Note: The malformed sentinel (__MALFORMED__) is intentionally collected
but excluded from the top-20 output.  The pipeline orchestrator reads
the separate malformed output from Q1's reducer.
"""

import sys
import heapq


def main():
    # Collect ALL resource paths in memory first, then pick top 20.
    # This is correct because a single reducer handles all records for
    # a given resource_path (guaranteed by Hadoop's shuffle/sort).
    aggregated = {}   # resource_path → [request_count, total_bytes, set(hosts)]

    current_resource = None
    request_count    = 0
    total_bytes      = 0
    hosts            = set()

    for line in sys.stdin:
        line = line.rstrip("\n\r")
        parts = line.split("\t")
        if len(parts) != 4:
            continue

        resource, count_str, bytes_str, host = parts

        if resource == "__MALFORMED__":
            # Skip malformed sentinel — handled by Q1 reducer
            continue

        if current_resource is None:
            current_resource = resource

        if resource == current_resource:
            request_count += int(count_str)
            total_bytes   += int(bytes_str)
            hosts.add(host)
        else:
            # Store completed resource
            aggregated[current_resource] = [request_count, total_bytes, len(hosts)]
            current_resource = resource
            request_count    = int(count_str)
            total_bytes      = int(bytes_str)
            hosts            = {host}

    # Store last resource
    if current_resource is not None and current_resource != "__MALFORMED__":
        aggregated[current_resource] = [request_count, total_bytes, len(hosts)]

    # Extract top 20 by request_count (descending)
    top20 = heapq.nlargest(20, aggregated.items(), key=lambda x: x[1][0])

    for resource, (req_cnt, tot_bytes, dist_hosts) in top20:
        print(f"{resource}\t{req_cnt}\t{tot_bytes}\t{dist_hosts}")


if __name__ == "__main__":
    main()
