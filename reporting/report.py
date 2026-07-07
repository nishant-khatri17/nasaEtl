"""
reporting/report.py
Reads results from MySQL and displays formatted reports.

Functions:
  show_report(run_id=None)        — display all 3 query results + metadata for a run
  list_runs()                     — display all past runs from run_metadata
  compare_runs(run_id_1, run_id_2) — side-by-side runtime comparison of two runs
"""

import os
import sys
from datetime import datetime

import mysql.connector
from tabulate import tabulate

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config


# ── DB helper ──────────────────────────────────────────────────────────────────

def _get_connection():
    try:
        return mysql.connector.connect(
            host      = config.MYSQL_HOST,
            port      = config.MYSQL_PORT,
            user      = config.MYSQL_USER,
            password  = config.MYSQL_PASSWORD,
            database  = config.MYSQL_DATABASE,
            charset   = "utf8mb4",
            collation = "utf8mb4_unicode_ci",
        )
    except mysql.connector.Error as exc:
        raise RuntimeError(
            f"MySQL connection failed — host={config.MYSQL_HOST}:{config.MYSQL_PORT}\n"
            f"Original error: {exc}"
        ) from exc


def _fetch_all(cursor, sql: str, params=()) -> list:
    cursor.execute(sql, params)
    return cursor.fetchall()


# ── Formatting helpers ─────────────────────────────────────────────────────────

def _fmt_int(n) -> str:
    """Format integer with comma separators."""
    if n is None:
        return "N/A"
    return f"{int(n):,}"


def _fmt_float(f, decimals: int = 3) -> str:
    if f is None:
        return "N/A"
    return f"{float(f):.{decimals}f}"


def _fmt_pct(f) -> str:
    """Format float as percentage: e.g. 0.0518 → '5.18%'."""
    if f is None:
        return "N/A"
    return f"{float(f) * 100:.2f}%"


def _separator(char: str = "═", width: int = 80) -> str:
    return char * width


# ── Reporting functions ────────────────────────────────────────────────────────

def _get_latest_run_id() -> str | None:
    """Return the run_id of the most recent run."""
    conn = cursor = None
    try:
        conn   = _get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "SELECT run_id FROM run_metadata ORDER BY started_at DESC LIMIT 1"
        )
        row = cursor.fetchone()
        return row[0] if row else None
    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def show_report(run_id: str = None) -> None:
    """
    Display the full report for a run.

    Parameters
    ----------
    run_id : str | None
        If None, the most recent run is used.
    """
    if run_id is None:
        run_id = _get_latest_run_id()
        if run_id is None:
            print("No runs found in the database.")
            return
        print(f"(Showing most recent run: {run_id})\n")

    conn = cursor = None
    try:
        conn   = _get_connection()
        cursor = conn.cursor()

        # ── Fetch metadata ────────────────────────────────────────────────────
        cursor.execute(
            "SELECT pipeline, run_id, started_at, runtime_seconds, "
            "query_runtime_seconds, "
            "batch_size, total_records, malformed_count, num_batches, avg_batch_size "
            "FROM run_metadata WHERE run_id = %s",
            (run_id,)
        )
        meta = cursor.fetchone()
        if not meta:
            print(f"No metadata found for run_id '{run_id}'.")
            return

        (pipeline, rid, started_at, runtime, query_runtime,
         batch_size, total_records, malformed_count, num_batches, avg_batch_size) = meta

        # ── Metadata section ─────────────────────────────────────────────────
        print(_separator())
        print("  NASA Log ETL & Analytics Tool — Run Report")
        print(_separator())
        print(f"  Pipeline        : {pipeline.upper()}")
        print(f"  Run ID          : {rid}")
        print(f"  Started At      : {started_at}")
        print(f"  Total Runtime   : {_fmt_float(runtime)} seconds")
        print(f"  Query Runtime   : {_fmt_float(query_runtime)} seconds")
        print(f"  Loading Runtime : {_fmt_float(runtime - query_runtime)} seconds")
        print(f"  Batch Size      : {_fmt_int(batch_size)}")
        print(f"  Total Records   : {_fmt_int(total_records)}")
        print(f"  Malformed       : {_fmt_int(malformed_count)}")
        print(f"  Num Batches     : {_fmt_int(num_batches)}")
        print(f"  Avg Batch Size  : {_fmt_float(avg_batch_size, 1)}")

        # ── Query 1 ───────────────────────────────────────────────────────────
        print(f"\n{_separator('─')}")
        print("  QUERY 1: Daily Traffic Summary")
        print(_separator('─'))
        cursor.execute(
            "SELECT log_date, status_code, "
            "SUM(request_count) AS request_count, "
            "SUM(total_bytes) AS total_bytes "
            "FROM q1_daily_traffic WHERE run_id = %s "
            "GROUP BY log_date, status_code "
            "ORDER BY log_date, status_code",
            (run_id,)
        )
        q1_rows = cursor.fetchall()
        if q1_rows:
            headers = ["log_date", "status_code", "request_count", "total_bytes"]
            table   = [
                (str(r[0]), r[1], _fmt_int(r[2]), _fmt_int(r[3]))
                for r in q1_rows
            ]
            print(tabulate(table, headers=headers, tablefmt="rounded_outline",
                           colalign=("left", "right", "right", "right")))
            print(f"  [{len(q1_rows)} rows]")
        else:
            print("  No Q1 results found.")

        # ── Query 2 ───────────────────────────────────────────────────────────
        print(f"\n{_separator('─')}")
        print("  QUERY 2: Top 20 Requested Resources")
        print(_separator('─'))
        cursor.execute(
            "SELECT resource_path, "
            "SUM(request_count) AS request_count, "
            "SUM(total_bytes) AS total_bytes, "
            "SUM(distinct_host_count) AS distinct_host_count "
            "FROM q2_top_resources WHERE run_id = %s "
            "GROUP BY resource_path "
            "ORDER BY request_count DESC LIMIT 20",
            (run_id,)
        )
        q2_rows = cursor.fetchall()
        if q2_rows:
            headers = ["resource_path", "request_count", "total_bytes", "distinct_hosts"]
            table   = [
                (r[0], _fmt_int(r[1]), _fmt_int(r[2]), _fmt_int(r[3]))
                for r in q2_rows
            ]
            print(tabulate(table, headers=headers, tablefmt="rounded_outline",
                           colalign=("left", "right", "right", "right")))
            print(f"  [{len(q2_rows)} rows]")
        else:
            print("  No Q2 results found.")

        # ── Query 3 ───────────────────────────────────────────────────────────
        print(f"\n{_separator('─')}")
        print("  QUERY 3: Hourly Error Analysis")
        print(_separator('─'))
        cursor.execute(
            "SELECT log_date, log_hour, "
            "SUM(error_request_count) AS error_request_count, "
            "SUM(total_request_count) AS total_request_count, "
            "SUM(error_request_count) / SUM(total_request_count) AS error_rate, "
            "SUM(distinct_error_hosts) AS distinct_error_hosts "
            "FROM q3_hourly_errors WHERE run_id = %s "
            "GROUP BY log_date, log_hour "
            "ORDER BY log_date, log_hour",
            (run_id,)
        )
        q3_rows = cursor.fetchall()
        if q3_rows:
            headers = ["log_date", "hour", "errors", "total",
                       "error_rate", "distinct_err_hosts"]
            table   = [
                (str(r[0]), r[1], _fmt_int(r[2]), _fmt_int(r[3]),
                 _fmt_pct(r[4]), _fmt_int(r[5]))
                for r in q3_rows
            ]
            print(tabulate(table, headers=headers, tablefmt="rounded_outline",
                           colalign=("left", "right", "right", "right", "right", "right")))
            print(f"  [{len(q3_rows)} rows]")
        else:
            print("  No Q3 results found.")

        print(f"\n{_separator()}\n")

    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def list_runs() -> None:
    """Display a summary table of all past runs from run_metadata."""
    conn = cursor = None
    try:
        conn   = _get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "SELECT run_id, pipeline, total_records, malformed_count, "
            "num_batches, batch_size, avg_batch_size, runtime_seconds, "
            "query_runtime_seconds, started_at "
            "FROM run_metadata ORDER BY started_at DESC"
        )
        rows = cursor.fetchall()
        if not rows:
            print("No runs found in the database.")
            return

        headers = ["run_id", "pipeline", "total_records", "malformed",
                   "batches", "batch_size", "avg_batch", "runtime_s",
                   "query_rt_s", "started_at"]
        table = [
            (r[0], r[1], _fmt_int(r[2]), _fmt_int(r[3]),
             r[4], _fmt_int(r[5]), _fmt_float(r[6], 1),
             _fmt_float(r[7], 2), _fmt_float(r[8], 2), str(r[9]))
            for r in rows
        ]
        print(_separator())
        print("  All Recorded Runs")
        print(_separator())
        print(tabulate(table, headers=headers, tablefmt="rounded_outline"))
        print()

    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def compare_runs(run_ids: list[str]) -> None:
    """
    Display a side-by-side runtime and metadata comparison of two or more runs.

    Useful for comparing pipeline performance across different backends.
    """
    if len(run_ids) < 2:
        print("Please provide at least two run IDs to compare.")
        return

    conn = cursor = None
    try:
        conn   = _get_connection()
        cursor = conn.cursor()

        def fetch_meta(rid):
            cursor.execute(
                "SELECT pipeline, total_records, malformed_count, "
                "num_batches, avg_batch_size, runtime_seconds, "
                "query_runtime_seconds, started_at "
                "FROM run_metadata WHERE run_id = %s",
                (rid,)
            )
            return cursor.fetchone()

        metas = []
        for rid in run_ids:
            m = fetch_meta(rid)
            if not m:
                print(f"Run '{rid}' not found.")
                return
            metas.append(m)

        print(_separator())
        print("  Pipeline Comparison")
        print(_separator())

        headers = ["Metric"] + run_ids
        labels  = [
            "Pipeline", "Total Records", "Malformed",
            "Num Batches", "Avg Batch Size",
            "Total Runtime (s)", "Query Runtime (s)",
            "Loading Runtime (s)", "Started At",
        ]
        extractors = [
            lambda m: m[0].upper(),
            lambda m: _fmt_int(m[1]),
            lambda m: _fmt_int(m[2]),
            lambda m: _fmt_int(m[3]),
            lambda m: _fmt_float(m[4], 1),
            lambda m: _fmt_float(m[5], 3),
            lambda m: _fmt_float(m[6], 3),
            lambda m: _fmt_float(m[5] - m[6], 3),
            lambda m: str(m[7]),
        ]

        table = []
        for label, extractor in zip(labels, extractors):
            row = [label] + [extractor(m) for m in metas]
            table.append(tuple(row))

        print(tabulate(table, headers=headers, tablefmt="rounded_outline"))
        print()

    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()

