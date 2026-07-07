"""
db/loader.py
MySQL data loader for the NASA ETL multi-pipeline tool.

All result rows and run metadata are written here.
Uses mysql-connector-python with executemany() for bulk inserts.
Every function properly closes connections in finally blocks and
rolls back on any failure.
"""

import os
import sys
from datetime import datetime
from typing import Any

import mysql.connector
from mysql.connector import Error as MySQLError

# ── add project root to path so config is importable ──────────────────────────
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config


# ── Connection ─────────────────────────────────────────────────────────────────

def get_connection():
    """
    Return a MySQL connection using credentials from config.py.

    Raises
    ------
    RuntimeError
        If the connection cannot be established.
    """
    try:
        conn = mysql.connector.connect(
            host     = config.MYSQL_HOST,
            port     = config.MYSQL_PORT,
            user     = config.MYSQL_USER,
            password = config.MYSQL_PASSWORD,
            database = config.MYSQL_DATABASE,
            charset  = "utf8mb4",
            collation= "utf8mb4_unicode_ci",
            autocommit = False,
        )
        return conn
    except MySQLError as exc:
        raise RuntimeError(
            f"MySQL connection failed — host={config.MYSQL_HOST}:{config.MYSQL_PORT} "
            f"user={config.MYSQL_USER} db={config.MYSQL_DATABASE}\n"
            f"Original error: {exc}"
        ) from exc


def init_schema() -> None:
    """
    Execute db/schema.sql to create all tables if they do not already exist.
    This is called once at startup, before the timer starts, and is
    therefore NOT included in the runtime measurement.
    """
    schema_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "schema.sql"
    )
    if not os.path.isfile(schema_path):
        raise FileNotFoundError(f"Schema file not found: {schema_path}")

    with open(schema_path, "r", encoding="utf-8") as fh:
        sql_content = fh.read()

    # Split on statement boundaries; skip blank/comment-only segments
    statements = [s.strip() for s in sql_content.split(";") if s.strip()]

    conn = None
    cursor = None
    try:
        # Connect WITHOUT specifying database first so we can CREATE DATABASE
        conn = mysql.connector.connect(
            host     = config.MYSQL_HOST,
            port     = config.MYSQL_PORT,
            user     = config.MYSQL_USER,
            password = config.MYSQL_PASSWORD,
            charset  = "utf8mb4",
            autocommit = True,
        )
        cursor = conn.cursor()
        for stmt in statements:
            if stmt:
                cursor.execute(stmt)

        # Safely add query_runtime_seconds for databases created before
        # this column existed (error 1060 = duplicate column is harmless)
        try:
            cursor.execute(
                "ALTER TABLE run_metadata "
                "ADD COLUMN query_runtime_seconds FLOAT NOT NULL DEFAULT 0 "
                "AFTER runtime_seconds"
            )
        except MySQLError as e:
            if e.errno != 1060:   # 1060 = Duplicate column name
                raise
    except MySQLError as exc:
        raise RuntimeError(f"Schema initialisation failed: {exc}") from exc
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


# ── Bulk loaders ───────────────────────────────────────────────────────────────

def load_q1(
    run_id: str,
    pipeline: str,
    batch_id: int,
    executed_at: datetime,
    rows: list,
) -> None:
    """
    Bulk-insert Q1 (Daily Traffic Summary) rows into q1_daily_traffic.

    Parameters
    ----------
    run_id      : str
    pipeline    : str
    batch_id    : int
    executed_at : datetime
    rows        : list[dict] with keys:
                  log_date, status_code, request_count, total_bytes
    """
    if not rows:
        return

    sql = """
        INSERT INTO q1_daily_traffic
            (run_id, pipeline, batch_id, executed_at,
             log_date, status_code, request_count, total_bytes)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = [
        (
            run_id, pipeline, batch_id, executed_at,
            r["log_date"], r["status_code"],
            r["request_count"], r["total_bytes"],
        )
        for r in rows
    ]
    _bulk_insert(sql, params, "q1_daily_traffic")


def load_q2(
    run_id: str,
    pipeline: str,
    batch_id: int,
    executed_at: datetime,
    rows: list,
) -> None:
    """
    Bulk-insert Q2 (Top 20 Resources) rows into q2_top_resources.

    Parameters
    ----------
    rows : list[dict] with keys:
           resource_path, request_count, total_bytes, distinct_host_count
    """
    if not rows:
        return

    sql = """
        INSERT INTO q2_top_resources
            (run_id, pipeline, batch_id, executed_at,
             resource_path, request_count, total_bytes, distinct_host_count)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = [
        (
            run_id, pipeline, batch_id, executed_at,
            r["resource_path"], r["request_count"],
            r["total_bytes"], r["distinct_host_count"],
        )
        for r in rows
    ]
    _bulk_insert(sql, params, "q2_top_resources")


def load_q3(
    run_id: str,
    pipeline: str,
    batch_id: int,
    executed_at: datetime,
    rows: list,
) -> None:
    """
    Bulk-insert Q3 (Hourly Error Analysis) rows into q3_hourly_errors.

    Parameters
    ----------
    rows : list[dict] with keys:
           log_date, log_hour, error_request_count, total_request_count,
           error_rate, distinct_error_hosts
    """
    if not rows:
        return

    sql = """
        INSERT INTO q3_hourly_errors
            (run_id, pipeline, batch_id, executed_at,
             log_date, log_hour,
             error_request_count, total_request_count,
             error_rate, distinct_error_hosts)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = [
        (
            run_id, pipeline, batch_id, executed_at,
            r["log_date"], r["log_hour"],
            r["error_request_count"], r["total_request_count"],
            r["error_rate"], r["distinct_error_hosts"],
        )
        for r in rows
    ]
    _bulk_insert(sql, params, "q3_hourly_errors")


def load_metadata(
    run_id: str,
    pipeline: str,
    batch_size: int,
    total_records: int,
    malformed_count: int,
    num_batches: int,
    avg_batch_size: float,
    runtime_seconds: float,
    started_at: datetime,
    query_runtime_seconds: float = 0.0,
) -> None:
    """
    Insert a single row into run_metadata.

    IMPORTANT — call this BEFORE load_q1/q2/q3 because those tables have
    a FOREIGN KEY on run_id that references run_metadata.  Pass
    runtime_seconds=0.0 as a placeholder if the timer hasn't stopped yet,
    then call update_runtime() once the actual elapsed time is known.
    """
    sql = """
        INSERT INTO run_metadata
            (run_id, pipeline, batch_size, total_records,
             malformed_count, num_batches, avg_batch_size,
             runtime_seconds, query_runtime_seconds, started_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = [(
        run_id, pipeline, batch_size, total_records,
        malformed_count, num_batches, avg_batch_size,
        runtime_seconds, query_runtime_seconds, started_at,
    )]
    _bulk_insert(sql, params, "run_metadata")


def update_runtime(run_id: str, runtime_seconds: float, query_runtime_seconds: float = 0.0) -> None:
    """
    Patch the runtime_seconds and query_runtime_seconds columns for an
    existing run_metadata row.

    Call this after timer.stop() to record the actual elapsed time.
    """
    conn = None
    cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE run_metadata SET runtime_seconds = %s, "
            "query_runtime_seconds = %s WHERE run_id = %s",
            (runtime_seconds, query_runtime_seconds, run_id)
        )
        conn.commit()
    except MySQLError as exc:
        if conn:
            conn.rollback()
        raise RuntimeError(
            f"Update runtime for run_id '{run_id}' failed: {exc}"
        ) from exc
    finally:
        if cursor:
            cursor.close()
        if conn and conn.is_connected():
            conn.close()


# ── Internal helper ────────────────────────────────────────────────────────────

def _bulk_insert(sql: str, params: list, table_name: str) -> None:
    """
    Execute a bulk INSERT with rollback on failure.

    Parameters
    ----------
    sql        : parameterised INSERT statement
    params     : list of value tuples
    table_name : used only for error messages
    """
    conn = None
    cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor()
        cursor.executemany(sql, params)
        conn.commit()
    except MySQLError as exc:
        if conn:
            conn.rollback()
        raise RuntimeError(
            f"Bulk insert into '{table_name}' failed: {exc}"
        ) from exc
    finally:
        if cursor:
            cursor.close()
        if conn and conn.is_connected():
            conn.close()


# ── Malformed record summary ──────────────────────────────────────────────────

def load_malformed_summary(
    run_id: str,
    batch_id: int,
    malformed_count: int,
    batch_total: int,
) -> None:
    """
    Insert a per-batch malformed record summary row.

    Parameters
    ----------
    run_id          : str  — current run identifier
    batch_id        : int  — batch number (starting from 1)
    malformed_count : int  — number of unparseable lines in this batch
    batch_total     : int  — total lines in this batch (before parsing)
    """
    if malformed_count <= 0:
        return

    sql = """
        INSERT INTO malformed_record_summary
            (run_id, batch_id, malformed_count, batch_total)
        VALUES (%s, %s, %s, %s)
    """
    params = [(run_id, batch_id, malformed_count, batch_total)]
    _bulk_insert(sql, params, "malformed_record_summary")


# ── Experiment helpers ─────────────────────────────────────────────────────────

def load_experiment(
    experiment_id: str,
    pipeline: str,
    query: str,
    batch_size: int,
    run_id: str,
    runtime_seconds: float,
    total_records: int,
    num_batches: int,
    created_at: datetime,
) -> None:
    """Insert one row into batch_experiments."""
    sql = """
        INSERT INTO batch_experiments
            (experiment_id, pipeline, query, batch_size,
             run_id, runtime_seconds, total_records, num_batches, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = [(
        experiment_id, pipeline, query, batch_size,
        run_id, runtime_seconds, total_records, num_batches, created_at,
    )]
    _bulk_insert(sql, params, "batch_experiments")


# ── Fetch helpers (used by Flask API) ──────────────────────────────────────────

def fetch_all_runs() -> list:
    """Return all runs from run_metadata, newest first."""
    conn = cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute(
            "SELECT run_id, pipeline, total_records, malformed_count, "
            "num_batches, batch_size, avg_batch_size, runtime_seconds, started_at "
            "FROM run_metadata ORDER BY started_at DESC"
        )
        rows = cursor.fetchall()
        # Convert datetime objects to strings for JSON serialisation
        for r in rows:
            if r.get("started_at"):
                r["started_at"] = str(r["started_at"])
        return rows
    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def fetch_run_results(run_id: str) -> dict:
    """Fetch metadata + Q1/Q2/Q3 results for a single run."""
    conn = cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor(dictionary=True)

        # Metadata
        cursor.execute(
            "SELECT * FROM run_metadata WHERE run_id = %s", (run_id,)
        )
        meta = cursor.fetchone()
        if not meta:
            return {"error": f"Run '{run_id}' not found"}
        if meta.get("started_at"):
            meta["started_at"] = str(meta["started_at"])

        # Q1
        cursor.execute(
            "SELECT log_date, status_code, "
            "SUM(request_count) AS request_count, "
            "SUM(total_bytes) AS total_bytes "
            "FROM q1_daily_traffic WHERE run_id = %s "
            "GROUP BY log_date, status_code "
            "ORDER BY log_date, status_code", (run_id,)
        )
        q1 = cursor.fetchall()
        for r in q1:
            if r.get("log_date"):
                r["log_date"] = str(r["log_date"])

        # Q2
        cursor.execute(
            "SELECT resource_path, "
            "SUM(request_count) AS request_count, "
            "SUM(total_bytes) AS total_bytes, "
            "SUM(distinct_host_count) AS distinct_host_count "
            "FROM q2_top_resources WHERE run_id = %s "
            "GROUP BY resource_path "
            "ORDER BY request_count DESC LIMIT 20", (run_id,)
        )
        q2 = cursor.fetchall()

        # Q3
        cursor.execute(
            "SELECT log_date, log_hour, "
            "SUM(error_request_count) AS error_request_count, "
            "SUM(total_request_count) AS total_request_count, "
            "SUM(error_request_count) / SUM(total_request_count) AS error_rate, "
            "SUM(distinct_error_hosts) AS distinct_error_hosts "
            "FROM q3_hourly_errors WHERE run_id = %s "
            "GROUP BY log_date, log_hour "
            "ORDER BY log_date, log_hour", (run_id,)
        )
        q3 = cursor.fetchall()
        for r in q3:
            if r.get("log_date"):
                r["log_date"] = str(r["log_date"])

        return {"metadata": meta, "q1": q1, "q2": q2, "q3": q3}
    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def fetch_experiments() -> list:
    """Return all distinct experiment IDs with summary info."""
    conn = cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute(
            "SELECT experiment_id, pipeline, query, "
            "COUNT(*) AS num_sizes, MIN(created_at) AS started_at "
            "FROM batch_experiments "
            "GROUP BY experiment_id, pipeline, query "
            "ORDER BY started_at DESC"
        )
        rows = cursor.fetchall()
        for r in rows:
            if r.get("started_at"):
                r["started_at"] = str(r["started_at"])
        return rows
    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()


def fetch_experiment_results(experiment_id: str) -> list:
    """Return all rows for a given experiment, ordered by batch_size."""
    conn = cursor = None
    try:
        conn   = get_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute(
            "SELECT * FROM batch_experiments "
            "WHERE experiment_id = %s ORDER BY batch_size",
            (experiment_id,)
        )
        rows = cursor.fetchall()
        for r in rows:
            if r.get("created_at"):
                r["created_at"] = str(r["created_at"])
        return rows
    finally:
        if cursor: cursor.close()
        if conn and conn.is_connected(): conn.close()
