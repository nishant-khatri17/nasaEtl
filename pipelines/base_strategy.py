"""
pipelines/base_strategy.py
Abstract base class for all ETL pipeline strategies.

Implements the Strategy Design Pattern:
  - PipelineStrategy is the abstract "Strategy" interface.
  - Concrete subclasses (MapReduceStrategy, PigStrategy, etc.) implement execute().
  - PipelineContext holds a strategy reference and delegates to it.

Shared helpers (logging, malformed tracking, TSV conversion, metadata I/O)
are concrete methods here, eliminating code duplication across pipelines.
"""

import os
import sys
from abc import ABC, abstractmethod
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from parser.log_parser import parse_lines
from db import loader


class PipelineStrategy(ABC):
    """
    Abstract strategy interface for ETL pipelines.

    Subclasses MUST:
      1. Set the class attribute `name` (e.g. "mapreduce", "pig").
      2. Implement `execute(run_id, batch_size, queries, progress_callback)`.

    Subclasses MAY use the shared helpers below to avoid code duplication.
    """

    # ── Must be set by every concrete strategy ────────────────────────────────
    name: str = ""

    # ── Abstract interface ────────────────────────────────────────────────────

    @abstractmethod
    def execute(
        self,
        run_id: str,
        batch_size: int,
        queries: list,
        progress_callback=None,
    ) -> None:
        """
        Execute the full ETL pipeline for the given queries.

        Parameters
        ----------
        run_id            : str   — unique identifier for this run
        batch_size        : int   — number of log records per batch
        queries           : list  — subset of ['q1', 'q2', 'q3']
        progress_callback : callable or None — function(msg: str) for updates
        """
        ...

    # ── Shared concrete helpers ───────────────────────────────────────────────

    def _log(self, msg: str, callback=None) -> None:
        """Print to console and forward to progress callback if provided."""
        print(msg)
        if callback:
            callback(msg)

    def _validate_log_files(self) -> list:
        """
        Verify that all configured log files exist and return their paths.

        Returns
        -------
        list[str]
            Absolute-or-relative paths to the log files.

        Raises
        ------
        FileNotFoundError
            If any log file is missing.
        """
        log_paths = [os.path.join(config.DATA_DIR, f) for f in config.LOG_FILES]
        for p in log_paths:
            if not os.path.isfile(p):
                raise FileNotFoundError(
                    f"Log file not found: {p!r}. "
                    "Place the NASA log files in the data/ directory."
                )
        return log_paths

    def _write_malformed_log(
        self, run_id: str, batch_id: int, count: int
    ) -> None:
        """Append a malformed-record count entry to the per-run log file."""
        os.makedirs(config.LOG_DIR, exist_ok=True)
        with open(
            os.path.join(config.LOG_DIR, f"malformed_{run_id}.log"),
            "a",
            encoding="utf-8",
        ) as fh:
            fh.write(f"batch_id={batch_id}  malformed_count={count}\n")

    def _save_malformed_summary(
        self, run_id: str, batch_id: int, malformed_count: int, batch_total: int
    ) -> None:
        """Insert a per-batch malformed record summary into MySQL."""
        loader.load_malformed_summary(run_id, batch_id, malformed_count, batch_total)

    @staticmethod
    def _records_to_tsv(records: list) -> str:
        """
        Convert parsed record dicts to TSV lines (8 tab-separated fields).

        Used by MapReduce, Pig, and Hive strategies to produce input for
        their respective engines.  MongoDB does not need this.
        """
        lines = []
        for r in records:
            lines.append(
                f"{r['host']}\t{r['log_date']}\t{r['log_hour']}\t"
                f"{r['http_method']}\t{r['resource_path']}\t"
                f"{r['protocol_version']}\t"
                f"{r['status_code']}\t{r['bytes_transferred']}"
            )
        return "\n".join(lines)

    def _save_initial_metadata(
        self, run_id: str, batch_size: int, started_at: datetime
    ) -> None:
        """
        Insert a placeholder run_metadata row with zeroed statistics.

        This must be called BEFORE inserting Q1/Q2/Q3 rows because those
        tables have a FOREIGN KEY on run_id.
        """
        loader.load_metadata(
            run_id=run_id,
            pipeline=self.name,
            batch_size=batch_size,
            total_records=0,
            malformed_count=0,
            num_batches=0,
            avg_batch_size=0.0,
            runtime_seconds=0.0,
            started_at=started_at,
        )

    def _save_final_metadata(
        self,
        run_id: str,
        total_records: int,
        malformed_count: int,
        num_batches: int,
        avg_batch_size: float,
        runtime: float,
        query_runtime: float = 0.0,
    ) -> None:
        """
        Patch the run_metadata row with final statistics after the timer stops.

        Parameters
        ----------
        query_runtime : float
            Time in seconds spent executing queries only (excludes data loading).
        """
        conn = None
        try:
            conn = loader.get_connection()
            cur = conn.cursor()
            cur.execute(
                "UPDATE run_metadata SET total_records=%s, malformed_count=%s, "
                "num_batches=%s, avg_batch_size=%s, runtime_seconds=%s, "
                "query_runtime_seconds=%s "
                "WHERE run_id=%s",
                (
                    total_records,
                    malformed_count,
                    num_batches,
                    avg_batch_size,
                    runtime,
                    query_runtime,
                    run_id,
                ),
            )
            conn.commit()
            cur.close()
        finally:
            if conn and conn.is_connected():
                conn.close()
