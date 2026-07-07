"""
pipelines/hive_strategy.py
Concrete Strategy — Apache Hive ETL pipeline.

Execution mode: Native MapReduce Compatibility
  Uses system-installed or project-local Hadoop and Hive engines.

Parsing is done by the SHARED parser (parser/log_parser.py) in the
orchestration layer.  Pre-parsed TSV is uploaded to HDFS and Hive
reads structured TSV directly via the CREATE TABLE definition.
"""

import os, sys, subprocess, tempfile, time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.timer import Timer
from utils.batch_manager import BatchManager
from parser.log_parser import parse_lines
from db import loader
from .base_strategy import PipelineStrategy

# ── Derive PROJECT_ROOT dynamically ──────────────────────────────────────────
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# ── Resolve JAVA_HOME, HADOOP_HOME, HIVE_HOME from environment variables ─────
# Falls back to project-local directories if env vars are not set.
JAVA_HOME_DIR  = os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-8-openjdk-amd64")
HADOOP_DIR     = os.environ.get("HADOOP_HOME", os.path.join(PROJECT_ROOT, "hadoop-3.3.6"))
_hive_env      = os.environ.get("HIVE_HOME", "")
HIVE_DIR       = _hive_env if _hive_env and os.path.isdir(_hive_env) else (
                     "/opt/hive" if os.path.isdir("/opt/hive") else
                     os.path.join(PROJECT_ROOT, "apache-hive-3.1.3-bin")
                 )


class HiveStrategy(PipelineStrategy):
    """Concrete strategy for the Apache Hive pipeline."""

    name = "hive"

    # ── Environment & execution helpers ───────────────────────────────────────

    @staticmethod
    def _get_env():
        env = os.environ.copy()
        env["JAVA_HOME"]   = JAVA_HOME_DIR
        env["HADOOP_HOME"] = HADOOP_DIR
        env["HIVE_HOME"]   = HIVE_DIR
        env["PATH"] = f"{HADOOP_DIR}/bin:{HADOOP_DIR}/sbin:{HIVE_DIR}/bin:" + env.get("PATH", "")
        return env

    def _run_native(self, command):
        try:
            result = subprocess.run(command, shell=True, check=True, capture_output=True, text=True, env=self._get_env())
            return result.stdout
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f"Native execution failed:\n  CMD: {command}\n  ERR: {exc.stderr}") from exc

    # ── Output parsers ────────────────────────────────────────────────────────

    @staticmethod
    def _parse_q1(stdout):
        rows = []
        for line in stdout.strip().splitlines():
            if not line or "WARN" in line or "SLF4J" in line or "Hive Session" in line: continue
            parts = line.split("\t")
            try: rows.append({"log_date": parts[0], "status_code": int(parts[1]), "request_count": int(parts[2]), "total_bytes": int(float(parts[3] or 0))})
            except Exception: continue
        return rows

    @staticmethod
    def _parse_q2(stdout):
        rows = []
        for line in stdout.strip().splitlines():
            if not line or "WARN" in line or "SLF4J" in line or "Hive Session" in line: continue
            try:
                parts = line.split("\t")
                rows.append({"resource_path": parts[0], "request_count": int(parts[1]), "total_bytes": int(float(parts[2] or 0)), "distinct_host_count": int(parts[3])})
            except Exception: continue
        return rows

    @staticmethod
    def _parse_q3(stdout):
        rows = []
        for line in stdout.strip().splitlines():
            if not line or "WARN" in line or "SLF4J" in line or "Hive Session" in line: continue
            try:
                parts = line.split("\t")
                rows.append({"log_date": parts[0], "log_hour": int(parts[1]), "error_request_count": int(parts[2]),
                    "total_request_count": int(parts[3]), "error_rate": float(parts[4]), "distinct_error_hosts": int(parts[5])})
            except Exception: continue
        return rows

    # ── Strategy execution ────────────────────────────────────────────────────

    def execute(self, run_id, batch_size, queries=None, progress_callback=None):
        """Execute the Hive ETL pipeline."""
        if queries is None: queries = ["q1", "q2", "q3"]
        cb = progress_callback

        self._log(f"\n[Hive] Starting Hive pipeline — run_id={run_id}", cb)
        self._log(f"[Hive] Queries: {', '.join(q.upper() for q in queries)}", cb)
        self._log(f"[Hive] JAVA_HOME  : {JAVA_HOME_DIR}", cb)
        self._log(f"[Hive] HADOOP_HOME: {HADOOP_DIR}", cb)
        self._log(f"[Hive] HIVE_HOME  : {HIVE_DIR}", cb)

        if not os.path.exists(JAVA_HOME_DIR):
            raise RuntimeError(
                f"Java JDK not found at {JAVA_HOME_DIR!r}. "
                "Set the JAVA_HOME environment variable to your Java installation."
            )

        log_paths = self._validate_log_files()
        bm, timer, started_at = BatchManager(log_paths, batch_size), Timer(), datetime.now()
        self._save_initial_metadata(run_id, batch_size, started_at)

        timer.start()

        # ── Pre-parse batches and STREAM to TSV on disk ────────────────
        self._log("[Hive] Parsing raw logs with shared parser (parser/log_parser.py)...", cb)
        total_records, total_batches, total_malformed, total_valid = 0, 0, 0, 0

        # Stream parsed records directly to a temp TSV file to avoid OOM
        tmp = tempfile.NamedTemporaryFile(mode="w", suffix=".tsv", delete=False, encoding="utf-8")
        local_tsv = tmp.name
        try:
            for batch_id, lines in bm:
                total_records += len(lines)
                total_batches += 1
                parsed_records, batch_mal = parse_lines(lines)
                total_malformed += batch_mal
                total_valid += len(parsed_records)
                # Write this batch's records to disk immediately
                for r in parsed_records:
                    tmp.write(
                        f"{r['host']}\t{r['log_date']}\t{r['log_hour']}\t"
                        f"{r['http_method']}\t{r['resource_path']}\t"
                        f"{r['protocol_version']}\t"
                        f"{r['status_code']}\t{r['bytes_transferred']}\n"
                    )
                # Free batch memory immediately
                del parsed_records
                if batch_mal:
                    self._write_malformed_log(run_id, batch_id, batch_mal)
                    self._save_malformed_summary(run_id, batch_id, batch_mal, len(lines))
                if batch_id % 5 == 0 or batch_id == 1:
                    self._log(f"[Hive] Parsed batch {batch_id} ({len(lines):,} lines, {batch_mal} malformed)", cb)
            tmp.close()
        except Exception:
            tmp.close()
            if os.path.exists(local_tsv):
                os.unlink(local_tsv)
            raise

        self._log(f"[Hive] Parsing complete: {total_valid:,} valid, {total_malformed:,} malformed", cb)

        # ── Upload pre-parsed TSV to HDFS ────────────────────────────────
        self._log("[Hive] Uploading TSV to HDFS...", cb)
        try:
            self._run_native("hdfs dfs -mkdir -p /tmp/hive/_resultscache_ || true")
            self._run_native("hdfs dfs -chmod -R 777 /tmp/hive || true")
            self._run_native("hdfs dfs -mkdir -p /nasa/logs/")
            subprocess.run("hdfs dfs -rm -f /nasa/logs/*", shell=True, env=self._get_env(), capture_output=True)
            self._run_native(f"hdfs dfs -put {local_tsv} /nasa/logs/parsed_logs.tsv")
        finally:
            if os.path.exists(local_tsv):
                os.unlink(local_tsv)

        self._log("[Hive] Executing Table Definitions natively...", cb)
        self._run_native(f"hive -f {PROJECT_ROOT}/hive/create_table.hql")

        # ── Run queries (timed separately) ────────────────────────────────
        q1_rows, q2_rows, q3_rows = [], [], []
        q_start = time.perf_counter()
        if "q1" in queries:
            self._log("[Hive] Executing Q1 (Daily Traffic)...", cb)
            q1_rows = self._parse_q1(self._run_native(f"hive -S -f {PROJECT_ROOT}/hive/q1_daily_traffic.hql"))
        if "q2" in queries:
            self._log("[Hive] Executing Q2 (Top Resources)...", cb)
            q2_rows = self._parse_q2(self._run_native(f"hive -S -f {PROJECT_ROOT}/hive/q2_top_resources.hql"))
        if "q3" in queries:
            self._log("[Hive] Executing Q3 (Hourly Errors)...", cb)
            q3_rows = self._parse_q3(self._run_native(f"hive -S -f {PROJECT_ROOT}/hive/q3_hourly_errors.hql"))

        query_runtime = time.perf_counter() - q_start

        executed_at = datetime.now()
        if q1_rows: loader.load_q1(run_id, self.name, 1, executed_at, q1_rows)
        if q2_rows: loader.load_q2(run_id, self.name, 1, executed_at, q2_rows)
        if q3_rows: loader.load_q3(run_id, self.name, 1, executed_at, q3_rows)

        timer.stop()
        avg_batch = total_records / total_batches if total_batches > 0 else 0.0

        self._log(f"\n[Hive] All executions complete. Total: {total_records:,} records.", cb)
        self._log(f"[Hive] Total Runtime  : {timer.elapsed():.3f} seconds", cb)
        self._log(f"[Hive] Query Runtime  : {query_runtime:.3f} seconds", cb)

        self._save_final_metadata(run_id, total_records, total_malformed, total_batches, avg_batch, timer.elapsed(), query_runtime=query_runtime)
        self._log("[Hive] Metadata saved. Pipeline complete.\n", cb)
