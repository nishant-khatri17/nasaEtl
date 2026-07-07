"""
pipelines/pig_strategy.py
Concrete Strategy — Apache Pig (MapReduce mode) ETL pipeline.

Execution mode: MAPREDUCE (-x mapreduce)
  Pig compiles its scripts down to MapReduce jobs and executes them via Hadoop.

Parsing is done by the SHARED parser (parser/log_parser.py) in the
orchestration layer.  Pre-parsed TSV is uploaded to HDFS and Pig scripts
read structured TSV directly via PigStorage.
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


class PigStrategy(PipelineStrategy):
    """Concrete strategy for the Apache Pig pipeline."""

    name = "pig"

    # ── HDFS helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _run_cmd(cmd, context=""):
        try:
            return subprocess.run(cmd, shell=True, check=True, capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f"Command failed ({context}):\n  CMD: {cmd}\n  STDERR: {exc.stderr}") from exc

    def _hdfs_mkdir(self, p):
        self._run_cmd(f"hdfs dfs -mkdir -p {p}", f"mkdir {p}")

    def _hdfs_put(self, local, hdfs):
        subprocess.run(f"hdfs dfs -rm -f {hdfs}", shell=True, capture_output=True, text=True)
        self._run_cmd(f"hdfs dfs -put {local} {hdfs}", f"put {local}")

    def _hdfs_cat(self, glob):
        return self._run_cmd(f"hdfs dfs -cat {glob}", f"cat {glob}").stdout

    @staticmethod
    def _hdfs_rmr(p):
        subprocess.run(f"hdfs dfs -rm -r -f {p}", shell=True, capture_output=True, text=True)

    def _run_pig_script(self, script_path, input_path, output_path, job_label):
        cmd = f"pig -x mapreduce -param INPUT={input_path} -param OUTPUT={output_path} {script_path}"
        self._run_cmd(cmd, job_label)

    # ── Output parsers ────────────────────────────────────────────────────────

    @staticmethod
    def _parse_q1(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 4: continue
            try: rows.append({"log_date": parts[0], "status_code": int(parts[1]), "request_count": int(parts[2]), "total_bytes": int(parts[3])})
            except ValueError: continue
        return sorted(rows, key=lambda r: (r["log_date"], r["status_code"]))

    @staticmethod
    def _parse_q2(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 4: continue
            try: rows.append({"resource_path": parts[0], "request_count": int(parts[1]), "total_bytes": int(parts[2]), "distinct_host_count": int(parts[3])})
            except ValueError: continue
        rows.sort(key=lambda r: r["request_count"], reverse=True)
        return rows[:20]

    @staticmethod
    def _parse_q3(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 6: continue
            try: rows.append({"log_date": parts[0], "log_hour": int(parts[1]), "error_request_count": int(parts[2]), "total_request_count": int(parts[3]), "error_rate": float(parts[4]), "distinct_error_hosts": int(parts[5])})
            except ValueError: continue
        return sorted(rows, key=lambda r: (r["log_date"], r["log_hour"]))

    # ── Strategy execution ────────────────────────────────────────────────────

    def execute(self, run_id, batch_size, queries=None, progress_callback=None):
        """Execute the Pig ETL pipeline."""
        if queries is None: queries = ["q1", "q2", "q3"]
        cb = progress_callback
        self._log(f"\n[Pig] Starting pipeline (MAPREDUCE mode) — run_id={run_id}", cb)
        self._log(f"[Pig] Queries: {', '.join(q.upper() for q in queries)}", cb)

        log_paths = self._validate_log_files()
        pig_q1 = os.path.abspath(os.path.join(config.PIG_SCRIPT_DIR, "q1_daily_traffic.pig"))
        pig_q2 = os.path.abspath(os.path.join(config.PIG_SCRIPT_DIR, "q2_top_resources.pig"))
        pig_q3 = os.path.abspath(os.path.join(config.PIG_SCRIPT_DIR, "q3_hourly_errors.pig"))

        hdfs_pig_dir = f"{config.HDFS_OUTPUT_DIR}pig_{run_id}/"
        self._hdfs_mkdir(hdfs_pig_dir)

        bm, total_malformed, started_at = BatchManager(log_paths, batch_size), 0, datetime.now()
        query_runtime_total = 0.0  # accumulate query-only time
        timer = Timer()
        self._save_initial_metadata(run_id, batch_size, started_at)

        timer.start()
        for batch_id, lines in bm:
            self._log(f"[Pig] Processing batch {batch_id} ({len(lines):,} records)...", cb)
            parsed_records, batch_mal = parse_lines(lines)
            total_malformed += batch_mal

            if not parsed_records:
                self._log(f"[Pig] Batch {batch_id} done. Q1:0 Q2:0 Q3:0 Mal:{batch_mal}", cb)
                if batch_mal:
                    self._write_malformed_log(run_id, batch_id, batch_mal)
                    self._save_malformed_summary(run_id, batch_id, batch_mal, len(lines))
                continue

            tsv_content = self._records_to_tsv(parsed_records)
            with tempfile.NamedTemporaryFile(mode="w", delete=False, encoding="utf-8") as fh:
                fh.write(tsv_content); local_batch = fh.name

            batch_hdfs_in = f"{hdfs_pig_dir}batch_{batch_id}_in"
            self._hdfs_put(local_batch, batch_hdfs_in)
            batch_out_base = f"{hdfs_pig_dir}batch_{batch_id}_out"

            try:
                q1r, q2r, q3r = [], [], []

                # ── Time only query execution (Pig jobs) ──────────────
                q_start = time.perf_counter()

                if "q1" in queries:
                    q1_out = f"{batch_out_base}_q1"; self._hdfs_rmr(q1_out)
                    self._run_pig_script(pig_q1, batch_hdfs_in, q1_out, f"pig_q1_b{batch_id}")
                    q1r = self._parse_q1(self._hdfs_cat(f"{q1_out}/q1/part-*"))
                if "q2" in queries:
                    q2_out = f"{batch_out_base}_q2"; self._hdfs_rmr(q2_out)
                    self._run_pig_script(pig_q2, batch_hdfs_in, q2_out, f"pig_q2_b{batch_id}")
                    q2r = self._parse_q2(self._hdfs_cat(f"{q2_out}/q2/part-*"))
                if "q3" in queries:
                    q3_out = f"{batch_out_base}_q3"; self._hdfs_rmr(q3_out)
                    self._run_pig_script(pig_q3, batch_hdfs_in, q3_out, f"pig_q3_b{batch_id}")
                    q3r = self._parse_q3(self._hdfs_cat(f"{q3_out}/q3/part-*"))

                query_runtime_total += time.perf_counter() - q_start

                ea = datetime.now()
                if q1r: loader.load_q1(run_id, self.name, batch_id, ea, q1r)
                if q2r: loader.load_q2(run_id, self.name, batch_id, ea, q2r)
                if q3r: loader.load_q3(run_id, self.name, batch_id, ea, q3r)
                if batch_mal:
                    self._write_malformed_log(run_id, batch_id, batch_mal)
                    self._save_malformed_summary(run_id, batch_id, batch_mal, len(lines))
                self._log(f"[Pig] Batch {batch_id} done. Q1:{len(q1r)} Q2:{len(q2r)} Q3:{len(q3r)} Mal:{batch_mal}", cb)
            finally:
                if os.path.exists(local_batch): os.unlink(local_batch)
                self._hdfs_rmr(batch_hdfs_in)

        timer.stop()
        self._hdfs_rmr(hdfs_pig_dir)
        self._log(f"\n[Pig] All batches complete. Total: {bm.total_records:,}, Malformed: {total_malformed:,}", cb)
        self._log(f"[Pig] Total Runtime  : {timer.elapsed():.3f} seconds", cb)
        self._log(f"[Pig] Query Runtime  : {query_runtime_total:.3f} seconds", cb)
        self._save_final_metadata(run_id, bm.total_records, total_malformed, bm.num_batches, bm.avg_batch_size, timer.elapsed(), query_runtime=query_runtime_total)
        self._log("[Pig] Metadata saved. Pipeline complete.\n", cb)
