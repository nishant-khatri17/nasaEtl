"""
pipelines/mapreduce_strategy.py
Concrete Strategy — Hadoop MapReduce (Streaming) ETL pipeline.

Workflow per batch:
  1. Parse raw lines using the SHARED parser (parser/log_parser.py)
  2. Write pre-parsed TSV to a local temp file
  3. Upload pre-parsed TSV to HDFS
  4. Run Hadoop Streaming jobs for selected queries
  5. Read output from HDFS
  6. Parse output into result dicts
  7. Bulk-insert results into MySQL via db/loader.py
  8. Clean up HDFS temp files
"""

import os
import sys
import subprocess
import tempfile
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.timer import Timer
from utils.batch_manager import BatchManager
from parser.log_parser import parse_lines
from db import loader

from .base_strategy import PipelineStrategy


class MapReduceStrategy(PipelineStrategy):
    """Concrete strategy for the Hadoop MapReduce Streaming pipeline."""

    name = "mapreduce"

    # ── HDFS helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _run_cmd(cmd, context=""):
        try:
            return subprocess.run(
                cmd, shell=True, check=True, capture_output=True, text=True
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"Command failed ({context}):\n  CMD: {cmd}\n  STDERR: {exc.stderr}"
            ) from exc

    def _hdfs_mkdir(self, p):
        self._run_cmd(f"hdfs dfs -mkdir -p {p}", f"mkdir {p}")

    def _hdfs_put(self, local, hdfs):
        subprocess.run(
            f"hdfs dfs -rm -f {hdfs}",
            shell=True, capture_output=True, text=True,
        )
        self._run_cmd(f"hdfs dfs -put {local} {hdfs}", f"put {local}")

    def _hdfs_cat(self, glob):
        return self._run_cmd(f"hdfs dfs -cat {glob}", f"cat {glob}").stdout

    @staticmethod
    def _hdfs_rmr(p):
        subprocess.run(
            f"hdfs dfs -rm -r -f {p}",
            shell=True, capture_output=True, text=True,
        )

    def _run_streaming_job(self, jar, mapper, reducer, inp, out, name):
        m = os.path.abspath(mapper)
        r = os.path.abspath(reducer)
        cmd = (
            f"hadoop jar {jar} -files {m},{r} "
            f"-mapper 'python3 {os.path.basename(mapper)}' "
            f"-reducer 'python3 {os.path.basename(reducer)}' "
            f"-input {inp} -output {out} "
            f"-jobconf mapreduce.job.name={name}"
        )
        self._run_cmd(cmd, name)

    # ── Output parsers ────────────────────────────────────────────────────────

    @staticmethod
    def _parse_q1_output(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 4:
                continue
            ld, ss, cs, bs = parts
            try:
                rows.append({
                    "log_date": ld, "status_code": int(ss),
                    "request_count": int(cs), "total_bytes": int(bs),
                })
            except ValueError:
                continue
        return rows

    @staticmethod
    def _parse_q2_output(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 4:
                continue
            res, cs, bs, ds = parts
            try:
                rows.append({
                    "resource_path": res, "request_count": int(cs),
                    "total_bytes": int(bs), "distinct_host_count": int(ds),
                })
            except ValueError:
                continue
        return rows[:20]

    @staticmethod
    def _parse_q3_output(text):
        rows = []
        for line in text.splitlines():
            parts = line.strip().split("\t")
            if len(parts) != 6:
                continue
            ld, hr, er, to, ra, di = parts
            try:
                rows.append({
                    "log_date": ld, "log_hour": int(hr),
                    "error_request_count": int(er),
                    "total_request_count": int(to),
                    "error_rate": float(ra),
                    "distinct_error_hosts": int(di),
                })
            except ValueError:
                continue
        return rows

    # ── Strategy execution ────────────────────────────────────────────────────

    def execute(self, run_id, batch_size, queries=None, progress_callback=None):
        """Execute the MapReduce ETL pipeline."""
        if queries is None:
            queries = ["q1", "q2", "q3"]
        cb = progress_callback

        self._log(
            f"\n[MapReduce] Starting pipeline — run_id={run_id}", cb
        )
        self._log(
            f"[MapReduce] Queries: {', '.join(q.upper() for q in queries)}", cb
        )

        log_paths = self._validate_log_files()

        try:
            streaming_jar = config.get_hadoop_streaming_jar()
        except FileNotFoundError as exc:
            raise RuntimeError(str(exc)) from exc

        mq1 = os.path.abspath("mapreduce/mapper_q1.py")
        rq1 = os.path.abspath("mapreduce/reducer_q1.py")
        mq2 = os.path.abspath("mapreduce/mapper_q2.py")
        rq2 = os.path.abspath("mapreduce/reducer_q2.py")
        mq3 = os.path.abspath("mapreduce/mapper_q3.py")
        rq3 = os.path.abspath("mapreduce/reducer_q3.py")

        self._hdfs_mkdir(config.HDFS_INPUT_DIR)
        self._hdfs_mkdir(config.HDFS_OUTPUT_DIR)

        bm = BatchManager(log_paths, batch_size)
        total_malformed = 0
        query_runtime_total = 0.0  # accumulate query-only time
        started_at = datetime.now()
        timer = Timer()

        self._save_initial_metadata(run_id, batch_size, started_at)

        timer.start()
        for batch_id, lines in bm:
            self._log(
                f"[MapReduce] Processing batch {batch_id} "
                f"({len(lines):,} records)...",
                cb,
            )

            # ── Pre-parse using the SHARED parser ─────────────────────────
            parsed_records, batch_mal = parse_lines(lines)
            total_malformed += batch_mal

            if not parsed_records:
                self._log(
                    f"[MapReduce] Batch {batch_id} done. "
                    f"Q1:0 Q2:0 Q3:0 Mal:{batch_mal}",
                    cb,
                )
                if batch_mal:
                    self._write_malformed_log(run_id, batch_id, batch_mal)
                    self._save_malformed_summary(run_id, batch_id, batch_mal, len(lines))
                continue

            # Write pre-parsed TSV to temp file
            tsv_content = self._records_to_tsv(parsed_records)
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".tsv", delete=False, encoding="utf-8"
            ) as tmp:
                tmp.write(tsv_content)
                tmp_path = tmp.name

            bi = f"{config.HDFS_INPUT_DIR}batch_{batch_id}.tsv"
            o1 = f"{config.HDFS_OUTPUT_DIR}q1/batch_{batch_id}/"
            o2 = f"{config.HDFS_OUTPUT_DIR}q2/batch_{batch_id}/"
            o3 = f"{config.HDFS_OUTPUT_DIR}q3/batch_{batch_id}/"

            try:
                self._hdfs_put(tmp_path, bi)
                q1r, q2r, q3r = [], [], []

                # ── Time only query execution (streaming jobs) ────────
                q_start = time.perf_counter()

                if "q1" in queries:
                    self._hdfs_rmr(o1)
                    self._run_streaming_job(
                        streaming_jar, mq1, rq1, bi, o1,
                        f"nasa_q1_b{batch_id}",
                    )
                    q1r = self._parse_q1_output(self._hdfs_cat(f"{o1}part-*"))

                if "q2" in queries:
                    self._hdfs_rmr(o2)
                    self._run_streaming_job(
                        streaming_jar, mq2, rq2, bi, o2,
                        f"nasa_q2_b{batch_id}",
                    )
                    q2r = self._parse_q2_output(self._hdfs_cat(f"{o2}part-*"))

                if "q3" in queries:
                    self._hdfs_rmr(o3)
                    self._run_streaming_job(
                        streaming_jar, mq3, rq3, bi, o3,
                        f"nasa_q3_b{batch_id}",
                    )
                    q3r = self._parse_q3_output(self._hdfs_cat(f"{o3}part-*"))

                query_runtime_total += time.perf_counter() - q_start

                ea = datetime.now()
                if q1r:
                    loader.load_q1(run_id, self.name, batch_id, ea, q1r)
                if q2r:
                    loader.load_q2(run_id, self.name, batch_id, ea, q2r)
                if q3r:
                    loader.load_q3(run_id, self.name, batch_id, ea, q3r)
                if batch_mal:
                    self._write_malformed_log(run_id, batch_id, batch_mal)
                    self._save_malformed_summary(run_id, batch_id, batch_mal, len(lines))

                self._log(
                    f"[MapReduce] Batch {batch_id} done. "
                    f"Q1:{len(q1r)} Q2:{len(q2r)} Q3:{len(q3r)} "
                    f"Mal:{batch_mal}",
                    cb,
                )
            finally:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                self._hdfs_rmr(bi)

        timer.stop()

        self._log(
            f"\n[MapReduce] All batches complete. "
            f"Total: {bm.total_records:,}, Malformed: {total_malformed:,}",
            cb,
        )
        self._log(
            f"[MapReduce] Total Runtime  : {timer.elapsed():.3f} seconds", cb
        )
        self._log(
            f"[MapReduce] Query Runtime  : {query_runtime_total:.3f} seconds", cb
        )

        self._save_final_metadata(
            run_id, bm.total_records, total_malformed,
            bm.num_batches, bm.avg_batch_size, timer.elapsed(),
            query_runtime=query_runtime_total,
        )

        self._log("[MapReduce] Metadata saved. Pipeline complete.\n", cb)
