"""
pipelines/mongodb_strategy.py
Concrete Strategy — MongoDB ETL pipeline.

Workflow:
  1. Connect to MongoDB, create indexes
  2. Start timer
  3. Ingest all batches into MongoDB (batch-by-batch using BatchManager)
  4. After all data is loaded, run Q1, Q2, Q3 aggregations over the full dataset
  5. Load results into MySQL
  6. Stop timer, save metadata
"""

import os, sys, time
from datetime import datetime
import pymongo
from pymongo.errors import ConnectionFailure

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.timer import Timer
from utils.batch_manager import BatchManager
from db import loader
from mongodb.ingest import ingest_batch
from mongodb import q1_daily_traffic, q2_top_resources, q3_hourly_errors
from .base_strategy import PipelineStrategy


class MongoDBStrategy(PipelineStrategy):
    """Concrete strategy for the MongoDB aggregation pipeline."""

    name = "mongodb"

    # ── Strategy execution ────────────────────────────────────────────────────

    def execute(self, run_id, batch_size, queries=None, progress_callback=None):
        """Execute the complete MongoDB ETL pipeline."""
        if queries is None: queries = ["q1", "q2", "q3"]
        cb = progress_callback

        self._log(f"\n[MongoDB] Starting pipeline — run_id={run_id}", cb)
        self._log(f"[MongoDB] Queries: {', '.join(q.upper() for q in queries)}", cb)

        log_paths = self._validate_log_files()

        # ── Connect to MongoDB ────────────────────────────────────────────
        try:
            client = pymongo.MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=5000)
            client.admin.command("ping")
            db = client[config.MONGO_DB]
            collection = db[config.MONGO_COLLECTION]
        except ConnectionFailure as exc:
            raise RuntimeError(
                f"MongoDB connection failed — URI={config.MONGO_URI}\nOriginal error: {exc}"
            ) from exc

        # ── Create indexes (before timer — setup cost excluded) ───────────
        self._log("[MongoDB] Creating indexes...", cb)
        collection.create_index([("run_id", pymongo.ASCENDING), ("log_date", pymongo.ASCENDING)])
        collection.create_index([("run_id", pymongo.ASCENDING), ("resource_path", pymongo.ASCENDING)])
        collection.create_index([("run_id", pymongo.ASCENDING), ("status_code", pymongo.ASCENDING)])

        bm = BatchManager(log_paths, batch_size)
        total_malformed = 0
        started_at = datetime.now()

        # ── Insert placeholder run_metadata BEFORE batches (FK requirement) ──
        self._save_initial_metadata(run_id, batch_size, started_at)

        # ── START TIMER ───────────────────────────────────────────────────
        timer = Timer()
        timer.start()

        # ── Ingest all batches ────────────────────────────────────────────
        for batch_id, lines in bm:
            self._log(f"[MongoDB] Ingesting batch {batch_id} ({len(lines):,} records)...", cb)
            batch_malformed = ingest_batch(collection, run_id, batch_id, lines)
            total_malformed += batch_malformed
            if batch_malformed:
                self._write_malformed_log(run_id, batch_id, batch_malformed)
                self._save_malformed_summary(run_id, batch_id, batch_malformed, len(lines))
            self._log(f"[MongoDB] Batch {batch_id} ingested. Malformed: {batch_malformed}", cb)

        self._log(
            f"\n[MongoDB] All {bm.num_batches} batches ingested. "
            f"Total records: {bm.total_records:,}, Malformed: {total_malformed:,}", cb
        )

        # ── Run aggregations over full dataset (timed separately) ─────────
        q1_rows, q2_rows, q3_rows = [], [], []
        q_start = time.perf_counter()

        if "q1" in queries:
            self._log("[MongoDB] Running aggregation Q1: Daily Traffic Summary...", cb)
            q1_rows = q1_daily_traffic.run_q1(collection, run_id)
        if "q2" in queries:
            self._log("[MongoDB] Running aggregation Q2: Top 20 Requested Resources...", cb)
            q2_rows = q2_top_resources.run_q2(collection, run_id)
        if "q3" in queries:
            self._log("[MongoDB] Running aggregation Q3: Hourly Error Analysis...", cb)
            q3_rows = q3_hourly_errors.run_q3(collection, run_id)

        query_runtime = time.perf_counter() - q_start

        # ── Load results to MySQL ─────────────────────────────────────────
        self._log("[MongoDB] Writing results to MySQL...", cb)
        final_batch_id = bm.num_batches
        executed_at = datetime.now()

        if q1_rows: loader.load_q1(run_id, self.name, final_batch_id, executed_at, q1_rows)
        if q2_rows: loader.load_q2(run_id, self.name, final_batch_id, executed_at, q2_rows)
        if q3_rows: loader.load_q3(run_id, self.name, final_batch_id, executed_at, q3_rows)

        # ── STOP TIMER ────────────────────────────────────────────────────
        timer.stop()

        # ── Update run_metadata with final statistics ─────────────────────
        self._save_final_metadata(
            run_id, bm.total_records, total_malformed,
            bm.num_batches, bm.avg_batch_size, timer.elapsed(),
            query_runtime=query_runtime,
        )

        self._log(f"[MongoDB] Q1: {len(q1_rows)} rows, Q2: {len(q2_rows)} rows, Q3: {len(q3_rows)} rows", cb)
        self._log(f"[MongoDB] All batches complete. Total: {bm.total_records:,} records, {total_malformed:,} malformed", cb)
        self._log(f"[MongoDB] Total Runtime  : {timer.elapsed():.3f} seconds", cb)
        self._log(f"[MongoDB] Query Runtime  : {query_runtime:.3f} seconds", cb)
        self._log("[MongoDB] Metadata saved. Pipeline complete.\n", cb)

        client.close()
