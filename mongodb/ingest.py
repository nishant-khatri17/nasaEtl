"""
mongodb/ingest.py
Parses raw log lines and inserts structured documents into MongoDB.

Each document carries run_id and batch_id so that MongoDB aggregation
pipelines can filter to exactly this run's data using {"run_id": run_id}.
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from parser.log_parser import parse_lines


def ingest_batch(collection, run_id: str, batch_id: int, lines: list) -> int:
    """
    Parse a batch of raw log lines and insert them into the MongoDB collection.

    Parameters
    ----------
    collection : pymongo.collection.Collection
        Target MongoDB collection.
    run_id     : str
        Current run identifier — attached to every document.
    batch_id   : int
        Current batch ID — attached to every document.
    lines      : list[str]
        Raw log lines for this batch.

    Returns
    -------
    int
        Number of malformed (unparseable) lines in this batch.
    """
    parsed_records, malformed_count = parse_lines(lines)

    if parsed_records:
        # Attach run_id and batch_id to every document
        for doc in parsed_records:
            doc["run_id"]   = run_id
            doc["batch_id"] = batch_id

        try:
            collection.insert_many(parsed_records, ordered=False)
        except Exception as exc:
            raise RuntimeError(
                f"MongoDB insert_many failed for batch {batch_id}: {exc}"
            ) from exc

    return malformed_count
