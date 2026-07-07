"""
utils/batch_manager.py
Reads one or more log files as a single seamless stream and yields
(batch_id, lines) tuples where each batch contains at most `batch_size`
raw log lines.

Key rules (from spec):
  - Batch size unit = number of input log RECORDS (lines), not bytes.
  - Batch IDs start from 1 and increase sequentially.
  - Final short batch (< batch_size lines) is still yielded as a valid batch.
  - Both log files are treated as one continuous stream (no gap between files).
  - avg_batch_size = total_records / num_batches  (non-empty batches only).
"""

import os
from typing import Iterator


class BatchManager:
    """
    Iterates over a list of log files as one continuous stream,
    yielding batches of raw text lines.

    Parameters
    ----------
    file_paths : list[str]
        Absolute or relative paths to the log files to process.
    batch_size : int
        Maximum number of log lines (records) per batch.

    Usage
    -----
    bm = BatchManager(["data/NASA_access_log_Jul95", "data/NASA_access_log_Aug95"], 10000)
    for batch_id, lines in bm:
        process(batch_id, lines)
    print(bm.total_records, bm.num_batches, bm.avg_batch_size)
    """

    def __init__(self, file_paths: list, batch_size: int) -> None:
        if not file_paths:
            raise ValueError("file_paths must not be empty.")
        if batch_size < 1:
            raise ValueError("batch_size must be a positive integer.")

        for path in file_paths:
            if not os.path.isfile(path):
                raise FileNotFoundError(
                    f"Log file not found: {path!r}. "
                    "Ensure the NASA log files are placed in the data/ directory."
                )

        self._file_paths  = file_paths
        self._batch_size  = batch_size
        self._total_records = 0
        self._num_batches   = 0

    # ── public properties ──────────────────────────────────────────────────

    @property
    def total_records(self) -> int:
        """Total number of lines yielded across all batches so far."""
        return self._total_records

    @property
    def num_batches(self) -> int:
        """Number of non-empty batches yielded so far."""
        return self._num_batches

    @property
    def avg_batch_size(self) -> float:
        """
        Average batch size as defined by the spec:
            total_records_processed / number_of_non_empty_batches
        Returns 0.0 if no batches have been yielded yet.
        """
        if self._num_batches == 0:
            return 0.0
        return self._total_records / self._num_batches

    # ── iterator ───────────────────────────────────────────────────────────

    def __iter__(self) -> Iterator[tuple[int, list[str]]]:
        """
        Yield (batch_id, lines) tuples.

        Lines are raw strings exactly as read from the file (newlines stripped).
        Empty lines are skipped silently (they are not counted as records).
        """
        batch_id   = 1
        batch_buf: list[str] = []

        for path in self._file_paths:
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                for raw_line in fh:
                    line = raw_line.rstrip("\n\r")
                    if not line:          # skip blank lines
                        continue

                    batch_buf.append(line)

                    if len(batch_buf) >= self._batch_size:
                        self._total_records += len(batch_buf)
                        self._num_batches   += 1
                        yield batch_id, batch_buf
                        batch_id += 1
                        batch_buf = []

        # yield final (possibly short) batch
        if batch_buf:
            self._total_records += len(batch_buf)
            self._num_batches   += 1
            yield batch_id, batch_buf

    def __repr__(self) -> str:
        return (
            f"BatchManager(files={len(self._file_paths)}, "
            f"batch_size={self._batch_size}, "
            f"records_so_far={self._total_records}, "
            f"batches_so_far={self._num_batches})"
        )
