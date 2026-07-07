"""
utils/timer.py
Precision wall-clock timer for measuring ETL pipeline runtime.

Timer START : called exactly when the pipeline begins reading the first log file.
Timer STOP  : called exactly after the last result row is committed to MySQL.

Excluded from measurement:
  - Dataset download time
  - Software installation time
  - Report rendering time
  - MySQL schema creation (init_schema)
  - Initial HDFS file setup before processing starts
"""

import time


class Timer:
    """
    A simple, precise wall-clock timer.

    Usage
    -----
    t = Timer()
    t.start()
    # ... do work ...
    t.stop()
    print(f"Elapsed: {t.elapsed():.3f} seconds")
    """

    def __init__(self) -> None:
        self._start_time: float | None = None
        self._stop_time:  float | None = None

    def start(self) -> None:
        """Record the start time.  Call exactly when reading of input begins."""
        self._start_time = time.perf_counter()
        self._stop_time  = None          # reset in case of reuse

    def stop(self) -> None:
        """Record the stop time.  Call exactly after the last MySQL commit."""
        if self._start_time is None:
            raise RuntimeError("Timer.stop() called before Timer.start()")
        self._stop_time = time.perf_counter()

    def elapsed(self) -> float:
        """
        Return elapsed time in seconds as a float.

        If stop() has already been called, return the fixed duration.
        If the timer is still running, return time elapsed so far.
        """
        if self._start_time is None:
            raise RuntimeError("Timer.elapsed() called before Timer.start()")
        end = self._stop_time if self._stop_time is not None else time.perf_counter()
        return end - self._start_time

    @property
    def is_running(self) -> bool:
        """Returns True if start() has been called but stop() has not."""
        return self._start_time is not None and self._stop_time is None

    def __repr__(self) -> str:
        if self._start_time is None:
            return "Timer(not started)"
        if self.is_running:
            return f"Timer(running, elapsed={self.elapsed():.3f}s)"
        return f"Timer(stopped, elapsed={self.elapsed():.3f}s)"
