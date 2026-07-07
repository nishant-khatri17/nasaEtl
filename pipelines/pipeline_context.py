"""
pipelines/pipeline_context.py
Context class for the Strategy Design Pattern.

The PipelineContext holds a reference to a PipelineStrategy and delegates
the ETL execution to it.  The strategy can be swapped at runtime via
set_strategy(), making it easy to switch between MapReduce, Pig, MongoDB,
and Hive without changing client code.

Usage
-----
    from pipelines import PipelineContext, MongoDBStrategy

    context = PipelineContext(MongoDBStrategy())
    context.run(run_id, batch_size=10000, queries=["q1", "q2", "q3"])

    # Or swap strategy dynamically:
    context.set_strategy(HiveStrategy())
    context.run(run_id, batch_size=10000, queries=["q1"])
"""

from .base_strategy import PipelineStrategy


class PipelineContext:
    """
    Context class — the client-facing entry point that uses a strategy.

    Parameters
    ----------
    strategy : PipelineStrategy or None
        The concrete strategy to use.  Can also be set later via
        set_strategy().
    """

    def __init__(self, strategy: PipelineStrategy = None) -> None:
        self._strategy = strategy

    # ── Strategy management ───────────────────────────────────────────────────

    def set_strategy(self, strategy: PipelineStrategy) -> None:
        """Replace the current strategy with a new one."""
        if not isinstance(strategy, PipelineStrategy):
            raise TypeError(
                f"Expected a PipelineStrategy instance, got {type(strategy).__name__}"
            )
        self._strategy = strategy

    @property
    def strategy(self) -> PipelineStrategy:
        """Return the currently selected strategy (or None)."""
        return self._strategy

    @property
    def pipeline_name(self) -> str:
        """Return the name of the currently selected pipeline."""
        if self._strategy is None:
            return "none"
        return self._strategy.name

    # ── Execution ─────────────────────────────────────────────────────────────

    def run(
        self,
        run_id: str,
        batch_size: int,
        queries: list = None,
        progress_callback=None,
    ) -> None:
        """
        Execute the ETL pipeline using the current strategy.

        Parameters
        ----------
        run_id            : str   — unique run identifier
        batch_size        : int   — number of log records per batch
        queries           : list  — subset of ['q1', 'q2', 'q3'] (default: all)
        progress_callback : callable or None — function(msg: str)
        """
        if self._strategy is None:
            raise RuntimeError(
                "No pipeline strategy set.  "
                "Call set_strategy() or pass a strategy to the constructor."
            )
        if queries is None:
            queries = ["q1", "q2", "q3"]

        self._strategy.execute(run_id, batch_size, queries, progress_callback)
