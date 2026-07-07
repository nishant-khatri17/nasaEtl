"""
pipelines/__init__.py
Exports the Strategy Design Pattern components and STRATEGY_MAP factory.

Usage:
    from pipelines import STRATEGY_MAP, PipelineContext

    strategy = STRATEGY_MAP["mongodb"]()
    context  = PipelineContext(strategy)
    context.run(run_id, batch_size, queries=["q1", "q2", "q3"])
"""

from .base_strategy      import PipelineStrategy
from .pipeline_context    import PipelineContext
from .mapreduce_strategy  import MapReduceStrategy
from .pig_strategy        import PigStrategy
from .mongodb_strategy    import MongoDBStrategy
from .hive_strategy       import HiveStrategy

# ── Strategy factory map — used by main.py and experiment.py ──────────────────
STRATEGY_MAP = {
    "mapreduce": MapReduceStrategy,
    "pig":       PigStrategy,
    "mongodb":   MongoDBStrategy,
    "hive":      HiveStrategy,
}

__all__ = [
    "PipelineStrategy",
    "PipelineContext",
    "MapReduceStrategy",
    "PigStrategy",
    "MongoDBStrategy",
    "HiveStrategy",
    "STRATEGY_MAP",
]
