"""
utils/run_id_generator.py
Generates a unique, human-readable run identifier for each pipeline execution.

Format: run_YYYYMMDD_HHMMSS_<pipeline>
Example: run_20250426_143200_mapreduce
"""

from datetime import datetime


def generate_run_id(pipeline: str) -> str:
    """
    Generate a unique run ID for the given pipeline name.

    Parameters
    ----------
    pipeline : str
        One of 'mapreduce', 'pig', 'mongodb', 'hive'.

    Returns
    -------
    str
        A run ID in the format run_YYYYMMDD_HHMMSS_<pipeline>.
    """
    pipeline = pipeline.strip().lower().replace(" ", "_")
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return f"run_{timestamp}_{pipeline}"
