"""
mongodb/q1_daily_traffic.py
MongoDB aggregation pipeline for Query 1: Daily Traffic Summary.

Groups all documents in the collection that belong to run_id by
(log_date, status_code) and computes request_count and total_bytes.
"""


def run_q1(collection, run_id: str) -> list:
    """
    Execute the Q1 aggregation and return results as a list of dicts.

    Parameters
    ----------
    collection : pymongo.collection.Collection
    run_id     : str

    Returns
    -------
    list[dict]
        Each dict has keys:
        log_date, status_code, request_count, total_bytes
    """
    pipeline = [
        # Filter to only this run's documents
        {"$match": {"run_id": run_id}},

        # Group by (log_date, status_code)
        {"$group": {
            "_id": {
                "log_date":    "$log_date",
                "status_code": "$status_code",
            },
            "request_count": {"$sum": 1},
            "total_bytes":   {"$sum": "$bytes_transferred"},
        }},

        # Flatten _id fields
        {"$project": {
            "_id":           0,
            "log_date":      "$_id.log_date",
            "status_code":   "$_id.status_code",
            "request_count": 1,
            "total_bytes":   1,
        }},

        # Sort for deterministic output
        {"$sort": {"log_date": 1, "status_code": 1}},
    ]

    try:
        cursor = collection.aggregate(pipeline, allowDiskUse=True)
        return list(cursor)
    except Exception as exc:
        raise RuntimeError(f"MongoDB Q1 aggregation failed: {exc}") from exc
