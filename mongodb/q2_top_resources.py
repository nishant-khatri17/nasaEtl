"""
mongodb/q2_top_resources.py
MongoDB aggregation pipeline for Query 2: Top 20 Requested Resources.

Groups by resource_path, computes request_count, total_bytes,
and distinct_host_count (using $addToSet + $size), then limits to top 20.
"""


def run_q2(collection, run_id: str) -> list:
    """
    Execute the Q2 aggregation and return the top 20 resources.

    Parameters
    ----------
    collection : pymongo.collection.Collection
    run_id     : str

    Returns
    -------
    list[dict]  (at most 20 elements)
        Each dict has keys:
        resource_path, request_count, total_bytes, distinct_host_count
    """
    pipeline = [
        {"$match": {"run_id": run_id}},

        {"$group": {
            "_id":           "$resource_path",
            "request_count": {"$sum": 1},
            "total_bytes":   {"$sum": "$bytes_transferred"},
            # Collect distinct hosts into a set
            "hosts":         {"$addToSet": "$host"},
        }},

        # Compute set size as distinct_host_count
        {"$addFields": {
            "distinct_host_count": {"$size": "$hosts"},
        }},

        # Sort descending by request count → top 20
        {"$sort": {"request_count": -1}},
        {"$limit": 20},

        {"$project": {
            "_id":                0,
            "resource_path":      "$_id",
            "request_count":      1,
            "total_bytes":        1,
            "distinct_host_count": 1,
        }},
    ]

    try:
        cursor = collection.aggregate(pipeline, allowDiskUse=True)
        return list(cursor)
    except Exception as exc:
        raise RuntimeError(f"MongoDB Q2 aggregation failed: {exc}") from exc
