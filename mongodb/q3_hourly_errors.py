"""
mongodb/q3_hourly_errors.py
MongoDB aggregation pipeline for Query 3: Hourly Error Analysis.

Groups by (log_date, log_hour).  For each group computes:
  - error_request_count   : requests with status_code in [400, 599]
  - total_request_count   : ALL requests in that hour
  - error_rate            : error_request_count / total_request_count
  - distinct_error_hosts  : distinct hosts that generated error requests
"""


def run_q3(collection, run_id: str) -> list:
    """
    Execute the Q3 aggregation and return hourly error analysis.

    Parameters
    ----------
    collection : pymongo.collection.Collection
    run_id     : str

    Returns
    -------
    list[dict]
        Each dict has keys:
        log_date, log_hour, error_request_count, total_request_count,
        error_rate, distinct_error_hosts
    """
    pipeline = [
        {"$match": {"run_id": run_id}},

        {"$group": {
            "_id": {
                "log_date": "$log_date",
                "log_hour": "$log_hour",
            },
            # Count error requests (status 400-599)
            "error_request_count": {
                "$sum": {
                    "$cond": [
                        {"$and": [
                            {"$gte": ["$status_code", 400]},
                            {"$lte": ["$status_code", 599]},
                        ]},
                        1, 0,
                    ]
                }
            },
            # Count all requests
            "total_request_count": {"$sum": 1},
            # Collect distinct error hosts ($$REMOVE excludes non-error hosts)
            "error_hosts": {
                "$addToSet": {
                    "$cond": [
                        {"$and": [
                            {"$gte": ["$status_code", 400]},
                            {"$lte": ["$status_code", 599]},
                        ]},
                        "$host",
                        "$$REMOVE",
                    ]
                }
            },
        }},

        # Compute derived fields
        {"$addFields": {
            "error_rate": {
                "$cond": [
                    {"$eq": ["$total_request_count", 0]},
                    0.0,
                    {"$divide": ["$error_request_count", "$total_request_count"]},
                ]
            },
            "distinct_error_hosts": {"$size": "$error_hosts"},
        }},

        {"$project": {
            "_id":                  0,
            "log_date":             "$_id.log_date",
            "log_hour":             "$_id.log_hour",
            "error_request_count":  1,
            "total_request_count":  1,
            "error_rate":           1,
            "distinct_error_hosts": 1,
        }},

        {"$sort": {"log_date": 1, "log_hour": 1}},
    ]

    try:
        cursor = collection.aggregate(pipeline, allowDiskUse=True)
        return list(cursor)
    except Exception as exc:
        raise RuntimeError(f"MongoDB Q3 aggregation failed: {exc}") from exc
