"""
parser/log_parser.py
Single source of truth for parsing raw NASA HTTP log lines.

This module is imported by:
  - pipelines/mongodb_pipeline.py
  - pipelines/pig_pipeline.py  (for malformed counting before batch upload)
  - pipelines/hive_pipeline.py (for malformed counting)
  - mongodb/ingest.py

The MapReduce mappers DUPLICATE this logic inline because Hadoop Streaming
runs mapper/reducer scripts as standalone processes that cannot import
from the project's Python package tree.

Log format (one HTTP request per line):
  host - - [timestamp] "request_string" status_code bytes

Example:
  199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245
"""

import re
from typing import Optional

# ── Regex ──────────────────────────────────────────────────────────────────────
# Captures: (host)(timestamp_str)(request_str)(status_code)(bytes_str)
LOG_PATTERN = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "([^"]*)" (\d{3}) (\S+)$'
)

# ── Month lookup table (same across all pipelines) ────────────────────────────
MONTH_MAP = {
    "Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04",
    "May": "05", "Jun": "06", "Jul": "07", "Aug": "08",
    "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12",
}


def _parse_timestamp(ts: str) -> tuple[str, int]:
    """
    Convert a raw NASA log timestamp string to (log_date, log_hour).

    Parameters
    ----------
    ts : str
        Raw timestamp exactly as captured by the regex, e.g.
        '01/Jul/1995:00:00:01 -0400'

    Returns
    -------
    tuple[str, int]
        (log_date as 'YYYY-MM-DD', log_hour as integer 0-23)

    Raises
    ------
    ValueError
        If the timestamp string cannot be parsed.
    """
    # Format: DD/Mon/YYYY:HH:MM:SS ±HHMM
    # Example: 01/Jul/1995:00:00:01 -0400
    try:
        day_part, rest = ts.split("/", 1)               # "01", "Jul/1995:00:00:01 -0400"
        month_str, rest = rest.split("/", 1)             # "Jul", "1995:00:00:01 -0400"
        year_str, rest = rest.split(":", 1)              # "1995", "00:00:01 -0400"
        hour_str = rest.split(":")[0]                    # "00"

        day   = day_part.zfill(2)
        month = MONTH_MAP.get(month_str)
        if month is None:
            raise ValueError(f"Unknown month abbreviation: {month_str!r}")
        year  = year_str
        hour  = int(hour_str)

        log_date = f"{year}-{month}-{day}"
        return log_date, hour
    except (ValueError, KeyError, IndexError) as exc:
        raise ValueError(f"Cannot parse timestamp {ts!r}: {exc}") from exc


def _parse_request(request_str: str) -> tuple[str, str, str]:
    """
    Split a request string into (http_method, resource_path, protocol_version).

    Parts that are absent default to 'UNKNOWN'.
    """
    parts = request_str.split()
    method   = parts[0] if len(parts) > 0 else "UNKNOWN"
    path     = parts[1] if len(parts) > 1 else "UNKNOWN"
    protocol = parts[2] if len(parts) > 2 else "UNKNOWN"
    return method, path, protocol


def parse_line(raw_line: str) -> Optional[dict]:
    """
    Parse a single raw NASA log line into a structured record dict.

    Parameters
    ----------
    raw_line : str
        One raw line from the NASA log file (newline may or may not be present).

    Returns
    -------
    dict | None
        A dict with all 9 required fields if the line is parseable.
        Returns None if the line does not match the expected format.

    Fields returned
    ---------------
    host               str    — originating host/IP
    timestamp          str    — full raw timestamp string (inside brackets)
    log_date           str    — 'YYYY-MM-DD'
    log_hour           int    — 0-23
    http_method        str    — 'GET', 'POST', etc., or 'UNKNOWN'
    resource_path      str    — URL path, or 'UNKNOWN'
    protocol_version   str    — 'HTTP/1.0', 'HTTP/1.1', etc., or 'UNKNOWN'
    status_code        int    — 3-digit HTTP status code
    bytes_transferred  int    — bytes returned; '-' in source becomes 0
    """
    line = raw_line.strip()
    match = LOG_PATTERN.match(line)
    if not match:
        return None

    host        = match.group(1)
    ts_str      = match.group(2)
    request_str = match.group(3)
    status_str  = match.group(4)
    bytes_str   = match.group(5)

    try:
        log_date, log_hour = _parse_timestamp(ts_str)
    except ValueError:
        return None          # malformed timestamp → treat as malformed record

    method, path, protocol = _parse_request(request_str)

    try:
        status_code = int(status_str)
    except ValueError:
        return None

    bytes_transferred = 0 if bytes_str == "-" else int(bytes_str)

    return {
        "host":               host,
        "timestamp":          ts_str,
        "log_date":           log_date,
        "log_hour":           log_hour,
        "http_method":        method,
        "resource_path":      path,
        "protocol_version":   protocol,
        "status_code":        status_code,
        "bytes_transferred":  bytes_transferred,
    }


def parse_lines(lines: list) -> tuple[list, int]:
    """
    Parse a list of raw log lines.

    Parameters
    ----------
    lines : list[str]
        Raw log lines (e.g. one batch from BatchManager).

    Returns
    -------
    tuple[list[dict], int]
        (parsed_records, malformed_count)
        parsed_records : list of dicts for successfully parsed lines.
        malformed_count: number of lines that could not be parsed.
    """
    parsed   = []
    malformed = 0
    for line in lines:
        record = parse_line(line)
        if record is None:
            malformed += 1
        else:
            parsed.append(record)
    return parsed, malformed
