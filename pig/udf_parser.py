"""
pig/udf_parser.py
Apache Pig Python UDF for parsing raw NASA HTTP log lines.

This UDF is registered in Pig scripts via:
  REGISTER '$UDF_PATH' USING streaming_python AS parser_udf;

The parsing logic mirrors parser/log_parser.py exactly.
Any change to the canonical parser must be reflected here.

Pig calls parse_log_line(line) for each row in the FOREACH … GENERATE
statement.  The UDF returns a tuple of 9 fields plus an is_malformed flag.
"""

import re

# ── Inline parser (mirroring parser/log_parser.py) ────────────────────────────
LOG_PATTERN = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "([^"]*)" (\d{3}) (\S+)$'
)
MONTH_MAP = {
    "Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04",
    "May": "05", "Jun": "06", "Jul": "07", "Aug": "08",
    "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12",
}


def _parse_timestamp(ts):
    try:
        day_part, rest = ts.split("/", 1)
        month_str, rest = rest.split("/", 1)
        year_str, rest = rest.split(":", 1)
        hour_str = rest.split(":")[0]
        month = MONTH_MAP.get(month_str)
        if month is None:
            return None, None
        log_date = f"{year_str}-{month}-{day_part.zfill(2)}"
        return log_date, int(hour_str)
    except Exception:
        return None, None


def parse_log_line(line):
    """
    Parse one raw NASA log line.

    Returns a Pig tuple:
      (host, log_date, log_hour, http_method, resource_path,
       protocol_version, status_code, bytes_transferred, is_malformed)

    is_malformed == 1  → line could not be parsed
    is_malformed == 0  → line parsed successfully

    NOTE: @outputSchema is intentionally omitted — Pig 0.17.0 has a known
    parser bug (ERROR 2999) with the decorator. Schema is declared via the
    AS (...) clause in each .pig script.
    """
    if line is None:
        return ("MALFORMED", "1900-01-01", 0,
                "UNKNOWN", "UNKNOWN", "UNKNOWN",
                0, 0, 1)

    line = line.strip()
    match = LOG_PATTERN.match(line)
    if not match:
        return ("MALFORMED", "1900-01-01", 0,
                "UNKNOWN", "UNKNOWN", "UNKNOWN",
                0, 0, 1)

    host        = match.group(1)
    ts_str      = match.group(2)
    request_str = match.group(3)
    status_str  = match.group(4)
    bytes_str   = match.group(5)

    log_date, log_hour = _parse_timestamp(ts_str)
    if log_date is None:
        return ("MALFORMED", "1900-01-01", 0,
                "UNKNOWN", "UNKNOWN", "UNKNOWN",
                0, 0, 1)

    parts    = request_str.split()
    method   = parts[0] if len(parts) > 0 else "UNKNOWN"
    path     = parts[1] if len(parts) > 1 else "UNKNOWN"
    protocol = parts[2] if len(parts) > 2 else "UNKNOWN"

    try:
        status_code = int(status_str)
    except ValueError:
        return ("MALFORMED", "1900-01-01", 0,
                "UNKNOWN", "UNKNOWN", "UNKNOWN",
                0, 0, 1)

    bytes_val = 0 if bytes_str == "-" else int(bytes_str)

    return (host, log_date, log_hour,
            method, path, protocol,
            status_code, bytes_val, 0)
