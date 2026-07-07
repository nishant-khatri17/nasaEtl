-- pig/q1_daily_traffic.pig
-- Q1: Daily traffic summary grouped by date and HTTP status code.
-- ORDER BY removed — Pig 0.17 ORDER BY is incompatible with Hadoop 3.x
-- (serialization bug in the sampler→sorter job DAG).
-- Sorting is done in Python after reading the output.
--
-- Input: Pre-parsed TSV (8 fields) produced by the shared Python parser.
-- Parameters: INPUT, OUTPUT

parsed = LOAD '$INPUT' USING PigStorage('\t') AS (
    host:chararray,
    log_date:chararray,
    log_hour:int,
    http_method:chararray,
    resource_path:chararray,
    protocol_version:chararray,
    status_code:int,
    bytes_transferred:long
);

grouped = GROUP parsed BY (log_date, status_code);

result = FOREACH grouped GENERATE
    FLATTEN(group)                  AS (log_date:chararray, status_code:int),
    COUNT(parsed)                   AS request_count:long,
    SUM(parsed.bytes_transferred)   AS total_bytes:long;

-- No ORDER BY — avoids Pig 0.17 / Hadoop 3.x sampler serialization bug.
-- Python sorts the output after reading.
STORE result INTO '$OUTPUT/q1' USING PigStorage('\t');
