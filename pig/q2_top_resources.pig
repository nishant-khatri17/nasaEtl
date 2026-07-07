-- pig/q2_top_resources.pig
-- Q2: Top 20 most-requested resources by request count.
-- ORDER BY and LIMIT removed — Pig 0.17 ORDER BY is incompatible with Hadoop 3.x.
-- Top-20 selection is done in Python after reading the output.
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

grouped = GROUP parsed BY resource_path;

result = FOREACH grouped {
    distinct_hosts = DISTINCT parsed.host;
    GENERATE
        group                           AS resource_path:chararray,
        COUNT(parsed)                   AS request_count:long,
        SUM(parsed.bytes_transferred)   AS total_bytes:long,
        COUNT(distinct_hosts)           AS distinct_host_count:long;
};

-- No ORDER BY / LIMIT — avoids Pig 0.17 / Hadoop 3.x sampler serialization bug.
-- Python sorts and takes top 20 after reading.
STORE result INTO '$OUTPUT/q2' USING PigStorage('\t');
