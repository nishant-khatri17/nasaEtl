-- pig/q3_hourly_errors.pig
-- Q3: Hourly error analysis per (date, hour).
-- ORDER BY removed — Pig 0.17 ORDER BY is incompatible with Hadoop 3.x.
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

tagged = FOREACH parsed GENERATE
    host,
    log_date,
    log_hour,
    status_code,
    ((status_code >= 400 AND status_code <= 599) ? 1 : 0) AS is_error:int;

grouped = GROUP tagged BY (log_date, log_hour);

result = FOREACH grouped {
    errors      = FILTER tagged BY is_error == 1;
    error_hosts = DISTINCT errors.host;
    GENERATE
        FLATTEN(group)              AS (log_date:chararray, log_hour:int),
        COUNT(errors)               AS error_request_count:long,
        COUNT(tagged)               AS total_request_count:long,
        (COUNT(tagged) > 0L ?
            (double)COUNT(errors) / (double)COUNT(tagged) : 0.0)
                                    AS error_rate:double,
        COUNT(error_hosts)          AS distinct_error_hosts:long;
};

-- No ORDER BY — avoids Pig 0.17 / Hadoop 3.x sampler serialization bug.
-- Python sorts the output after reading.
STORE result INTO '$OUTPUT/q3' USING PigStorage('\t');
