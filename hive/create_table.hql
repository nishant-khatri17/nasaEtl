-- hive/create_table.hql
-- Creates the Hive table that reads pre-parsed TSV files from HDFS.
-- The shared Python parser (parser/log_parser.py) has already parsed
-- the raw logs and written structured TSV to /nasa/logs/.
-- This ensures identical parsing across all 4 pipelines.

DROP VIEW IF EXISTS nasa_logs_parsed;
DROP TABLE IF EXISTS nasa_logs_raw;
DROP TABLE IF EXISTS nasa_logs_parsed;

-- Table backed by pre-parsed TSV files on HDFS.
-- 8 tab-separated fields: host, log_date, log_hour, http_method,
-- resource_path, protocol_version, status_code, bytes_transferred
CREATE EXTERNAL TABLE IF NOT EXISTS nasa_logs_parsed (
    host               STRING,
    log_date           STRING,
    log_hour           INT,
    http_method        STRING,
    resource_path      STRING,
    protocol_version   STRING,
    status_code        INT,
    bytes_transferred  BIGINT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/nasa/logs/';
