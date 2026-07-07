-- ============================================================
-- NASA ETL Multi-Pipeline — MySQL Schema
-- Run:  mysql -u root -p < db/schema.sql
-- ============================================================

CREATE DATABASE IF NOT EXISTS nasa_etl
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE nasa_etl;

-- ── 1. Run metadata ────────────────────────────────────────────────────────
-- One row per pipeline execution run.  Stores timing and batch statistics.
CREATE TABLE IF NOT EXISTS run_metadata (
    run_id            VARCHAR(100)  PRIMARY KEY,
    pipeline          VARCHAR(20)   NOT NULL,
    batch_size        INT           NOT NULL,
    total_records     BIGINT        NOT NULL,
    malformed_count   BIGINT        NOT NULL DEFAULT 0,
    num_batches       INT           NOT NULL,
    avg_batch_size    FLOAT         NOT NULL,
    runtime_seconds       FLOAT         NOT NULL,
    query_runtime_seconds FLOAT         NOT NULL DEFAULT 0,
    started_at            DATETIME      NOT NULL
);

-- ── 2. Query 1 — Daily Traffic Summary ────────────────────────────────────
-- Aggregated per (log_date, status_code) per batch.
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    id              BIGINT       AUTO_INCREMENT PRIMARY KEY,
    run_id          VARCHAR(100) NOT NULL,
    pipeline        VARCHAR(20)  NOT NULL,
    batch_id        INT          NOT NULL,
    executed_at     DATETIME     NOT NULL,
    log_date        DATE         NOT NULL,
    status_code     INT          NOT NULL,
    request_count   BIGINT       NOT NULL,
    total_bytes     BIGINT       NOT NULL,
    FOREIGN KEY (run_id) REFERENCES run_metadata(run_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    INDEX idx_q1_run   (run_id),
    INDEX idx_q1_date  (log_date),
    INDEX idx_q1_batch (batch_id)
);

-- ── 3. Query 2 — Top Requested Resources ──────────────────────────────────
-- Exactly the top 20 resource paths per run.
CREATE TABLE IF NOT EXISTS q2_top_resources (
    id                  BIGINT        AUTO_INCREMENT PRIMARY KEY,
    run_id              VARCHAR(100)  NOT NULL,
    pipeline            VARCHAR(20)   NOT NULL,
    batch_id            INT           NOT NULL,
    executed_at         DATETIME      NOT NULL,
    resource_path       VARCHAR(2048) NOT NULL,
    request_count       BIGINT        NOT NULL,
    total_bytes         BIGINT        NOT NULL,
    distinct_host_count BIGINT        NOT NULL,
    FOREIGN KEY (run_id) REFERENCES run_metadata(run_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    INDEX idx_q2_run   (run_id),
    INDEX idx_q2_batch (batch_id)
);

-- ── 4. Query 3 — Hourly Error Analysis ────────────────────────────────────
-- Aggregated per (log_date, log_hour) per batch.
CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    id                    BIGINT       AUTO_INCREMENT PRIMARY KEY,
    run_id                VARCHAR(100) NOT NULL,
    pipeline              VARCHAR(20)  NOT NULL,
    batch_id              INT          NOT NULL,
    executed_at           DATETIME     NOT NULL,
    log_date              DATE         NOT NULL,
    log_hour              TINYINT      NOT NULL,
    error_request_count   BIGINT       NOT NULL,
    total_request_count   BIGINT       NOT NULL,
    error_rate            FLOAT        NOT NULL,
    distinct_error_hosts  BIGINT       NOT NULL,
    FOREIGN KEY (run_id) REFERENCES run_metadata(run_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    INDEX idx_q3_run   (run_id),
    INDEX idx_q3_date  (log_date),
    INDEX idx_q3_batch (batch_id)
);

-- ── 5. Malformed Record Summary ───────────────────────────────────────────
-- Per-batch malformed record tracking as required by evaluation criteria.
CREATE TABLE IF NOT EXISTS malformed_record_summary (
    id              BIGINT       AUTO_INCREMENT PRIMARY KEY,
    run_id          VARCHAR(100) NOT NULL,
    batch_id        INT          NOT NULL,
    malformed_count BIGINT       NOT NULL,
    batch_total     BIGINT       NOT NULL,
    FOREIGN KEY (run_id) REFERENCES run_metadata(run_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    INDEX idx_mal_run   (run_id),
    INDEX idx_mal_batch (batch_id)
);

-- ── 6. Batch size experiments ─────────────────────────────────────────────
-- One row per (experiment, batch_size) combination.
CREATE TABLE IF NOT EXISTS batch_experiments (
    id              BIGINT        AUTO_INCREMENT PRIMARY KEY,
    experiment_id   VARCHAR(100)  NOT NULL,
    pipeline        VARCHAR(20)   NOT NULL,
    query           VARCHAR(10)   NOT NULL,
    batch_size      INT           NOT NULL,
    run_id          VARCHAR(100)  NOT NULL,
    runtime_seconds FLOAT         NOT NULL,
    total_records   BIGINT        NOT NULL,
    num_batches     INT           NOT NULL,
    created_at      DATETIME      NOT NULL,
    FOREIGN KEY (run_id) REFERENCES run_metadata(run_id)
        ON DELETE CASCADE ON UPDATE CASCADE,
    INDEX idx_exp_id  (experiment_id),
    INDEX idx_exp_run (run_id)
);
