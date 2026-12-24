-- ============================================================================
-- Database schema for Submission API + Apache Flink live aggregation
-- Executed automatically by MySQL on first container initialization.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS submissions_db
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE submissions_db;

-- 1. Raw form submissions
--    - UNIQUE KEY on idempotency_key enforces concurrency-safe deduplication
--      at the database layer (no racy SELECT-before-INSERT needed).
--    - Composite index (form_id, created_at DESC, id DESC) directly supports
--      GET /forms/:form_id/submissions?page=N in deterministic newest-first
--      order without a filesort, and doubles as a covering index for COUNT(*).
CREATE TABLE IF NOT EXISTS submissions (
  id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  form_id         VARCHAR(128)    NOT NULL,
  idempotency_key VARCHAR(255)    NOT NULL,
  email           VARCHAR(320)    NOT NULL,
  data            JSON            NULL,
  created_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uq_submissions_idempotency_key (idempotency_key),
  KEY idx_submissions_form_created_id (form_id, created_at DESC, id DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Live hourly aggregations written by Apache Flink via JDBC upsert sink
--    - Composite PRIMARY KEY (form_id, window_start) allows Flink to execute
--      idempotent INSERT ... ON DUPLICATE KEY UPDATE statements so retries,
--      early-fire updates, and checkpoint replays never double-count rows.
CREATE TABLE IF NOT EXISTS form_hourly_counts (
  form_id          VARCHAR(128) NOT NULL,
  window_start     DATETIME(3)  NOT NULL,
  window_end       DATETIME(3)  NOT NULL,
  submission_count BIGINT       NOT NULL,
  updated_at       DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (form_id, window_start),
  KEY idx_hourly_window_start (window_start DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
