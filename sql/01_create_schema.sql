-- ============================================================
-- Toll traffic streaming pipeline: target database and table
-- Safe to run more than once. The README shows how to run it.
-- ============================================================

CREATE DATABASE IF NOT EXISTS tolldata;
USE tolldata;

-- One row = one vehicle passing one toll plaza (schema from the course)
CREATE TABLE IF NOT EXISTS livetolldata (
    timestamp      DATETIME,
    vehicle_id     INT,
    vehicle_type   CHAR(15),
    toll_plaza_id  SMALLINT,
    -- Speeds up the per-plaza / per-time analysis queries in
    -- 02_analysis_queries.sql once the table grows. It is part of the table
    -- because MySQL has no CREATE INDEX IF NOT EXISTS.
    INDEX idx_plaza_time (toll_plaza_id, timestamp)
);
