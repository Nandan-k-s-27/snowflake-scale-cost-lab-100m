-- ============================================================================
-- 01_setup_100m_fact_table.sql
-- Provisions 100,000,000-row fact tables (unclustered vs clustered) with
-- ~40% tenant skew (tenant_id = 1 holds ~40M rows), trial cost guardrails,
-- and staging objects for Experiment 2 (10k small files vs 100 compacted).
-- ============================================================================

-- Run once with a dedicated provisioning role in an isolated account.
-- Stop on the first error. Existing object names indicate a collision.
ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 3600;

-- Optional trial safety guardrail (uncomment & adjust before running on a trial)
-- CREATE RESOURCE MONITOR SCALE_LAB_MONITOR
--     WITH CREDIT_QUOTA = 25
--     FREQUENCY = MONTHLY
--     START_TIMESTAMP = IMMEDIATELY
--     TRIGGERS
--         ON 50 PERCENT DO NOTIFY
--         ON 80 PERCENT DO NOTIFY
--         ON 95 PERCENT DO SUSPEND
--         ON 100 PERCENT DO SUSPEND_IMMEDIATE;

CREATE DATABASE SCALE_LAB_DB
    COMMENT = '100M-row Scale & Cost Lab benchmark database';
CREATE SCHEMA SCALE_LAB_DB.LAB;

CREATE WAREHOUSE LAB_SMALL_WH
    WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Baseline Small warehouse (2 cr/hr, 60s auto-suspend)';

CREATE WAREHOUSE LAB_XLARGE_WH
    WAREHOUSE_SIZE = 'X-LARGE'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Bulk-load & Exp 3 X-Large comparison warehouse (16 cr/hr)';

CREATE WAREHOUSE LAB_SMALL_MCW
    WAREHOUSE_SIZE = 'SMALL'
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 4
    SCALING_POLICY = 'STANDARD'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Exp 3 multi-cluster Small warehouse (2..8 cr/hr peak)';

CREATE WAREHOUSE LAB_TEN_MIN_SUSPEND_WH
    WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 600
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Exp 4 10-minute auto-suspend baseline (2 cr/hr)';

USE DATABASE SCALE_LAB_DB;
USE SCHEMA LAB;

-- 100M-row source table in random ingestion order (poor micro-partition pruning)
-- Note: SEQ8() is parallel and may contain gaps under multi-node generation
-- (far faster than single-partition ROW_NUMBER() OVER (ORDER BY NULL) on 100M rows).
-- ABS(MOD(HASH(...), N)) avoids INT64_MIN overflow from ABS(HASH(...)).
-- Validation query at the bottom confirms MAX_EVENT_ID < 10^12 for Exp 5's MAX_BY key.
USE WAREHOUSE LAB_XLARGE_WH;

CREATE TABLE FCT_EVENTS_UNCLUSTERED AS
SELECT
    SEQ8() + 1                                                         AS EVENT_ID,
    DATEADD('day', UNIFORM(0, 89, RANDOM(42)), TO_DATE('2026-09-01'))  AS EVENT_DATE,
    IFF(
        ABS(MOD(SEQ8(), 10)) < 4,
        1,
        2 + ABS(MOD(HASH(SEQ8()), 499))
    )                                                                  AS TENANT_ID,
    1 + ABS(MOD(HASH(SEQ8() + 17), 2000))                              AS CAMPAIGN_ID,
    1 + ABS(MOD(SEQ8(), 6))                                            AS REGION_CODE,
    10 + ABS(MOD(HASH(SEQ8() + 31), 1990))                             AS LATENCY_MS,
    1000 + ABS(MOD(HASH(SEQ8() + 59), 499000))                         AS REVENUE_MICROS
FROM TABLE(GENERATOR(ROWCOUNT => 100000000));

-- Identical 100M rows explicitly clustered on (EVENT_DATE, TENANT_ID).
-- Note: CTAS ORDER BY provides one-time clustering without Automatic Clustering
-- serverless credit burn; monitor SYSTEM$CLUSTERING_INFORMATION after DML churn.
CREATE TABLE FCT_EVENTS_CLUSTERED
AS
SELECT *
FROM FCT_EVENTS_UNCLUSTERED
ORDER BY EVENT_DATE, TENANT_ID;

-- Small dimension table for skew join benchmark
CREATE TABLE DIM_TENANTS AS
SELECT
    ID AS TENANT_ID,
    'Tenant_' || LPAD(ID::VARCHAR, 3, '0') AS TENANT_NAME,
    IFF(ID = 1, 'enterprise_whale', 'standard') AS TIER
FROM (SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS ID FROM TABLE(GENERATOR(ROWCOUNT => 500)));

-- Staging objects for Experiment 2 (10,000 small Parquet files vs 100 compacted)
CREATE FILE FORMAT PARQUET_ZSTD_FF
    TYPE = PARQUET
    COMPRESSION = ZSTD;

CREATE STAGE STG_10K_SMALL_FILES FILE_FORMAT = PARQUET_ZSTD_FF;
CREATE STAGE STG_100_COMPACTED   FILE_FORMAT = PARQUET_ZSTD_FF;

CREATE TABLE FCT_FROM_SMALL_FILES (
    EVENT_ID       NUMBER(38, 0),
    EVENT_DATE     DATE,
    TENANT_ID      NUMBER(38, 0),
    REVENUE_MICROS NUMBER(38, 0)
);

CREATE TABLE FCT_FROM_COMPACTED LIKE FCT_FROM_SMALL_FILES;

-- Sanity-check generated row count, whale skew %, and date range before spending more credits
SELECT
    COUNT(*)                                                                  AS TOTAL_ROWS,
    COUNT(DISTINCT TENANT_ID)                                                 AS DISTINCT_TENANTS,
    SUM(IFF(TENANT_ID = 1, 1, 0))                                             AS WHALE_ROWS,
    ROUND(100.0 * SUM(IFF(TENANT_ID = 1, 1, 0)) / NULLIF(COUNT(*), 0), 2)     AS WHALE_SHARE_PCT,
    MIN(EVENT_DATE)                                                           AS MIN_DATE,
    MAX(EVENT_DATE)                                                           AS MAX_DATE,
    MIN(EVENT_ID)                                                             AS MIN_EVENT_ID,
    MAX(EVENT_ID)                                                             AS MAX_EVENT_ID
FROM FCT_EVENTS_CLUSTERED;

-- Explicitly suspend the X-Large build warehouse immediately so it stops burning 16 cr/hr
ALTER WAREHOUSE LAB_XLARGE_WH SUSPEND;
USE WAREHOUSE LAB_SMALL_WH;
