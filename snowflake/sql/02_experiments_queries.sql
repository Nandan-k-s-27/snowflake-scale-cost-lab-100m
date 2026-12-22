-- ============================================================================
-- 02_experiments_queries.sql
-- All 5 Snowflake Scale & Cost Lab benchmark queries + QUERY_HISTORY and
-- WAREHOUSE_METERING_HISTORY capture.
--
-- Cache hygiene note:
--   USE_CACHED_RESULT = FALSE disables Snowflake's 24h Result Cache only.
--   To also cold-start the local SSD warehouse data cache between runs,
--   suspend & resume the warehouse before timing a cold micro-partition scan.
-- ============================================================================

ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 3600;
USE DATABASE SCALE_LAB_DB;
USE SCHEMA LAB;
ALTER SESSION SET USE_CACHED_RESULT = FALSE;

-- ----------------------------------------------------------------------------
-- Experiment 1: Naive Scan vs Clustered on (EVENT_DATE, TENANT_ID)
-- ----------------------------------------------------------------------------
USE WAREHOUSE LAB_SMALL_WH;

ALTER SESSION SET QUERY_TAG = 'lab_exp1_naive_unclustered';
SELECT
    EVENT_DATE,
    TENANT_ID,
    COUNT(*)                   AS EVENT_COUNT,
    SUM(REVENUE_MICROS) / 1e6  AS TOTAL_REVENUE_USD,
    AVG(LATENCY_MS)            AS AVG_LATENCY_MS
FROM FCT_EVENTS_UNCLUSTERED
WHERE EVENT_DATE BETWEEN '2026-11-01' AND '2026-11-03'
  AND TENANT_ID = 42
GROUP BY 1, 2
ORDER BY 1;

ALTER SESSION SET QUERY_TAG = 'lab_exp1_clustered';
SELECT
    EVENT_DATE,
    TENANT_ID,
    COUNT(*)                   AS EVENT_COUNT,
    SUM(REVENUE_MICROS) / 1e6  AS TOTAL_REVENUE_USD,
    AVG(LATENCY_MS)            AS AVG_LATENCY_MS
FROM FCT_EVENTS_CLUSTERED
WHERE EVENT_DATE BETWEEN '2026-11-01' AND '2026-11-03'
  AND TENANT_ID = 42
GROUP BY 1, 2
ORDER BY 1;

-- Inspect micro-partition depth & overlap (also check whale key vs standard key)
SELECT SYSTEM$CLUSTERING_INFORMATION('FCT_EVENTS_UNCLUSTERED', '(EVENT_DATE, TENANT_ID)');
SELECT SYSTEM$CLUSTERING_INFORMATION('FCT_EVENTS_CLUSTERED',   '(EVENT_DATE, TENANT_ID)');

-- ----------------------------------------------------------------------------
-- Experiment 2: 10,000 Small Files vs 100 Compacted Files COPY INTO
-- Upload files first via SnowSQL:
--   PUT file://<absolute-run-path>/data/small_files/*.parquet @STG_10K_SMALL_FILES AUTO_COMPRESS=FALSE PARALLEL=8;
--   PUT file://<absolute-run-path>/data/compacted/*.parquet   @STG_100_COMPACTED   AUTO_COMPRESS=FALSE PARALLEL=8;
-- ----------------------------------------------------------------------------
ALTER SESSION SET QUERY_TAG = 'lab_exp2_copy_10k_small';
COPY INTO FCT_FROM_SMALL_FILES
FROM @STG_10K_SMALL_FILES
FILE_FORMAT = (FORMAT_NAME = 'PARQUET_ZSTD_FF')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

ALTER SESSION SET QUERY_TAG = 'lab_exp2_copy_100_compacted';
COPY INTO FCT_FROM_COMPACTED
FROM @STG_100_COMPACTED
FILE_FORMAT = (FORMAT_NAME = 'PARQUET_ZSTD_FF')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- Parity check: row counts and revenue sums must match identically
SELECT 'small' AS VARIANT, COUNT(*) AS ROW_COUNT, SUM(REVENUE_MICROS) AS SUM_REV FROM FCT_FROM_SMALL_FILES
UNION ALL
SELECT 'compacted', COUNT(*), SUM(REVENUE_MICROS) FROM FCT_FROM_COMPACTED;

-- ----------------------------------------------------------------------------
-- Experiment 3: 1x X-Large (16 cr/hr) vs 4x Concurrent Smalls (8 cr/hr peak)
-- Run 8 concurrent sessions (e.g. via SnowSQL/Python ThreadPoolExecutor)
-- against LAB_XLARGE_WH first, then against LAB_SMALL_MCW (MAX_CLUSTER_COUNT=4).
-- ----------------------------------------------------------------------------
-- USE WAREHOUSE LAB_XLARGE_WH;
-- ALTER SESSION SET QUERY_TAG = 'lab_exp3_xlarge_batch';
-- (execute 8 date-sliced BI queries concurrently across 8 sessions)
-- ALTER WAREHOUSE LAB_XLARGE_WH SUSPEND;
--
-- USE WAREHOUSE LAB_SMALL_MCW;
-- ALTER SESSION SET QUERY_TAG = 'lab_exp3_4x_small_mcw_batch';
-- (execute identical 8 date-sliced BI queries concurrently across 8 sessions)
-- ALTER WAREHOUSE LAB_SMALL_MCW SUSPEND;

-- ----------------------------------------------------------------------------
-- Experiment 4: 60s Auto-Suspend vs 600s Auto-Suspend
-- Replay the identical 24h query trace against LAB_SMALL_WH (AUTO_SUSPEND=60)
-- and LAB_TEN_MIN_SUSPEND_WH (AUTO_SUSPEND=600), then compare metered credits.
-- Note: ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY has 45m-3h latency.
-- ----------------------------------------------------------------------------
SELECT
    WAREHOUSE_NAME,
    DATE_TRUNC('day', START_TIME)              AS DAY,
    SUM(CREDITS_USED)                          AS TOTAL_CREDITS,
    SUM(CREDITS_USED_COMPUTE)                  AS COMPUTE_CREDITS,
    SUM(CREDITS_USED_CLOUD_SERVICES)           AS CLOUD_SERVICES_CREDITS
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE WAREHOUSE_NAME IN ('LAB_SMALL_WH', 'LAB_XLARGE_WH', 'LAB_SMALL_MCW', 'LAB_TEN_MIN_SUSPEND_WH')
  AND START_TIME >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2
ORDER BY 2 DESC, 1;

-- ----------------------------------------------------------------------------
-- Experiment 5: Skew (tenant_id = 1 holds ~40% = ~40M rows)
-- Naive full-partition sort vs Salted 32-Way Two-Stage Top-K via MAX_BY.
--
-- Tie-breaker note:
--   REVENUE_MICROS only spans 499,000 values across 40M rows (~80 ties per value
--   for tenant_id = 1!). Passing bare REVENUE_MICROS to MAX_BY causes non-deterministic
--   tie mismatches against ORDER BY REVENUE_MICROS DESC, EVENT_ID ASC.
--   Packing (REVENUE_MICROS * 10^12 + (10^12 - EVENT_ID)) into NUMBER(38,0)
--   preserves exact tie-breaking for all EVENT_ID in [0, 999,999,999,999].
-- ----------------------------------------------------------------------------
USE WAREHOUSE LAB_SMALL_WH;

ALTER SESSION SET QUERY_TAG = 'lab_exp5_skew_naive';
CREATE TEMP TABLE EXP5_NAIVE_OUT AS
WITH ranked AS (
    SELECT
        f.TENANT_ID,
        f.EVENT_ID,
        f.REVENUE_MICROS,
        ROW_NUMBER() OVER (
            PARTITION BY f.TENANT_ID
            ORDER BY f.REVENUE_MICROS DESC, f.EVENT_ID ASC
        ) AS RN
    FROM FCT_EVENTS_CLUSTERED AS f
)
SELECT
    r.TENANT_ID,
    d.TIER,
    r.EVENT_ID,
    r.REVENUE_MICROS
FROM ranked AS r
INNER JOIN DIM_TENANTS AS d
    ON r.TENANT_ID = d.TENANT_ID
WHERE r.RN <= 3;

ALTER SESSION SET QUERY_TAG = 'lab_exp5_skew_topk_salted';
CREATE TEMP TABLE EXP5_SALTED_OUT AS
WITH salted_topk AS (
    SELECT
        TENANT_ID,
        ABS(MOD(EVENT_ID, 32)) AS SALT_BUCKET,
        MAX_BY(
            OBJECT_CONSTRUCT('event_id', EVENT_ID, 'rev', REVENUE_MICROS),
            REVENUE_MICROS::NUMBER(38, 0) * 1000000000000
                + (1000000000000 - EVENT_ID::NUMBER(38, 0)),
            3
        ) AS TOP3_BUCKET
    FROM FCT_EVENTS_CLUSTERED
    GROUP BY 1, 2
),
flattened AS (
    SELECT
        s.TENANT_ID,
        f.VALUE:event_id::NUMBER(38, 0) AS EVENT_ID,
        f.VALUE:rev::NUMBER(38, 0)      AS REVENUE_MICROS
    FROM salted_topk AS s,
        LATERAL FLATTEN(INPUT => s.TOP3_BUCKET) AS f
)
SELECT
    fl.TENANT_ID,
    d.TIER,
    fl.EVENT_ID,
    fl.REVENUE_MICROS
FROM flattened AS fl
INNER JOIN DIM_TENANTS AS d
    ON fl.TENANT_ID = d.TENANT_ID
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY fl.TENANT_ID
    ORDER BY fl.REVENUE_MICROS DESC, fl.EVENT_ID ASC
) <= 3;

-- Bidirectional parity check (must return 0 rows!)
(SELECT * FROM EXP5_NAIVE_OUT EXCEPT SELECT * FROM EXP5_SALTED_OUT)
UNION ALL
(SELECT * FROM EXP5_SALTED_OUT EXCEPT SELECT * FROM EXP5_NAIVE_OUT);

-- ----------------------------------------------------------------------------
-- Collect bytes scanned, partitions pruned, wall time & spill from QUERY_HISTORY
-- (Excludes this QUERY_HISTORY lookup itself)
-- ----------------------------------------------------------------------------
SELECT
    QUERY_TAG,
    WAREHOUSE_NAME,
    WAREHOUSE_SIZE,
    ROUND(TOTAL_ELAPSED_TIME / 1000.0, 2) AS WALL_TIME_SEC,
    BYTES_SCANNED,
    BYTES_SPILLED_TO_LOCAL_STORAGE,
    BYTES_SPILLED_TO_REMOTE_STORAGE,
    PARTITIONS_SCANNED,
    PARTITIONS_TOTAL,
    CREDITS_USED_CLOUD_SERVICES
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(
    END_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP()),
    RESULT_LIMIT => 1000
))
WHERE QUERY_TAG LIKE 'lab_exp%'
  AND QUERY_TEXT NOT LIKE '%INFORMATION_SCHEMA.QUERY_HISTORY%'
ORDER BY START_TIME DESC;

-- Optional cost-of-clustering guardrail (if you ever enable Automatic Clustering)
-- SELECT
--     TABLE_NAME,
--     SUM(CREDITS_USED) AS RECLUSTERING_CREDITS
-- FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
-- WHERE START_TIME >= DATEADD('day', -7, CURRENT_TIMESTAMP())
-- GROUP BY 1;

ALTER SESSION UNSET QUERY_TAG, USE_CACHED_RESULT, STATEMENT_TIMEOUT_IN_SECONDS;
