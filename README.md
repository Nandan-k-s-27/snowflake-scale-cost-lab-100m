# Snowflake Scale & Cost Lab (100M-Row Benchmark Suite)

Empirical scale, storage compaction, concurrency sizing, auto-suspend billing, and data skew lab executed on an actual **100,000,000-row** fact table (`fct_events`) with **40% skew on `tenant_id = 1` (40M rows)**.

> **Scope & Honesty Note:** Physical pruning, Parquet metadata/footer overhead, wall time, and temp disk spill are **measured locally** in DuckDB + ZSTD Parquet (`memory_limit='450MB'`, `threads=4`). Virtual warehouse credits are **modeled** with Snowflake's published billing rules (`SMALL=2 cr/hr`, `X-LARGE=16 cr/hr`, 60s minimum charge per resume, per-second thereafter). Trial-ready Snowflake SQL scripts under [`snowflake/sql/`](snowflake/sql/) reproduce all 5 experiments and capture live `QUERY_HISTORY` + `WAREHOUSE_METERING_HISTORY` credits.

---

## Five Measured Experiments

1. **Clustering (`CLUSTER BY (event_date, tenant_id)`) vs Naive Scan**: Measures projected compressed Parquet row-group / Snowflake micro-partition pruning (plus the per-column compression trade-off and boundary-crossing min/max collapse on whale vs tail tenants).
2. **10,000 Small Files vs 100 Compacted Files**: Materializes 10,000 individual 10k-row Parquet files (100M rows) vs 100 compacted 1M-row ZSTD files to quantify measured footer/metadata overhead and scan time.
3. **1x X-Large Warehouse (16 cr/hr) vs 4x Concurrent Smalls (8 cr/hr peak)**: Compares single-warehouse queuing against balanced round-robin multi-cluster Small execution on an 8-query BI workload (49 distinct days), reporting **both** cold-start 60s-floor credits and amortized warm credits.
4. **60-Second Auto-Suspend vs 10-Minute (600s) Auto-Suspend**: Simulates a 24-hour workload trace (84 queries: 24 hourly dbt + 48 15-min BI + 12 ad-hoc) plus a sensitivity sweep (`60s`, `120s`, `300s`, `600s`, disabled) using Snowflake's 60s minimum-charge and interval-merged active-time accounting.
5. **40% Data Skew Fix (`tenant_id = 1` = 40M rows)**: Benchmarks naive `ROW_NUMBER() OVER (PARTITION BY tenant_id ...)` full-partition sort (tracking peak disk spill) against **bounded Top-K heap (`max(..., 3)`)** and **salted 32-way two-stage Top-K** (mirroring Snowflake `MAX_BY` with a composite tie-break key) with **exact parity verified across all 1,500 output rows**.

---

## Artifacts & Execution

- **Measured Results & Failure Story**: [`BENCHMARKS.md`](BENCHMARKS.md)
- **Engineering Decision Log & Trade-offs**: [`DECISION_LOG.md`](DECISION_LOG.md)
- **Snowflake Production SQL**: [`snowflake/sql/01_setup_100m_fact_table.sql`](snowflake/sql/01_setup_100m_fact_table.sql) & [`02_experiments_queries.sql`](snowflake/sql/02_experiments_queries.sql)

```bash
# Windows (.venv) — build full 100M-row dataset, run all 5 experiments, regenerate reports
.venv/Scripts/python.exe scripts/run_all_experiments.py --rows 100000000

# Reuse existing 100M unclustered/clustered data (small_files are rebuilt if cleaned up)
.venv/Scripts/python.exe scripts/run_all_experiments.py --rows 100000000 --skip-build

# Run unit & integration suite
.venv/Scripts/python.exe -m pytest
```
