# 100M-Row Scale & Cost Lab Benchmarks (`BENCHMARKS.md`)

Measured empirically on a **100,000,000-row** fact dataset (`fct_events`, 90 days, 500 tenants, with **40.0% skew on `tenant_id = 1`** = `40,000,000` rows).

> **Measurement Scope:** Wall time, Parquet pruning, footer overhead, and temp disk spill are **measured locally** using DuckDB + ZSTD Parquet (`memory_limit='450MB'`, `threads=4`). Snowflake credits are **modeled** using Snowflake's published virtual warehouse rates (`SMALL=2 cr/hr`, `X-LARGE=16 cr/hr`, 60s minimum charge per resume, per-second billing thereafter). Execute `snowflake/sql/01_setup_100m_fact_table.sql` and `02_experiments_queries.sql` inside a Snowflake trial to replace modeled credits with live `WAREHOUSE_METERING_HISTORY` numbers.

## Consolidated Results Table (Bytes Scanned, Wall Time, Credits)

| Experiment | Variant | Bytes Scanned (Compressed) | Wall / Billed Time (s) | Modeled Snowflake Credits | Notes |
| :--- | :--- | ---: | ---: | ---: | :--- |
| Exp 1: Clustering | Naive Unclustered Scan | 601.44 MB | 3.8952s | 0.00216 | 200/200 row groups; projected compressed (uncomp=2,020.1 MB) |
| Exp 1: Clustering | Clustered (event_date, tenant_id) | 15.46 MB | 0.1159s | 0.00006 | 7/216 row groups (97.43% pruned; 33.61x faster) |
| Exp 2: File Compaction | 10,000 Small Files | 934.78 MB | 12.3853s | 0.00688 | 10,000 footers (avg 95.7 KB/file; 1.08% metadata overhead) |
| Exp 2: File Compaction | 100 Compacted Files | 633.64 MB | 2.7692s | 0.00154 | avg 6.34 MB/file; 0.02% overhead (4.47x faster) |
| Exp 3: Concurrency & Sizing | 1x X-Large Warehouse (16 cr/hr) | 129.72 MB | 1.4500s | 0.26667 | 8 BI queries (49d); 60s min floor (warm=0.00644 cr) |
| Exp 3: Concurrency & Sizing | 4x Concurrent Smalls (8 cr/hr peak) | 129.72 MB | 2.1345s | 0.13333 | Balanced round-robin; worker max=1.92s; 60s min floor (warm=0.00356 cr) |
| Exp 4: Auto-Suspend (24h trace) | 10-Minute Auto-Suspend (600s) | N/A (24h trace) | 41517.0000s | 23.06500 | 57 resumes, 94.77% idle billing waste |
| Exp 4: Auto-Suspend (24h trace) | 60-Second Auto-Suspend (60s) | N/A (24h trace) | 7212.0000s | 4.00670 | 84 resumes, 82.63% fewer credits/day |
| Exp 5: 40% Skew Top-K Window | Naive PARTITION BY tenant_id Sort | 652.85 MB | 102.8802s | 0.05716 | tenant 1 = 40,000,000 rows (40.0%); peak spill=2,461.50 MB; 1,500 rows verified |
| Exp 5: 40% Skew Top-K Window | Bounded Top-K Heap + Post-Join | 652.85 MB | 12.3689s | 0.00687 | O(N log K) Top-3 heap (8.32x faster); spill=0.00 MB; 1,500/1,500 exact parity |
| Exp 5: 40% Skew Top-K Window | Salted 32-Way Two-Stage Top-K | 652.85 MB | 13.3037s | 0.00739 | 32 salt buckets for MPP skew (7.73x faster); spill=0.00 MB; 1,500/1,500 exact parity |

## Auto-Suspend Sensitivity Curve (Exp 4, 24h Workload Trace, `SMALL` = 2 cr/hr)

| Auto-Suspend | Resumes (Cold Starts) | Active Busy (s) | Idle Billed (s) | Min-Charge Pad (s) | Total Billed (s) | Credits / Day | Idle Waste % |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `60s` | 84 | 2,172.0 | 5,040.0 | 0.0 | 7,212.0 | 4.0067 | 69.88% |
| `120s` | 84 | 2,172.0 | 10,080.0 | 0.0 | 12,252.0 | 6.8067 | 82.27% |
| `300s` | 60 | 2,172.0 | 21,600.0 | 0.0 | 23,772.0 | 13.2067 | 90.86% |
| `600s` | 57 | 2,172.0 | 39,345.0 | 0.0 | 41,517.0 | 23.0650 | 94.77% |
| Disabled (`NULL` / `0`) | 1 | 2,172.0 | 84,108.0 | 0.0 | 86,280.0 | 47.9333 | 97.48% |

## Columnar Compression Trade-off (Exp 1: Why Clustered Disk Size Grew)

Clustering by `(event_date, tenant_id)` changed total Parquet disk size from **832.58 MiB** to **953.39 MiB** (**+14.51%**). Sorting on query keys collapsed `event_date` and `tenant_id` to near-zero bytes while breaking sequential/cyclic locality on `event_id` and `region_code`:

| Column | Unclustered (MiB) | Clustered (MiB) | Delta (MiB) |
| :--- | ---: | ---: | ---: |
| `event_id` | 96.86 | 345.08 | +248.22 |
| `event_date` | 83.88 | 0.01 | -83.87 |
| `tenant_id` | 77.69 | 0.23 | -77.46 |
| `campaign_id` | 132.31 | 132.37 | +0.06 |
| `region_code` | 0.03 | 33.86 | +33.83 |
| `latency_ms` | 132.30 | 132.36 | +0.06 |
| `revenue_micros` | 307.57 | 307.54 | -0.03 |

## Failure Story (What Broke, How I Noticed, What I Changed, What Now Catches It)

- **What broke:** Three real bugs surfaced when hardening the benchmark for exact parity and honest accounting: (1) in `02_experiments_queries.sql`, `MAX_BY(..., REVENUE_MICROS, 3)` dropped the `EVENT_ID ASC` tie-breaker even though `tenant_id = 1` has **79 tied rows** at `revenue_micros = 499,999`; (2) Exp 1 reported uncompressed row-group bytes (`rg.total_byte_size`) while Exp 2/3/5 reported compressed on-disk bytes, inflating the naive baseline ~2.4x; and (3) Exp 3 estimated bytes scanned as `39/90` instead of the actual `49/90` days queried, and `build_small_files_vs_compacted` silently dropped remainder rows on non-divisible counts.
- **How I noticed:** Inspecting Parquet column-chunk metadata showed Exp 1's reported scan exceeded the entire file size on disk, and checking `tenant_id = 1`'s max revenue group exposed dozens of ties where `MAX_BY` without a tie-breaker returns arbitrary rows instead of matching `ROW_NUMBER() ORDER BY revenue_micros DESC, event_id ASC`.
- **What I changed:** Switched Exp 1 & Exp 3 to projected compressed row-group bytes (matching Snowflake `BYTES_SCANNED`), packed `(REVENUE_MICROS * 10^12 + (10^12 - EVENT_ID))` into `NUMBER(38,0)` in Snowflake `MAX_BY` (and added a salted 32-way DuckDB variant), expanded Exp 5 parity checks from `LIMIT 15` to **all** output rows, fixed `min_charge_padding_seconds` and overlapping-query active time in the billing simulator, and fixed remainder-safe splitting in the dataset builder.
- **What now catches it:** Automated tests in `tests/test_lab.py` verify full-output parity (with deliberate duplicate-revenue tie-break rows across all 3 Exp 5 variants), non-divisible prime file counts, overlapping billing intervals, compressed-vs-uncompressed byte invariants, and static Snowflake SQL guardrails (plus the bidirectional `EXCEPT` diff query in `02_experiments_queries.sql`).

## Experiment Telemetry Summary

```json
{
  "build_clustering": {
    "total_rows": 100000000,
    "unclustered_files": 20,
    "clustered_files": 18,
    "unclustered_size_mb": 832.58,
    "clustered_size_mb": 953.39,
    "reused_existing": true
  },
  "build_compaction": {
    "small_files_created": 10000,
    "compacted_files_created": 100,
    "small_total_rows": 100000000,
    "compacted_total_rows": 100000000,
    "rows_per_small_file": 10000.0,
    "rows_per_compacted_file": 1000000.0,
    "small_total_mb": 934.78,
    "compacted_total_mb": 633.64,
    "reused_existing": true,
    "small_files_cleaned_up": true
  },
  "exp1_clustering": {
    "unclustered_stats": {
      "total_row_groups": 200,
      "scanned_row_groups": 200,
      "total_bytes": 2118201884,
      "scanned_bytes": 2118201884,
      "total_compressed_bytes": 870981428,
      "scanned_compressed_bytes": 870981428,
      "total_projected_compressed_bytes": 630654712,
      "scanned_projected_compressed_bytes": 630654712
    },
    "clustered_stats": {
      "total_row_groups": 216,
      "scanned_row_groups": 7,
      "total_bytes": 1917546752,
      "scanned_bytes": 67340505,
      "total_compressed_bytes": 997672655,
      "scanned_compressed_bytes": 35041601,
      "total_projected_compressed_bytes": 461531432,
      "scanned_projected_compressed_bytes": 16208469
    },
    "whale_tenant_1_stats": {
      "total_row_groups": 216,
      "scanned_row_groups": 7,
      "total_bytes": 1917546752,
      "scanned_bytes": 67340505,
      "total_compressed_bytes": 997672655,
      "scanned_compressed_bytes": 35041601,
      "total_projected_compressed_bytes": 461531432,
      "scanned_projected_compressed_bytes": 16208469
    },
    "tail_tenant_450_stats": {
      "total_row_groups": 216,
      "scanned_row_groups": 4,
      "total_bytes": 1917546752,
      "scanned_bytes": 38479451,
      "total_compressed_bytes": 997672655,
      "scanned_compressed_bytes": 19913403,
      "total_projected_compressed_bytes": 461531432,
      "scanned_projected_compressed_bytes": 9261809
    },
    "pruned_projected_pct": 97.43,
    "unclustered_disk_mb": 832.58,
    "clustered_disk_mb": 953.39,
    "disk_size_delta_pct": 14.51,
    "unclustered_column_compressed_mb": {
      "event_id": 96.86,
      "event_date": 83.88,
      "tenant_id": 77.69,
      "campaign_id": 132.31,
      "region_code": 0.03,
      "latency_ms": 132.3,
      "revenue_micros": 307.57
    },
    "clustered_column_compressed_mb": {
      "event_id": 345.08,
      "event_date": 0.01,
      "tenant_id": 0.23,
      "campaign_id": 132.37,
      "region_code": 33.86,
      "latency_ms": 132.36,
      "revenue_micros": 307.54
    }
  },
  "exp2_compaction": {
    "small_files": 10000,
    "compacted_files": 100,
    "total_rows": 100000000,
    "speedup_x": 4.47,
    "small_overhead": {
      "file_count": 10000,
      "disk_bytes": 980183683,
      "column_compressed_bytes": 969633683,
      "metadata_overhead_bytes": 10550000,
      "metadata_overhead_pct": 1.08,
      "avg_file_size_kb": 95.72
    },
    "compacted_overhead": {
      "file_count": 100,
      "disk_bytes": 664422268,
      "column_compressed_bytes": 664314068,
      "metadata_overhead_bytes": 108200,
      "metadata_overhead_pct": 0.02,
      "avg_file_size_kb": 6488.5
    }
  },
  "exp3_concurrency": {
    "total_days_covered": 49,
    "xl_wall_sec": 1.45,
    "four_small_wall_sec": 2.1345,
    "worker_times": [
      1.9171,
      1.8841,
      1.8254,
      0.772
    ],
    "xl_cold_60s_credits": 0.266667,
    "four_small_cold_60s_credits": 0.133332,
    "xl_warm_credits": 0.006444,
    "four_small_warm_credits": 0.003555,
    "warm_savings_pct": 44.83,
    "cold_savings_pct": 50.0
  },
  "exp4_autosuspend": {
    "suspend_60s": {
      "auto_suspend_seconds": 60,
      "warehouse_size": "SMALL",
      "total_queries": 84,
      "resumes": 84,
      "active_compute_seconds": 2172.0,
      "query_seconds_sum": 2172.0,
      "idle_billed_seconds": 5040.0,
      "min_charge_padding_seconds": 0.0,
      "total_billed_seconds": 7212.0,
      "total_credits": 4.0067,
      "idle_waste_pct": 69.88
    },
    "suspend_600s": {
      "auto_suspend_seconds": 600,
      "warehouse_size": "SMALL",
      "total_queries": 84,
      "resumes": 57,
      "active_compute_seconds": 2172.0,
      "query_seconds_sum": 2172.0,
      "idle_billed_seconds": 39345.0,
      "min_charge_padding_seconds": 0.0,
      "total_billed_seconds": 41517.0,
      "total_credits": 23.065,
      "idle_waste_pct": 94.77
    },
    "sweep": [
      {
        "auto_suspend_seconds": 60,
        "warehouse_size": "SMALL",
        "total_queries": 84,
        "resumes": 84,
        "active_compute_seconds": 2172.0,
        "query_seconds_sum": 2172.0,
        "idle_billed_seconds": 5040.0,
        "min_charge_padding_seconds": 0.0,
        "total_billed_seconds": 7212.0,
        "total_credits": 4.0067,
        "idle_waste_pct": 69.88
      },
      {
        "auto_suspend_seconds": 120,
        "warehouse_size": "SMALL",
        "total_queries": 84,
        "resumes": 84,
        "active_compute_seconds": 2172.0,
        "query_seconds_sum": 2172.0,
        "idle_billed_seconds": 10080.0,
        "min_charge_padding_seconds": 0.0,
        "total_billed_seconds": 12252.0,
        "total_credits": 6.8067,
        "idle_waste_pct": 82.27
      },
      {
        "auto_suspend_seconds": 300,
        "warehouse_size": "SMALL",
        "total_queries": 84,
        "resumes": 60,
        "active_compute_seconds": 2172.0,
        "query_seconds_sum": 2172.0,
        "idle_billed_seconds": 21600.0,
        "min_charge_padding_seconds": 0.0,
        "total_billed_seconds": 23772.0,
        "total_credits": 13.2067,
        "idle_waste_pct": 90.86
      },
      {
        "auto_suspend_seconds": 600,
        "warehouse_size": "SMALL",
        "total_queries": 84,
        "resumes": 57,
        "active_compute_seconds": 2172.0,
        "query_seconds_sum": 2172.0,
        "idle_billed_seconds": 39345.0,
        "min_charge_padding_seconds": 0.0,
        "total_billed_seconds": 41517.0,
        "total_credits": 23.065,
        "idle_waste_pct": 94.77
      },
      {
        "auto_suspend_seconds": null,
        "warehouse_size": "SMALL",
        "total_queries": 84,
        "resumes": 1,
        "active_compute_seconds": 2172.0,
        "query_seconds_sum": 2172.0,
        "idle_billed_seconds": 84108.0,
        "min_charge_padding_seconds": 0.0,
        "total_billed_seconds": 86280.0,
        "total_credits": 47.9333,
        "idle_waste_pct": 97.48
      }
    ],
    "savings_pct": 82.63
  },
  "exp5_skew": {
    "top_whale_tenant": 1,
    "total_rows": 100000000,
    "whale_rows": 40000000,
    "whale_share_pct": 40.0,
    "verified_output_rows": 1500,
    "top_revenue_value": 499999,
    "top_revenue_tie_count_tenant_1": 79,
    "speedup_x": 8.32,
    "salted_speedup_x": 7.73,
    "naive_spill_peak_mb": 2461.5,
    "heap_spill_peak_mb": 0.0,
    "salted_spill_peak_mb": 0.0
  }
}
```
