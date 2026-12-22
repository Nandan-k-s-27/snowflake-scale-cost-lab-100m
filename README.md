# Snowflake Scale & Cost Lab (100M-Row Benchmark Suite)

Empirical scale, storage compaction, concurrency sizing, auto-suspend billing, and data skew lab executed on an actual **100,000,000-row** fact table (`fct_events`) with **40% skew on `tenant_id = 1` (40M rows)**.

> **Scope & Honesty Note:** Physical pruning, Parquet metadata/footer overhead, wall time, and temp disk spill are **measured locally** in DuckDB + ZSTD Parquet (`memory_limit='450MB'`, `threads=4`). Virtual warehouse credits are **modeled** with Snowflake's published billing rules (`SMALL=2 cr/hr`, `X-LARGE=16 cr/hr`, 60s minimum charge per resume, per-second thereafter). The [Snowflake scripts](snowflake/sql/) support separate live validation. Experiments 3 and 4 require manual workload replay.

## Install and run

Use Python 3.11 or 3.12 in a virtual environment. From the repository root run the following commands, substituting `.venv\Scripts\Activate.ps1` for the activation line in PowerShell.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install ".[dev]"
python -m pytest
scale-lab --rows 200000 --small-files 200 --compacted-files 4
```

The smoke run executes all five experiments. For the full benchmark use the following commands.

```bash
scale-lab --rows 100000000 --keep-small-files --output-dir runs
scale-lab --rows 100000000 --skip-build --output-dir runs
```

The checkout wrapper `python scripts/run_all_experiments.py` accepts the same flags. With no arguments both commands run **100 million rows**. Choose file counts so that `1 <= compacted files <= small files <= rows`.

## Operating the runner

- Each success publishes a new `runs/run-<UTC timestamp>-<id>/` directory containing `data/`, both Markdown reports and `results.json`. Progress goes to stderr. Stdout contains one JSON result with the absolute `run_dir`. Treat a nonzero exit as failure.
- Use a trusted local output directory. The runner verifies SHA-256 checksums of copied Parquet files before reuse. The manifest detects accidental corruption. It must be protected alongside the data. `--skip-build` selects the latest compatible run by start time, matching row and file counts, layout version and engine versions. Legacy `data/` and checked-in reports remain untouched. Without a match it builds from scratch.
- Small files are discarded by default after measurement. When absent on reuse, both compaction layouts are regenerated. Pass `--keep-small-files` for uploads or repeated measurements.
- Budget disk space for previous runs, another full copy and temporary spill. Retention is manual. DuckDB's 450 MB setting applies per connection, with four concurrent workers in experiment 3. Arrow and NumPy also allocate memory proportional to rows per compacted file. Avoid overlapping timed runs on the same host.
- On failure inspect stderr and available disk space. Retry without `--skip-build` if verification failed. A hard kill can leave a hidden `.building-*` directory. Only remove it after confirming the process stopped. Archive or remove old completed runs according to your retention policy.

## Snowflake validation

Use an isolated account and dedicated sessions. Review the proposed warehouse sizes, configure a budget monitor with your administrator and check that the lab object names are unused. The local CLI never connects to Snowflake.

1. Execute [setup](snowflake/sql/01_setup_100m_fact_table.sql) once with a provisioning role allowed to create the lab database and warehouses. Stop on the first SQL error. Inspect partial resources before retrying. The setup uses a one-time sorted table and sets a one-hour statement timeout.
2. Confirm 100 million rows, 500 tenants and event IDs below 10^12. Upload the retained Parquet layouts to their respective empty stages using the PUT templates in [experiments](snowflake/sql/02_experiments_queries.sql). Run the COPY steps once into empty targets. Verify both counts and revenue totals.
3. Use a role with access to the lab objects and required history views. For experiment 3 launch eight concurrent sessions per warehouse using the date ranges in `run_exp3_warehouse_concurrency`. For experiment 4 replay the schedule in `build_realistic_24h_schedule` against each warehouse. Isolate the metering window from other work. Experiment 5 should return an empty parity diff.
4. On completion or error, suspend active lab warehouses, end the dedicated sessions and review metering. Remove lab resources when no longer required. No automated teardown runs.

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
