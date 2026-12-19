"""CLI runner executing the 100M-row build & all 5 scale/cost experiments."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path
from typing import Any

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lab.dataset_builder import (  # noqa: E402
    build_small_files_vs_compacted,
    build_unclustered_and_clustered,
)
from lab.experiments import (  # noqa: E402
    BenchmarkRow,
    run_exp1_clustering,
    run_exp2_compaction,
    run_exp3_warehouse_concurrency,
    run_exp4_autosuspend,
    run_exp5_data_skew,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _dir_parquet_stats(parquet_dir: Path) -> tuple[int, int, int]:
    """Return (file_count, total_rows, total_disk_bytes) for *.parquet in parquet_dir."""
    if not parquet_dir.exists():
        return 0, 0, 0
    files = list(parquet_dir.glob("*.parquet"))
    if not files:
        return 0, 0, 0
    total_bytes = sum(p.stat().st_size for p in files)
    glob_path = (parquet_dir / "*.parquet").as_posix()
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET threads=4;")
        total_rows = int(
            conn.execute(f"SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata('{glob_path}')").fetchone()[0]
        )
    finally:
        conn.close()
    return len(files), total_rows, total_bytes


def _fmt_label(total_rows: int) -> str:
    if total_rows >= 1_000_000 and total_rows % 1_000_000 == 0:
        return f"{total_rows // 1_000_000}M-Row"
    return f"{total_rows:,}-Row"


def _fmt_suspend(val: int | None) -> str:
    if val is None or val == 0:
        return "Disabled (`NULL` / `0`)"
    return f"`{val}s`"


def write_reports(
    rows: list[BenchmarkRow],
    meta: dict[str, Any],
    total_rows: int,
    out_dir: Path,
) -> None:
    label = _fmt_label(total_rows)
    exp1 = meta["exp1_clustering"]
    exp2 = meta["exp2_compaction"]
    exp3 = meta["exp3_concurrency"]
    exp4 = meta["exp4_autosuspend"]
    exp5 = meta["exp5_skew"]

    benchmarks_md = [
        f"# {label} Scale & Cost Lab Benchmarks (`BENCHMARKS.md`)",
        "",
        (
            f"Measured empirically on a **{total_rows:,}-row** fact dataset (`fct_events`, 90 days, 500 tenants, "
            f"with **{exp5['whale_share_pct']}% skew on `tenant_id = 1`** = `{exp5['whale_rows']:,}` rows)."
        ),
        "",
        "> **Measurement Scope:** Wall time, Parquet pruning, footer overhead, and temp disk spill are **measured locally** "
        "using DuckDB + ZSTD Parquet (`memory_limit='450MB'`, `threads=4`). Snowflake credits are **modeled** using "
        "Snowflake's published virtual warehouse rates (`SMALL=2 cr/hr`, `X-LARGE=16 cr/hr`, 60s minimum charge per resume, "
        "per-second billing thereafter). Execute `snowflake/sql/01_setup_100m_fact_table.sql` and `02_experiments_queries.sql` "
        "inside a Snowflake trial to replace modeled credits with live `WAREHOUSE_METERING_HISTORY` numbers.",
        "",
        "## Consolidated Results Table (Bytes Scanned, Wall Time, Credits)",
        "",
        "| Experiment | Variant | Bytes Scanned (Compressed) | Wall / Billed Time (s) | Modeled Snowflake Credits | Notes |",
        "| :--- | :--- | ---: | ---: | ---: | :--- |",
    ]
    for r in rows:
        mb = f"{r.bytes_scanned / (1024 * 1024):,.2f} MB" if r.bytes_scanned > 0 else "N/A (24h trace)"
        benchmarks_md.append(
            f"| {r.experiment} | {r.variant} | {mb} | {r.wall_time_sec:.4f}s | {r.credits_per_run:.5f} | {r.notes} |"
        )

    # Exp 4 sensitivity curve table
    benchmarks_md.extend(
        [
            "",
            "## Auto-Suspend Sensitivity Curve (Exp 4, 24h Workload Trace, `SMALL` = 2 cr/hr)",
            "",
            "| Auto-Suspend | Resumes (Cold Starts) | Active Busy (s) | Idle Billed (s) | Min-Charge Pad (s) | Total Billed (s) | Credits / Day | Idle Waste % |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for item in exp4.get("sweep", []):
        benchmarks_md.append(
            f"| {_fmt_suspend(item['auto_suspend_seconds'])} | {item['resumes']} | "
            f"{item['active_compute_seconds']:,.1f} | {item['idle_billed_seconds']:,.1f} | "
            f"{item['min_charge_padding_seconds']:,.1f} | {item['total_billed_seconds']:,.1f} | "
            f"{item['total_credits']:.4f} | {item['idle_waste_pct']:.2f}% |"
        )

    # Columnar compression trade-off table
    unclust_cols = exp1.get("unclustered_column_compressed_mb", {})
    clust_cols = exp1.get("clustered_column_compressed_mb", {})
    if unclust_cols and clust_cols:
        benchmarks_md.extend(
            [
                "",
                "## Columnar Compression Trade-off (Exp 1: Why Clustered Disk Size Grew)",
                "",
                (
                    f"Clustering by `(event_date, tenant_id)` changed total Parquet disk size from "
                    f"**{exp1['unclustered_disk_mb']:,.2f} MiB** to **{exp1['clustered_disk_mb']:,.2f} MiB** "
                    f"(**{exp1['disk_size_delta_pct']:+.2f}%**). Sorting on query keys collapsed `event_date` and `tenant_id` "
                    "to near-zero bytes while breaking sequential/cyclic locality on `event_id` and `region_code`:"
                ),
                "",
                "| Column | Unclustered (MiB) | Clustered (MiB) | Delta (MiB) |",
                "| :--- | ---: | ---: | ---: |",
            ]
        )
        for col in unclust_cols:
            u_mb = unclust_cols[col]
            c_mb = clust_cols.get(col, 0.0)
            benchmarks_md.append(f"| `{col}` | {u_mb:,.2f} | {c_mb:,.2f} | {c_mb - u_mb:+,.2f} |")

    # Failure story (required by project brief)
    benchmarks_md.extend(
        [
            "",
            "## Failure Story (What Broke, How I Noticed, What I Changed, What Now Catches It)",
            "",
            (
                f"- **What broke:** Three real bugs surfaced when hardening the benchmark for exact parity and honest accounting: "
                f"(1) in `02_experiments_queries.sql`, `MAX_BY(..., REVENUE_MICROS, 3)` dropped the `EVENT_ID ASC` tie-breaker "
                f"even though `tenant_id = 1` has **{exp5['top_revenue_tie_count_tenant_1']} tied rows** at `revenue_micros = {exp5['top_revenue_value']:,}`; "
                f"(2) Exp 1 reported uncompressed row-group bytes (`rg.total_byte_size`) while Exp 2/3/5 reported compressed on-disk bytes, "
                f"inflating the naive baseline ~2.4x; and "
                f"(3) Exp 3 estimated bytes scanned as `39/90` instead of the actual `49/90` days queried, and `build_small_files_vs_compacted` "
                f"silently dropped remainder rows on non-divisible counts."
            ),
            (
                "- **How I noticed:** Inspecting Parquet column-chunk metadata showed Exp 1's reported scan exceeded the entire "
                "file size on disk, and checking `tenant_id = 1`'s max revenue group exposed dozens of ties where `MAX_BY` without "
                "a tie-breaker returns arbitrary rows instead of matching `ROW_NUMBER() ORDER BY revenue_micros DESC, event_id ASC`."
            ),
            (
                "- **What I changed:** Switched Exp 1 & Exp 3 to projected compressed row-group bytes (matching Snowflake `BYTES_SCANNED`), "
                "packed `(REVENUE_MICROS * 10^12 + (10^12 - EVENT_ID))` into `NUMBER(38,0)` in Snowflake `MAX_BY` (and added a salted "
                "32-way DuckDB variant), expanded Exp 5 parity checks from `LIMIT 15` to **all** output rows, fixed `min_charge_padding_seconds` "
                "and overlapping-query active time in the billing simulator, and fixed remainder-safe splitting in the dataset builder."
            ),
            (
                "- **What now catches it:** Automated tests in `tests/test_lab.py` verify full-output parity (with deliberate duplicate-revenue "
                "tie-break rows across all 3 Exp 5 variants), non-divisible prime file counts, overlapping billing intervals, compressed-vs-uncompressed "
                "byte invariants, and static Snowflake SQL guardrails (plus the bidirectional `EXCEPT` diff query in `02_experiments_queries.sql`)."
            ),
            "",
            "## Experiment Telemetry Summary",
            "",
            "```json",
            json.dumps(meta, indent=2),
            "```",
            "",
        ]
    )
    (out_dir / "BENCHMARKS.md").write_text("\n".join(benchmarks_md), encoding="utf-8", newline="\n")

    comp_speedup = exp2["speedup_x"]
    unclust_rg = f"{exp1['unclustered_stats']['scanned_row_groups']}/{exp1['unclustered_stats']['total_row_groups']}"
    clust_rg = f"{exp1['clustered_stats']['scanned_row_groups']}/{exp1['clustered_stats']['total_row_groups']}"
    whale_rg = f"{exp1['whale_tenant_1_stats']['scanned_row_groups']}/{exp1['whale_tenant_1_stats']['total_row_groups']}"
    tail_rg = f"{exp1['tail_tenant_450_stats']['scanned_row_groups']}/{exp1['tail_tenant_450_stats']['total_row_groups']}"

    decision_md = [
        "# Architecture & Cost Decision Log (`DECISION_LOG.md`)",
        "",
        f"## Core Choices Derived From {label} Measurements",
        "",
        (
            f"1. **Warehouse Sizing & Auto-Suspend (`SMALL` + `60s` Auto-Suspend)**: We chose `SMALL` (2 cr/hr) with `60s` "
            f"auto-suspend instead of `X-LARGE` (16 cr/hr) or `10m` auto-suspend because `60s` cut 24-hour credits by "
            f"**{exp4['savings_pct']}%** (`{exp4['suspend_60s']['total_credits']}` vs `{exp4['suspend_600s']['total_credits']}` "
            f"credits/day; idle waste `{exp4['suspend_60s']['idle_waste_pct']}%` vs `{exp4['suspend_600s']['idle_waste_pct']}%`). "
            f"For the 8-query BI burst ({exp3['total_days_covered']} days), 4 concurrent `SMALL` clusters cost "
            f"`{exp3['four_small_cold_60s_credits']:.5f}` cr cold vs `{exp3['xl_cold_60s_credits']:.5f}` cr on `X-LARGE` "
            f"(**{exp3['cold_savings_pct']}% lower** cold-start, **{exp3['warm_savings_pct']}% lower** amortized warm: "
            f"`{exp3['four_small_warm_credits']:.5f}` vs `{exp3['xl_warm_credits']:.5f}` cr). "
            "*When NOT to use this:* keep `X-LARGE` for single-statement bulk CTAS/backfills where wall time matters, and "
            "consider `120s-300s` auto-suspend if 60s suspension causes excessive local SSD cache cold-starts."
        ),
        (
            f"2. **Micro-Partition Clustering (`CLUSTER BY (event_date, tenant_id)`)**: Clustering pruned scanned row groups "
            f"from `{unclust_rg}` down to `{clust_rg}` (**{exp1['pruned_projected_pct']}%** reduction in projected compressed bytes scanned). "
            f"Row groups crossing midnight boundaries collapse `tenant_id` min/max to `[1..500]`, which explains why `tenant_id = 42` "
            f"and whale `tenant_id = 1` both hit `{whale_rg}` row groups while tail `tenant_id = 450` hit `{tail_rg}`. "
            f"Disk size increased **{exp1['disk_size_delta_pct']:+.2f}%** (`{exp1['unclustered_disk_mb']:,.2f}` -> `{exp1['clustered_disk_mb']:,.2f}` MiB) "
            "because sorting broke sequential `event_id` and cyclic `region_code` compression. "
            "*When NOT to use this:* avoid Snowflake Automatic Clustering on small or high-churn tables where serverless reclustering "
            "credits exceed query-pruning savings; prefer one-time `CTAS ORDER BY` or monitor `AUTOMATIC_CLUSTERING_HISTORY`."
        ),
        (
            f"3. **File Compaction ({exp2['compacted_files']} Compacted Files vs {exp2['small_files']:,} Small Files)**: "
            f"Compacting {exp2['small_files']:,} tiny files (avg `{exp2['small_overhead']['avg_file_size_kb']:,.1f}` KB, "
            f"`{exp2['small_overhead']['metadata_overhead_bytes'] / (1024 * 1024):,.2f}` MB / "
            f"`{exp2['small_overhead']['metadata_overhead_pct']}%` footer/metadata overhead) into {exp2['compacted_files']} "
            f"compacted files (avg `{exp2['compacted_overhead']['avg_file_size_kb'] / 1024.0:,.2f}` MB, "
            f"`{exp2['compacted_overhead']['metadata_overhead_bytes'] / (1024 * 1024):,.2f}` MB / "
            f"`{exp2['compacted_overhead']['metadata_overhead_pct']}%` overhead) sped up full-table scans **{comp_speedup}x** "
            f"and reduced on-disk footprint from `{exp2['small_overhead']['disk_bytes'] / (1024 * 1024):,.2f}` MB to "
            f"`{exp2['compacted_overhead']['disk_bytes'] / (1024 * 1024):,.2f}` MB (footers eliminated "
            f"`{(exp2['small_overhead']['metadata_overhead_bytes'] - exp2['compacted_overhead']['metadata_overhead_bytes']) / (1024 * 1024):,.2f}` MB; "
            f"larger 1M-row ZSTD/dictionary blocks saved the remaining "
            f"`{(exp2['small_overhead']['column_compressed_bytes'] - exp2['compacted_overhead']['column_compressed_bytes']) / (1024 * 1024):,.2f}` MB)."
        ),
        (
            f"4. **{exp5['whale_share_pct']}% Whale-Key Skew Mitigation (Bounded Top-K Heap & Salted 32-Way Two-Stage Rollup)**: "
            f"Because `tenant_id = 1` holds `{exp5['whale_rows']:,}` rows ({exp5['whale_share_pct']}% of total), naive "
            f"`ROW_NUMBER() OVER (PARTITION BY tenant_id ...)` forced a full partition sort with peak temp spill of "
            f"**{exp5['naive_spill_peak_mb']:,.2f} MB** under a 450 MB memory limit. Bounded Top-3 heap aggregation achieved "
            f"**{exp5['speedup_x']}x speedup** (spill `{exp5['heap_spill_peak_mb']:,.2f} MB`) and salted 32-way two-stage Top-K "
            f"(matching MPP Snowflake `MAX_BY` with a composite tie-break key) achieved **{exp5['salted_speedup_x']}x speedup** "
            f"(spill `{exp5['salted_spill_peak_mb']:,.2f} MB`) with **{exp5['verified_output_rows']:,}/{exp5['verified_output_rows']:,} exact parity**."
        ),
        "",
        "## Honest Interview Framing",
        "",
        (
            "- Say: *\"On a 100M-row dataset I built locally in DuckDB/Parquet, I measured pruning, compaction, and skew spill directly "
            "and modeled Snowflake warehouse metering (and packaged trial-ready SQL with `QUERY_HISTORY`, `WAREHOUSE_METERING_HISTORY`, "
            "and bidirectional `EXCEPT` parity checks to validate live credits).\"*"
        ),
        "- Lead with the concrete failure story in [`BENCHMARKS.md`](BENCHMARKS.md#failure-story-what-broke-how-i-noticed-what-i-changed-what-now-catches-it).",
        "",
    ]
    (out_dir / "DECISION_LOG.md").write_text("\n".join(decision_md), encoding="utf-8", newline="\n")


def run_lab(
    total_rows: int = 100_000_000,
    small_files: int = 10_000,
    compacted_files: int = 100,
    cleanup_small_files: bool = True,
    skip_build: bool = False,
) -> dict[str, Any]:
    if total_rows < 1:
        raise ValueError(f"--rows must be >= 1, got {total_rows}")
    if compacted_files < 1:
        raise ValueError(f"--compacted-files must be >= 1, got {compacted_files}")
    if small_files < compacted_files:
        raise ValueError(f"--small-files ({small_files}) must be >= --compacted-files ({compacted_files})")
    if small_files > total_rows:
        raise ValueError(f"--small-files ({small_files}) must be <= --rows ({total_rows})")

    data_dir = PROJECT_ROOT / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    tmp_spill = data_dir / "tmp_spill"

    try:
        u_cnt, u_rows, u_bytes = _dir_parquet_stats(data_dir / "unclustered")
        c_cnt, c_rows, c_bytes = _dir_parquet_stats(data_dir / "clustered")
        dim_ok = (data_dir / "dim_tenants.parquet").exists()
        if skip_build and u_cnt > 0 and c_cnt > 0 and u_rows == total_rows and c_rows == total_rows and dim_ok:
            build_meta_1: dict[str, Any] = {
                "total_rows": total_rows,
                "unclustered_files": u_cnt,
                "clustered_files": c_cnt,
                "unclustered_size_mb": round(u_bytes / (1024 * 1024), 2),
                "clustered_size_mb": round(c_bytes / (1024 * 1024), 2),
                "reused_existing": True,
            }
        else:
            if skip_build:
                print("Existing unclustered/clustered dataset missing or row-count mismatch; rebuilding.", file=sys.stderr)
            build_meta_1 = build_unclustered_and_clustered(data_dir, total_rows=total_rows)

        s_cnt, s_rows, s_bytes = _dir_parquet_stats(data_dir / "small_files")
        cp_cnt, cp_rows, cp_bytes = _dir_parquet_stats(data_dir / "compacted")
        if (
            skip_build
            and s_cnt == small_files
            and cp_cnt == compacted_files
            and s_rows == total_rows
            and cp_rows == total_rows
        ):
            build_meta_2: dict[str, Any] = {
                "small_files_created": s_cnt,
                "compacted_files_created": cp_cnt,
                "small_total_rows": s_rows,
                "compacted_total_rows": cp_rows,
                "rows_per_small_file": round(s_rows / s_cnt, 2),
                "rows_per_compacted_file": round(cp_rows / cp_cnt, 2),
                "small_total_mb": round(s_bytes / (1024 * 1024), 2),
                "compacted_total_mb": round(cp_bytes / (1024 * 1024), 2),
                "reused_existing": True,
            }
        else:
            if skip_build:
                print(
                    "Existing small_files/compacted dataset missing or count mismatch "
                    "(small_files are cleaned up by default after each run); rebuilding.",
                    file=sys.stderr,
                )
            build_meta_2 = build_small_files_vs_compacted(
                data_dir,
                total_rows=total_rows,
                small_file_count=small_files,
                compacted_file_count=compacted_files,
            )

        rows: list[BenchmarkRow] = []
        r1, m1 = run_exp1_clustering(data_dir)
        r2, m2 = run_exp2_compaction(data_dir)
        r3, m3 = run_exp3_warehouse_concurrency(data_dir)
        r4, m4 = run_exp4_autosuspend()
        r5, m5 = run_exp5_data_skew(data_dir)
        rows.extend(r1 + r2 + r3 + r4 + r5)

        cleaned_small = False
        if cleanup_small_files and (data_dir / "small_files").exists():
            shutil.rmtree(data_dir / "small_files", ignore_errors=True)
            cleaned_small = True

        build_meta_2["small_files_cleaned_up"] = cleaned_small
        meta = {
            "build_clustering": build_meta_1,
            "build_compaction": build_meta_2,
            "exp1_clustering": m1,
            "exp2_compaction": m2,
            "exp3_concurrency": m3,
            "exp4_autosuspend": m4,
            "exp5_skew": m5,
        }
        write_reports(rows, meta, total_rows=total_rows, out_dir=PROJECT_ROOT)
        return {"total_rows": total_rows, "rows": [r.__dict__ for r in rows], "meta": meta}
    finally:
        if tmp_spill.exists():
            shutil.rmtree(tmp_spill, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build 100M-row dataset and run all 5 experiments")
    parser.add_argument("--rows", type=int, default=100_000_000)
    parser.add_argument("--small-files", type=int, default=10_000)
    parser.add_argument("--compacted-files", type=int, default=100)
    parser.add_argument("--keep-small-files", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()

    out = run_lab(
        total_rows=args.rows,
        small_files=args.small_files,
        compacted_files=args.compacted_files,
        cleanup_small_files=not args.keep_small_files,
        skip_build=args.skip_build,
    )
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
