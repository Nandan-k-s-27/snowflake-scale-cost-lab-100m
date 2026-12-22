"""CLI runner executing the 100M-row build & all 5 scale/cost experiments."""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb
import numpy
import pyarrow

from lab.dataset_builder import (
    build_small_files_vs_compacted,
    build_unclustered_and_clustered,
)
from lab.experiments import (
    BenchmarkRow,
    run_exp1_clustering,
    run_exp2_compaction,
    run_exp3_warehouse_concurrency,
    run_exp4_autosuspend,
    run_exp5_data_skew,
)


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
            f"Measured empirically on a **{total_rows:,}-row** fact dataset (`fct_events`, 90 possible days, 500 configured tenants, "
            f"with **{exp5['whale_share_pct']}% skew on `tenant_id = 1`** = `{exp5['whale_rows']:,}` rows)."
        ),
        "",
        "> **Measurement Scope:** Wall time and sampled temp spill are measured locally. Bytes are projected from row-group metadata for experiments 1, 3 and 5 and use file sizes for 2. Runs use "
        "DuckDB + ZSTD Parquet (`memory_limit='450MB'`, `threads=4`). Snowflake credits are **modeled** using "
        "Snowflake's published virtual warehouse rates (`SMALL=2 cr/hr`, `X-LARGE=16 cr/hr`, 60s minimum charge per resume, "
        "per-second billing thereafter). See README.md for separate live validation steps.",
        "",
        "## Consolidated Results Table (Bytes Scanned, Wall Time, Credits)",
        "",
        "| Experiment | Variant | Estimated Compressed Bytes | Wall / Billed Time (s) | Modeled Snowflake Credits | Notes |",
        "| :--- | :--- | ---: | ---: | ---: | :--- |",
    ]
    for r in rows:
        mb = f"{r.bytes_scanned / (1024 * 1024):,.2f} MiB" if not r.experiment.startswith("Exp 4") else "N/A (24h trace)"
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
                "## Columnar Compression Trade-off (Exp 1: Storage by Column)",
                "",
                (
                    f"Clustering by `(event_date, tenant_id)` changed total Parquet disk size from "
                    f"**{exp1['unclustered_disk_mb']:,.2f} MiB** to **{exp1['clustered_disk_mb']:,.2f} MiB** "
                    f"(**{exp1['disk_size_delta_pct']:+.2f}%**). The table shows how each column contributed."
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

    benchmarks_md.extend(
        [
            "",
            "## Failure Story",
            "",
            "Ranking by revenue alone can select different events when several rows tie. "
            f"Tenant 1 had {exp5['top_revenue_tie_count_tenant_1']} rows at its highest revenue in this run. "
            "The benchmark uses ascending event ID to break ties and checks every output row "
            "against the window query. The test suite also forces a tie at the cutoff.",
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
            f"(**{exp3['cold_savings_pct']}% lower** cold-start, **{exp3['warm_savings_pct']}% savings** amortized warm: "
            f"`{exp3['four_small_warm_credits']:.5f}` vs `{exp3['xl_warm_credits']:.5f}` cr). "
            "*When NOT to use this:* keep `X-LARGE` for single-statement bulk CTAS/backfills where wall time matters, and "
            "consider `120s-300s` auto-suspend if 60s suspension causes excessive local SSD cache cold-starts."
        ),
        (
            f"2. **Clustering**. Row groups selected for tenant 42 changed from {unclust_rg} to {clust_rg}. "
            f"Projected byte savings were {exp1['pruned_projected_pct']}%. "
            f"Tenant 1 selected {whale_rg} groups and tenant 450 selected {tail_rg}. "
            f"Disk size changed by {exp1['disk_size_delta_pct']:+.2f}%. "
            "*When NOT to use this:* avoid Snowflake Automatic Clustering on small or high-churn tables where serverless reclustering "
            "credits exceed query-pruning savings; prefer one-time `CTAS ORDER BY` or monitor `AUTOMATIC_CLUSTERING_HISTORY`."
        ),
        (
            f"3. **File compaction**. The ratio of small-file to compacted scan time was {comp_speedup}x. "
            f"Values above 1 favor compaction. The {exp2['small_files']:,} small files used "
            f"{exp2['small_overhead']['disk_bytes'] / 2**20:,.2f} MiB "
            f"({exp2['small_overhead']['metadata_overhead_pct']}% metadata). "
            f"The {exp2['compacted_files']} compacted files used "
            f"{exp2['compacted_overhead']['disk_bytes'] / 2**20:,.2f} MiB "
            f"({exp2['compacted_overhead']['metadata_overhead_pct']}% metadata)."
        ),
        (
            f"4. **{exp5['whale_share_pct']}% Whale-Key Skew Mitigation (Bounded Top-K Heap & Salted 32-Way Two-Stage Rollup)**: "
            f"Because `tenant_id = 1` holds `{exp5['whale_rows']:,}` rows ({exp5['whale_share_pct']}% of total), naive "
            f"`ROW_NUMBER() OVER (PARTITION BY tenant_id ...)` forced a full partition sort with peak temp spill of "
            f"**{exp5['naive_spill_peak_mb']:,.2f} MiB** under a 450 MB memory limit. Bounded Top-3 heap aggregation achieved "
            f"**{exp5['speedup_x']}x time ratio** (spill `{exp5['heap_spill_peak_mb']:,.2f} MiB`) and salted 32-way two-stage Top-K "
            f"(matching MPP Snowflake `MAX_BY` with a composite tie-break key) achieved **{exp5['salted_speedup_x']}x time ratio** "
            f"(spill `{exp5['salted_spill_peak_mb']:,.2f} MiB`) with **{exp5['verified_output_rows']:,}/{exp5['verified_output_rows']:,} exact parity**."
        ),
        "",
        "## Interpretation",
        "",
        "Validate the model against your workload before sizing a warehouse. "
        "Local timings depend on hardware, filesystem cache and concurrent activity.",
        "",
    ]
    (out_dir / "DECISION_LOG.md").write_text("\n".join(decision_md), encoding="utf-8", newline="\n")


def run_lab(
    total_rows: int = 100_000_000,
    small_files: int = 10_000,
    compacted_files: int = 100,
    cleanup_small_files: bool = True,
    skip_build: bool = False,
    output_dir: Path = Path("runs"),
) -> dict[str, Any]:
    if total_rows < 1:
        raise ValueError(f"--rows must be >= 1, got {total_rows}")
    if compacted_files < 1:
        raise ValueError(f"--compacted-files must be >= 1, got {compacted_files}")
    if small_files < compacted_files:
        raise ValueError(f"--small-files ({small_files}) must be >= --compacted-files ({compacted_files})")
    if small_files > total_rows:
        raise ValueError(f"--small-files ({small_files}) must be <= --rows ({total_rows})")

    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    config = {
        "layout_version": 1, "rows": total_rows, "small_files": small_files,
        "compacted_files": compacted_files, "duckdb": duckdb.__version__,
        "numpy": numpy.__version__, "pyarrow": pyarrow.__version__,
    }
    started = datetime.now(timezone.utc)
    run_id = started.strftime("run-%Y%m%dT%H%M%S%fZ-") + uuid4().hex[:8]
    destination = output_dir / run_id
    print(f"Starting {run_id} with {total_rows:,} rows", file=sys.stderr)
    with tempfile.TemporaryDirectory(dir=output_dir, prefix=".building-") as tmp:
        stage = Path(tmp)
        data_dir = stage / "data"
        source = _find_source(output_dir, config) if skip_build else None
        if source:
            previous, manifest = source
            print(f"Verifying data from {previous.name}", file=sys.stderr)
            source_data = previous / "data"
            for path in source_data.rglob("*.parquet"):
                if not path.resolve().is_relative_to(source_data.resolve()):
                    raise ValueError(f"File outside source dataset: {path}")
                target = data_dir / path.relative_to(source_data)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)
            if not manifest.get("files") or _checksums(data_dir) != manifest["files"]:
                raise ValueError(f"Dataset integrity check failed for {previous}")
            build_meta_1 = dict(manifest["meta"]["build_clustering"], reused_existing=True)
        else:
            if skip_build:
                print("No compatible run found, building fresh data", file=sys.stderr)
            build_meta_1 = build_unclustered_and_clustered(data_dir, total_rows=total_rows)

        if source and (data_dir / "small_files").is_dir():
            build_meta_2 = dict(manifest["meta"]["build_compaction"], reused_existing=True)
        else:
            if source:
                # Regenerate both layouts from the same seeded batches in our private copy.
                shutil.rmtree(data_dir / "compacted")
            build_meta_2 = build_small_files_vs_compacted(data_dir, total_rows, small_files, compacted_files)

        print("Running experiments 1 through 5", file=sys.stderr)
        rows: list[BenchmarkRow] = []
        r1, m1 = run_exp1_clustering(data_dir)
        r2, m2 = run_exp2_compaction(data_dir)
        r3, m3 = run_exp3_warehouse_concurrency(data_dir)
        r4, m4 = run_exp4_autosuspend()
        r5, m5 = run_exp5_data_skew(data_dir)
        rows.extend(r1 + r2 + r3 + r4 + r5)

        cleaned_small = False
        if cleanup_small_files and (data_dir / "small_files").exists():
            shutil.rmtree(data_dir / "small_files")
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
        if (data_dir / "tmp_spill").exists():
            shutil.rmtree(data_dir / "tmp_spill")
        write_reports(rows, meta, total_rows=total_rows, out_dir=stage)
        result = {
            "total_rows": total_rows, "rows": [r.__dict__ for r in rows], "meta": meta,
            "config": config, "run_dir": str(destination), "started_at": started.isoformat(),
            "python": platform.python_version(), "platform": platform.platform(),
            "source_run": previous.name if source else None,
        }
        payload = dict(result, files=_checksums(data_dir))
        (stage / "results.json").write_text(json.dumps(payload, indent=2, allow_nan=False), encoding="utf-8")
        stage.rename(destination)
    print(f"Published {destination}", file=sys.stderr)
    return result


def _checksums(root: Path) -> dict[str, str]:
    hashes = {}
    for path in sorted(root.rglob("*.parquet")):
        with path.open("rb") as stream:
            hashes[path.relative_to(root).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def _find_source(root: Path, config: dict[str, Any]) -> tuple[Path, dict[str, Any]] | None:
    for path in sorted(root.glob("run-*/results.json"), reverse=True):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("config") == config:
            return path.parent, manifest
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Build 100M-row dataset and run all 5 experiments")
    parser.add_argument("--rows", type=int, default=100_000_000)
    parser.add_argument("--small-files", type=int, default=10_000)
    parser.add_argument("--compacted-files", type=int, default=100)
    parser.add_argument("--keep-small-files", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--output-dir", type=Path, default=Path("runs"), help="Parent directory for isolated runs")
    args = parser.parse_args()

    try:
        out = run_lab(
            total_rows=args.rows,
            small_files=args.small_files,
            compacted_files=args.compacted_files,
            cleanup_small_files=not args.keep_small_files,
            skip_build=args.skip_build,
            output_dir=args.output_dir,
        )
    except (ValueError, OSError, RuntimeError, duckdb.Error, AssertionError) as exc:
        parser.exit(1, f"Benchmark failed: {exc}\n")
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
