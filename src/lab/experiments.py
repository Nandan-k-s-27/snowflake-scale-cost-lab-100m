"""All 5 scale, cost, file compaction, concurrency, and skew experiments."""

from __future__ import annotations

import datetime as dt
import math
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from lab.paths import sql_path

from lab.snowflake_billing import (
    build_realistic_24h_schedule,
    compute_run_credits,
    simulate_autosuspend_schedule,
    sweep_autosuspend_thresholds,
)


@dataclass
class BenchmarkRow:
    experiment: str
    variant: str
    bytes_scanned: int
    wall_time_sec: float
    credits_per_run: float
    notes: str


def _configure_conn(conn: duckdb.DuckDBPyConnection, temp_dir: Path, threads: int = 4) -> None:
    temp_dir.mkdir(parents=True, exist_ok=True)
    conn.execute("SET memory_limit='450MB';")
    conn.execute(f"SET threads={threads};")
    conn.execute("SET preserve_insertion_order=false;")
    conn.execute(f"SET temp_directory='{sql_path(temp_dir)}';")


def _require_parquet_files(parquet_dir: Path, label: str) -> list[Path]:
    if not parquet_dir.exists():
        raise FileNotFoundError(
            f"Missing {label} Parquet directory: {parquet_dir}. Rebuild the dataset before running this experiment."
        )
    files = sorted(parquet_dir.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(
            f"No *.parquet files found in {label} directory: {parquet_dir}."
        )
    return files


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for entry in path.rglob("*"):
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except OSError:
            # Temp spill files can disappear between scandir and stat during active execution.
            continue
    return total


def _run_with_spill_monitor(spill_dir: Path, fn: Callable[[], Any], poll_interval_sec: float = 0.025) -> tuple[Any, float, int]:
    """Execute ``fn`` while polling ``spill_dir`` to capture peak temp spill bytes."""
    spill_dir.mkdir(parents=True, exist_ok=True)
    stop_event = threading.Event()
    peak_bytes = 0

    def _poll() -> None:
        nonlocal peak_bytes
        while not stop_event.is_set():
            sz = _dir_size_bytes(spill_dir)
            if sz > peak_bytes:
                peak_bytes = sz
            stop_event.wait(poll_interval_sec)

    watcher = threading.Thread(target=_poll, daemon=True)
    watcher.start()
    t0 = time.perf_counter()
    try:
        result = fn()
        elapsed = round(time.perf_counter() - t0, 4)
        # Final check before watcher shutdown
        final_sz = _dir_size_bytes(spill_dir)
        if final_sz > peak_bytes:
            peak_bytes = final_sz
    finally:
        stop_event.set()
        watcher.join(timeout=2.0)

    return result, elapsed, peak_bytes


def _parquet_pruning_stats(
    parquet_dir: Path,
    target_min_day: int,
    target_max_day: int,
    target_tenant: int | None = None,
    projected_columns: tuple[str, ...] | None = None,
) -> dict[str, int]:
    """Inspect Parquet RowGroup min/max statistics to measure micro-partition pruning.

    Reports compressed on-disk column sizes (matching Snowflake's compressed
    ``BYTES_SCANNED`` semantics) alongside uncompressed byte sizes for auditability.
    """
    files = _require_parquet_files(parquet_dir, parquet_dir.name)
    start_d = dt.date(2026, 9, 1) + dt.timedelta(days=target_min_day)
    end_d = dt.date(2026, 9, 1) + dt.timedelta(days=target_max_day)
    proj_set = set(projected_columns) if projected_columns is not None else None

    total_rg = 0
    scanned_rg = 0
    total_uncomp = 0
    scanned_uncomp = 0
    total_comp = 0
    scanned_comp = 0
    total_proj_comp = 0
    scanned_proj_comp = 0

    for pf_path in files:
        meta = pq.read_metadata(pf_path)
        for rg_idx in range(meta.num_row_groups):
            rg = meta.row_group(rg_idx)
            col_map = {rg.column(c).path_in_schema: rg.column(c) for c in range(rg.num_columns)}
            rg_uncomp = rg.total_byte_size
            rg_comp = sum(col.total_compressed_size for col in col_map.values())
            rg_proj_comp = (
                sum(col.total_compressed_size for name, col in col_map.items() if name in proj_set)
                if proj_set is not None
                else rg_comp
            )

            total_rg += 1
            total_uncomp += rg_uncomp
            total_comp += rg_comp
            total_proj_comp += rg_proj_comp

            d_col = col_map.get("event_date")
            d_stats = d_col.statistics if d_col is not None else None
            date_overlap = True
            if d_stats is not None and d_stats.has_min_max and d_stats.min is not None and d_stats.max is not None:
                d_min = d_stats.min.date() if isinstance(d_stats.min, dt.datetime) else d_stats.min
                d_max = d_stats.max.date() if isinstance(d_stats.max, dt.datetime) else d_stats.max
                date_overlap = not (d_max < start_d or d_min > end_d)

            tenant_overlap = True
            if target_tenant is not None:
                t_col = col_map.get("tenant_id")
                t_stats = t_col.statistics if t_col is not None else None
                if t_stats is not None and t_stats.has_min_max and t_stats.min is not None and t_stats.max is not None:
                    tenant_overlap = not (t_stats.max < target_tenant or t_stats.min > target_tenant)

            if date_overlap and tenant_overlap:
                scanned_rg += 1
                scanned_uncomp += rg_uncomp
                scanned_comp += rg_comp
                scanned_proj_comp += rg_proj_comp

    return {
        "total_row_groups": total_rg,
        "scanned_row_groups": scanned_rg,
        "total_bytes": total_uncomp,
        "scanned_bytes": scanned_uncomp,
        "total_compressed_bytes": total_comp,
        "scanned_compressed_bytes": scanned_comp,
        "total_projected_compressed_bytes": total_proj_comp,
        "scanned_projected_compressed_bytes": scanned_proj_comp,
    }


def _column_compressed_breakdown(parquet_dir: Path) -> dict[str, float]:
    """Return per-column compressed size in MiB across all Parquet files in ``parquet_dir``."""
    totals: dict[str, int] = {}
    for pf_path in _require_parquet_files(parquet_dir, parquet_dir.name):
        meta = pq.read_metadata(pf_path)
        for rg_idx in range(meta.num_row_groups):
            rg = meta.row_group(rg_idx)
            for c in range(rg.num_columns):
                col = rg.column(c)
                totals[col.path_in_schema] = totals.get(col.path_in_schema, 0) + col.total_compressed_size
    return {k: round(v / (1024 * 1024), 2) for k, v in totals.items()}


def _parquet_footer_overhead(parquet_dir: Path) -> dict[str, Any]:
    """Measure disk bytes vs sum of column-chunk compressed bytes to quantify footer/metadata overhead.

    Uses DuckDB's multi-threaded C++ ``parquet_metadata()`` reader instead of sequential Python
    ``pq.read_metadata()`` loops so 10,000+ small files complete in seconds rather than minutes.
    """
    files = _require_parquet_files(parquet_dir, parquet_dir.name)
    disk_bytes = sum(pf_path.stat().st_size for pf_path in files)
    glob_path = sql_path((parquet_dir / "*.parquet"))
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET threads=4;")
        col_comp_bytes = int(
            conn.execute(
                f"SELECT COALESCE(SUM(total_compressed_size), 0) FROM parquet_metadata('{glob_path}')"
            ).fetchone()[0]
        )
    finally:
        conn.close()
    overhead = max(0, disk_bytes - col_comp_bytes)
    return {
        "file_count": len(files),
        "disk_bytes": disk_bytes,
        "column_compressed_bytes": col_comp_bytes,
        "metadata_overhead_bytes": overhead,
        "metadata_overhead_pct": round((overhead / disk_bytes * 100.0) if disk_bytes > 0 else 0.0, 2),
        "avg_file_size_kb": round((disk_bytes / len(files)) / 1024.0, 2),
    }


def _assert_exp1_parity(naive: list[tuple[Any, ...]], clustered: list[tuple[Any, ...]]) -> None:
    if len(naive) != len(clustered):
        raise AssertionError(f"Exp 1 row count mismatch: naive={len(naive)} vs clustered={len(clustered)}")
    for r_n, r_c in zip(naive, clustered, strict=True):
        if r_n[:3] != r_c[:3]:
            raise AssertionError(f"Exp 1 key/count mismatch: {r_n} vs {r_c}")
        if not math.isclose(float(r_n[3]), float(r_c[3]), rel_tol=1e-9, abs_tol=1e-9):
            raise AssertionError(f"Exp 1 revenue mismatch: {r_n} vs {r_c}")
        if not math.isclose(float(r_n[4]), float(r_c[4]), rel_tol=1e-9, abs_tol=1e-9):
            raise AssertionError(f"Exp 1 latency mismatch: {r_n} vs {r_c}")


def run_exp1_clustering(data_dir: Path) -> tuple[list[BenchmarkRow], dict[str, Any]]:
    """Experiment 1: Unclustered naive scan vs Clustered (event_date, tenant_id) scan."""
    unclust_dir = data_dir / "unclustered"
    clust_dir = data_dir / "clustered"
    _require_parquet_files(unclust_dir, "unclustered")
    _require_parquet_files(clust_dir, "clustered")
    unclustered_glob = sql_path((unclust_dir / "*.parquet"))
    clustered_glob = sql_path((clust_dir / "*.parquet"))
    temp_dir = data_dir / "tmp_spill"

    query_tpl = """
        SELECT
            event_date,
            tenant_id,
            COUNT(*) AS events,
            SUM(revenue_micros) / 1e6 AS rev_usd,
            AVG(latency_ms) AS avg_lat
        FROM read_parquet('{glob}')
        WHERE event_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-03'
          AND tenant_id = 42
        GROUP BY 1, 2
        ORDER BY 1
    """
    projected_cols = ("event_date", "tenant_id", "latency_ms", "revenue_micros")

    # Days 61..63 from 2026-09-01 (2026-11-01..2026-11-03)
    unclust_stats = _parquet_pruning_stats(unclust_dir, 61, 63, 42, projected_columns=projected_cols)
    clust_stats = _parquet_pruning_stats(clust_dir, 61, 63, 42, projected_columns=projected_cols)
    whale_stats = _parquet_pruning_stats(clust_dir, 61, 63, 1, projected_columns=projected_cols)
    tail_stats = _parquet_pruning_stats(clust_dir, 61, 63, 450, projected_columns=projected_cols)

    unclust_col_mb = _column_compressed_breakdown(unclust_dir)
    clust_col_mb = _column_compressed_breakdown(clust_dir)
    unclust_disk_bytes = sum(p.stat().st_size for p in unclust_dir.glob("*.parquet"))
    clust_disk_bytes = sum(p.stat().st_size for p in clust_dir.glob("*.parquet"))

    conn = duckdb.connect(":memory:")
    try:
        _configure_conn(conn, temp_dir, threads=4)

        t0 = time.perf_counter()
        res_naive = conn.execute(query_tpl.format(glob=unclustered_glob)).fetchall()
        naive_sec = round(time.perf_counter() - t0, 4)

        t1 = time.perf_counter()
        res_clust = conn.execute(query_tpl.format(glob=clustered_glob)).fetchall()
        clust_sec = round(time.perf_counter() - t1, 4)
    finally:
        conn.close()

    _assert_exp1_parity(res_naive, res_clust)

    # Consistent metric basis: compressed projected bytes scanned (matches Snowflake BYTES_SCANNED)
    naive_bytes = unclust_stats["scanned_projected_compressed_bytes"]
    clust_bytes = clust_stats["scanned_projected_compressed_bytes"]
    pruned_pct = round((1.0 - clust_bytes / max(1, naive_bytes)) * 100.0, 2)

    rows = [
        BenchmarkRow(
            experiment="Exp 1: Clustering",
            variant="Naive Unclustered Scan",
            bytes_scanned=naive_bytes,
            wall_time_sec=naive_sec,
            credits_per_run=compute_run_credits(naive_sec, "SMALL"),
            notes=(
                f"{unclust_stats['scanned_row_groups']}/{unclust_stats['total_row_groups']} row groups; "
                f"projected compressed (uncomp={unclust_stats['scanned_bytes'] / (1024 * 1024):,.1f} MB)"
            ),
        ),
        BenchmarkRow(
            experiment="Exp 1: Clustering",
            variant="Clustered (event_date, tenant_id)",
            bytes_scanned=clust_bytes,
            wall_time_sec=clust_sec,
            credits_per_run=compute_run_credits(clust_sec, "SMALL"),
            notes=(
                f"{clust_stats['scanned_row_groups']}/{clust_stats['total_row_groups']} row groups "
                f"({pruned_pct}% pruned; {round(naive_sec / max(0.0001, clust_sec), 2)}x speed ratio)"
            ),
        ),
    ]
    meta = {
        "unclustered_stats": unclust_stats,
        "clustered_stats": clust_stats,
        "whale_tenant_1_stats": whale_stats,
        "tail_tenant_450_stats": tail_stats,
        "pruned_projected_pct": pruned_pct,
        "unclustered_disk_mb": round(unclust_disk_bytes / (1024 * 1024), 2),
        "clustered_disk_mb": round(clust_disk_bytes / (1024 * 1024), 2),
        "disk_size_delta_pct": round(((clust_disk_bytes - unclust_disk_bytes) / max(1, unclust_disk_bytes)) * 100.0, 2),
        "unclustered_column_compressed_mb": unclust_col_mb,
        "clustered_column_compressed_mb": clust_col_mb,
    }
    return rows, meta


def run_exp2_compaction(data_dir: Path) -> tuple[list[BenchmarkRow], dict[str, Any]]:
    """Experiment 2: 10,000 small Parquet files vs 100 compacted Parquet files."""
    small_dir = data_dir / "small_files"
    compacted_dir = data_dir / "compacted"
    _require_parquet_files(small_dir, "small_files")
    _require_parquet_files(compacted_dir, "compacted")
    temp_dir = data_dir / "tmp_spill"

    small_oh = _parquet_footer_overhead(small_dir)
    comp_oh = _parquet_footer_overhead(compacted_dir)

    conn = duckdb.connect(":memory:")
    try:
        _configure_conn(conn, temp_dir, threads=4)

        t0 = time.perf_counter()
        r_small = conn.execute(
            f"SELECT COUNT(*), SUM(revenue_micros) FROM read_parquet('{sql_path((small_dir / '*.parquet'))}')"
        ).fetchone()
        small_sec = round(time.perf_counter() - t0, 4)

        t1 = time.perf_counter()
        r_comp = conn.execute(
            f"SELECT COUNT(*), SUM(revenue_micros) FROM read_parquet('{sql_path((compacted_dir / '*.parquet'))}')"
        ).fetchone()
        comp_sec = round(time.perf_counter() - t1, 4)
    finally:
        conn.close()

    if r_small != r_comp:
        raise AssertionError(f"Compacted and small files mismatch: small={r_small} vs compacted={r_comp}")

    speedup = round(small_sec / max(0.0001, comp_sec), 2)
    rows = [
        BenchmarkRow(
            experiment="Exp 2: File Compaction",
            variant=f"{small_oh['file_count']:,} Small Files",
            bytes_scanned=small_oh["disk_bytes"],
            wall_time_sec=small_sec,
            credits_per_run=compute_run_credits(small_sec, "SMALL"),
            notes=(
                f"{small_oh['file_count']:,} footers (avg {small_oh['avg_file_size_kb']:,.1f} KB/file; "
                f"{small_oh['metadata_overhead_pct']}% metadata overhead)"
            ),
        ),
        BenchmarkRow(
            experiment="Exp 2: File Compaction",
            variant=f"{comp_oh['file_count']} Compacted Files",
            bytes_scanned=comp_oh["disk_bytes"],
            wall_time_sec=comp_sec,
            credits_per_run=compute_run_credits(comp_sec, "SMALL"),
            notes=(
                f"avg {comp_oh['avg_file_size_kb'] / 1024.0:,.2f} MB/file; "
                f"{comp_oh['metadata_overhead_pct']}% overhead ({speedup}x speed ratio)"
            ),
        ),
    ]
    return rows, {
        "small_files": small_oh["file_count"],
        "compacted_files": comp_oh["file_count"],
        "total_rows": r_comp[0],
        "speedup_x": speedup,
        "small_overhead": small_oh,
        "compacted_overhead": comp_oh,
    }


def run_exp3_warehouse_concurrency(data_dir: Path) -> tuple[list[BenchmarkRow], dict[str, Any]]:
    """Experiment 3: 1 X-Large warehouse (16 cr/hr) vs 4 concurrent Smalls (8 cr/hr peak)."""
    clust_dir = data_dir / "clustered"
    _require_parquet_files(clust_dir, "clustered")
    clustered_glob = sql_path((clust_dir / "*.parquet"))
    temp_dir = data_dir / "tmp_spill"

    base_date = dt.date(2026, 9, 1)
    query_specs: list[tuple[int, int, tuple[str, ...], str]] = []
    for i in range(3):
        d1 = dt.date(2026, 9, 1 + i * 10)
        d2 = dt.date(2026, 9, 8 + i * 10)
        sql = f"""
            SELECT region_code, COUNT(*), SUM(revenue_micros)
            FROM read_parquet('{clustered_glob}')
            WHERE event_date BETWEEN DATE '{d1.isoformat()}' AND DATE '{d2.isoformat()}'
            GROUP BY 1
            ORDER BY 1
        """
        query_specs.append(((d1 - base_date).days, (d2 - base_date).days, ("event_date", "region_code", "revenue_micros"), sql))
    for i in range(5):
        d1 = dt.date(2026, 10, 1 + i * 5)
        d2 = dt.date(2026, 10, 5 + i * 5)
        sql = f"""
            SELECT tenant_id, COUNT(*), AVG(latency_ms)
            FROM read_parquet('{clustered_glob}')
            WHERE event_date BETWEEN DATE '{d1.isoformat()}' AND DATE '{d2.isoformat()}'
            GROUP BY 1
            ORDER BY 2 DESC, 1 ASC LIMIT 10
        """
        query_specs.append(((d1 - base_date).days, (d2 - base_date).days, ("event_date", "tenant_id", "latency_ms"), sql))

    # Measure exact kept-RG compressed bytes across all 8 queries (3*8 + 5*5 = 49 days, NOT a 39/90 guess!)
    total_days_covered = sum((dmax - dmin + 1) for dmin, dmax, _, _ in query_specs)
    exact_scanned_bytes = sum(
        _parquet_pruning_stats(clust_dir, dmin, dmax, target_tenant=None, projected_columns=cols)[
            "scanned_projected_compressed_bytes"
        ]
        for dmin, dmax, cols, _ in query_specs
    )
    queries = [spec[3] for spec in query_specs]

    # Variant A: Single queue on 4 threads (models 1 warehouse executing all 8 queries sequentially)
    conn_xl = duckdb.connect(":memory:")
    try:
        _configure_conn(conn_xl, temp_dir / "exp3_xl", threads=4)
        t0 = time.perf_counter()
        xl_results = [conn_xl.execute(q).fetchall() for q in queries]
        xl_wall = round(time.perf_counter() - t0, 4)
    finally:
        conn_xl.close()

    # Variant B: 4 concurrent SMALL workers with balanced round-robin assignment [0,4], [1,5], [2,6], [3,7]
    def run_worker(args: tuple[int, list[tuple[int, str]]]) -> tuple[float, list[tuple[int, list[tuple[Any, ...]]]]]:
        worker_id, indexed_queries = args
        c = duckdb.connect(":memory:")
        try:
            _configure_conn(c, temp_dir / f"exp3_worker_{worker_id}", threads=1)
            wt0 = time.perf_counter()
            out = [(idx, c.execute(wq).fetchall()) for idx, wq in indexed_queries]
            elapsed = time.perf_counter() - wt0
            return elapsed, out
        finally:
            c.close()

    indexed = list(enumerate(queries))
    buckets = [(w_id, indexed[w_id::4]) for w_id in range(4)]

    t1 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        worker_outputs = list(pool.map(run_worker, buckets))
    mcw_wall = round(time.perf_counter() - t1, 4)

    worker_times = [round(wt, 4) for wt, _ in worker_outputs]
    mcw_map: dict[int, list[tuple[Any, ...]]] = {}
    for _, pairs in worker_outputs:
        for idx, res in pairs:
            mcw_map[idx] = res

    for idx, xl_res in enumerate(xl_results):
        mcw_res = mcw_map[idx]
        if len(xl_res) != len(mcw_res):
            raise AssertionError(f"Exp 3 query {idx} row count mismatch: {len(xl_res)} vs {len(mcw_res)}")
        for a, b in zip(xl_res, mcw_res, strict=True):
            if a[0] != b[0] or a[1] != b[1] or not math.isclose(float(a[2]), float(b[2]), rel_tol=1e-9, abs_tol=1e-9):
                raise AssertionError(f"Exp 3 query {idx} result mismatch: {a} vs {b}")

    # Cold-start burst credits (Snowflake 60s minimum floor per active warehouse cluster)
    xl_cold_credits = compute_run_credits(xl_wall, "XLARGE", enforce_min_60s=True)
    small_4x_cold_credits = round(sum(compute_run_credits(wt, "SMALL", enforce_min_60s=True) for wt in worker_times), 6)

    # Amortized warm per-second credits (if warehouses were already running)
    xl_warm_credits = compute_run_credits(xl_wall, "XLARGE", enforce_min_60s=False)
    small_4x_warm_credits = round(sum(compute_run_credits(wt, "SMALL", enforce_min_60s=False) for wt in worker_times), 6)

    rows = [
        BenchmarkRow(
            experiment="Exp 3: Concurrency & Sizing",
            variant="1x X-Large Warehouse (16 cr/hr)",
            bytes_scanned=exact_scanned_bytes,
            wall_time_sec=xl_wall,
            credits_per_run=xl_cold_credits,
            notes=f"8 BI queries ({total_days_covered}d); 60s min floor (warm={xl_warm_credits:.5f} cr)",
        ),
        BenchmarkRow(
            experiment="Exp 3: Concurrency & Sizing",
            variant="4x Concurrent Smalls (8 cr/hr peak)",
            bytes_scanned=exact_scanned_bytes,
            wall_time_sec=mcw_wall,
            credits_per_run=small_4x_cold_credits,
            notes=(
                f"Balanced round-robin; worker max={max(worker_times):.2f}s; "
                f"60s min floor (warm={small_4x_warm_credits:.5f} cr)"
            ),
        ),
    ]
    return rows, {
        "total_days_covered": total_days_covered,
        "xl_wall_sec": xl_wall,
        "four_small_wall_sec": mcw_wall,
        "worker_times": worker_times,
        "xl_cold_60s_credits": xl_cold_credits,
        "four_small_cold_60s_credits": small_4x_cold_credits,
        "xl_warm_credits": xl_warm_credits,
        "four_small_warm_credits": small_4x_warm_credits,
        "warm_savings_pct": round(((xl_warm_credits - small_4x_warm_credits) / max(1e-9, xl_warm_credits)) * 100.0, 2),
        "cold_savings_pct": round(((xl_cold_credits - small_4x_cold_credits) / max(1e-9, xl_cold_credits)) * 100.0, 2),
    }


def run_exp4_autosuspend() -> tuple[list[BenchmarkRow], dict[str, Any]]:
    """Experiment 4: 60-second auto-suspend vs 10-minute (600s) auto-suspend over 24h."""
    schedule = build_realistic_24h_schedule()
    sweep = sweep_autosuspend_thresholds(
        schedule,
        warehouse_size="SMALL",
        thresholds=(60, 120, 300, 600, None),
        horizon_seconds=86400.0,
    )
    by_threshold = {r.auto_suspend_seconds: r for r in sweep}
    res_60 = by_threshold[60]
    res_600 = by_threshold[600]

    credit_reduction_pct = round(
        ((res_600.total_credits - res_60.total_credits) / max(1e-9, res_600.total_credits)) * 100.0, 2
    )
    rows = [
        BenchmarkRow(
            experiment="Exp 4: Auto-Suspend (24h trace)",
            variant="10-Minute Auto-Suspend (600s)",
            bytes_scanned=0,
            wall_time_sec=res_600.total_billed_seconds,
            credits_per_run=res_600.total_credits,
            notes=f"{res_600.resumes} resumes, {res_600.idle_waste_pct}% idle billing waste",
        ),
        BenchmarkRow(
            experiment="Exp 4: Auto-Suspend (24h trace)",
            variant="60-Second Auto-Suspend (60s)",
            bytes_scanned=0,
            wall_time_sec=res_60.total_billed_seconds,
            credits_per_run=res_60.total_credits,
            notes=f"{res_60.resumes} resumes, {credit_reduction_pct}% fewer credits/day",
        ),
    ]
    return rows, {
        "suspend_60s": asdict(res_60),
        "suspend_600s": asdict(res_600),
        "sweep": [asdict(r) for r in sweep],
        "savings_pct": credit_reduction_pct,
    }


def run_exp5_data_skew(data_dir: Path) -> tuple[list[BenchmarkRow], dict[str, Any]]:
    """Experiment 5: 40% Skew on tenant_id=1 — Naive sort vs Top-K heap vs Salted 32-way Top-K.

    Verifies exact parity across ALL 500 tenants * Top 3 = 1,500 rows (including exact
    ``event_id ASC`` tie-breaking on duplicate ``revenue_micros`` values).
    """
    clust_dir = data_dir / "clustered"
    _require_parquet_files(clust_dir, "clustered")
    dim_path = data_dir / "dim_tenants.parquet"
    if not dim_path.exists():
        raise FileNotFoundError(f"Missing dimension table: {dim_path}")

    clustered_glob = sql_path((clust_dir / "*.parquet"))
    dim_posix = sql_path(dim_path)
    temp_dir = data_dir / "tmp_spill"
    projected_cols = ("tenant_id", "event_id", "revenue_micros")
    scan_bytes = _parquet_pruning_stats(clust_dir, 0, 89, target_tenant=None, projected_columns=projected_cols)[
        "total_projected_compressed_bytes"
    ]

    naive_sql = f"""
        WITH ranked AS (
            SELECT
                f.tenant_id,
                f.event_id,
                f.revenue_micros,
                ROW_NUMBER() OVER (
                    PARTITION BY f.tenant_id
                    ORDER BY f.revenue_micros DESC, f.event_id ASC
                ) AS rn
            FROM read_parquet('{clustered_glob}') AS f
        )
        SELECT
            r.tenant_id,
            d.tier,
            r.event_id,
            r.revenue_micros
        FROM ranked AS r
        INNER JOIN read_parquet('{dim_posix}') AS d
            ON r.tenant_id = d.tenant_id
        WHERE r.rn <= 3
        ORDER BY r.tenant_id ASC, r.revenue_micros DESC, r.event_id ASC
    """

    heap_sql = f"""
        WITH agg AS (
            SELECT
                tenant_id,
                unnest(max(struct_pack(rev := revenue_micros, eid := -event_id), 3)) AS top3
            FROM read_parquet('{clustered_glob}')
            GROUP BY tenant_id
        )
        SELECT
            a.tenant_id,
            d.tier,
            -a.top3.eid AS event_id,
            a.top3.rev AS revenue_micros
        FROM agg AS a
        INNER JOIN read_parquet('{dim_posix}') AS d
            ON a.tenant_id = d.tenant_id
        ORDER BY a.tenant_id ASC, a.top3.rev DESC, -a.top3.eid ASC
    """

    # Salted 32-way Two-Stage Top-K (mirrors Snowflake MPP query in 02_experiments_queries.sql)
    salted_sql = f"""
        WITH stage1 AS (
            SELECT
                tenant_id,
                ABS(event_id) % 32 AS salt_bucket,
                unnest(max(struct_pack(rev := revenue_micros, eid := -event_id), 3)) AS top3
            FROM read_parquet('{clustered_glob}')
            GROUP BY 1, 2
        ),
        stage2 AS (
            SELECT
                tenant_id,
                unnest(max(top3, 3)) AS top3
            FROM stage1
            GROUP BY tenant_id
        )
        SELECT
            s.tenant_id,
            d.tier,
            -s.top3.eid AS event_id,
            s.top3.rev AS revenue_micros
        FROM stage2 AS s
        INNER JOIN read_parquet('{dim_posix}') AS d
            ON s.tenant_id = d.tenant_id
        ORDER BY s.tenant_id ASC, s.top3.rev DESC, -s.top3.eid ASC
    """

    def _exec_isolated(sql: str, spill_subdir: Path) -> tuple[list[tuple[Any, ...]], float, int]:
        def _run() -> list[tuple[Any, ...]]:
            local_conn = duckdb.connect(":memory:")
            try:
                _configure_conn(local_conn, spill_subdir, threads=4)
                return local_conn.execute(sql).fetchall()
            finally:
                local_conn.close()

        return _run_with_spill_monitor(spill_subdir, _run)

    # 1. Naive full-partition sort (isolated connection + spill dir)
    naive_res, naive_sec, naive_spill = _exec_isolated(naive_sql, temp_dir / "exp5_naive")

    # 2. Bounded Top-3 Heap + post-reduction dimension join
    heap_res, heap_sec, heap_spill = _exec_isolated(heap_sql, temp_dir / "exp5_heap")

    # 3. Salted 32-way Two-Stage Top-3 Heap + post-reduction dimension join
    salted_res, salted_sec, salted_spill = _exec_isolated(salted_sql, temp_dir / "exp5_salted")

    conn = duckdb.connect(":memory:")
    try:
        _configure_conn(conn, temp_dir / "exp5_stats", threads=4)
        stats_row = conn.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                SUM(CASE WHEN tenant_id = 1 THEN 1 ELSE 0 END) AS whale_rows
            FROM read_parquet('{clustered_glob}')
            """
        ).fetchone()
        top_tie_row = conn.execute(
            f"""
            SELECT revenue_micros, COUNT(*) AS tie_cnt
            FROM read_parquet('{clustered_glob}')
            WHERE tenant_id = 1
            GROUP BY 1
            ORDER BY 1 DESC
            LIMIT 1
            """
        ).fetchone()
    finally:
        conn.close()

    # Exact full-result parity across ALL tenants * Top 3 (1,500 rows at 500 tenants)
    if naive_res != heap_res:
        raise AssertionError(
            f"Bounded Top-K heap parity failure (len {len(naive_res)} vs {len(heap_res)})"
        )
    if naive_res != salted_res:
        raise AssertionError(
            f"Salted 32-way Top-K parity failure (len {len(naive_res)} vs {len(salted_res)})"
        )

    total_rows, whale_rows = int(stats_row[0]), int(stats_row[1])
    whale_share_pct = round((whale_rows / max(1, total_rows)) * 100.0, 2)
    top_rev_val, top_rev_ties = (int(top_tie_row[0]), int(top_tie_row[1])) if top_tie_row else (0, 0)

    heap_speedup = round(naive_sec / max(0.0001, heap_sec), 2)
    salted_speedup = round(naive_sec / max(0.0001, salted_sec), 2)
    naive_spill_mb = round(naive_spill / (1024 * 1024), 2)
    heap_spill_mb = round(heap_spill / (1024 * 1024), 2)
    salted_spill_mb = round(salted_spill / (1024 * 1024), 2)

    rows = [
        BenchmarkRow(
            experiment="Exp 5: Tenant Skew Top-K Window",
            variant="Naive PARTITION BY tenant_id Sort",
            bytes_scanned=scan_bytes,
            wall_time_sec=naive_sec,
            credits_per_run=compute_run_credits(naive_sec, "SMALL"),
            notes=(
                f"tenant 1 = {whale_rows:,} rows ({whale_share_pct}%); "
                f"peak spill={naive_spill_mb:,.2f} MB; {len(naive_res):,} rows verified"
            ),
        ),
        BenchmarkRow(
            experiment="Exp 5: Tenant Skew Top-K Window",
            variant="Bounded Top-K Heap + Post-Join",
            bytes_scanned=scan_bytes,
            wall_time_sec=heap_sec,
            credits_per_run=compute_run_credits(heap_sec, "SMALL"),
            notes=(
                f"O(N log K) Top-3 heap ({heap_speedup}x speed ratio); "
                f"spill={heap_spill_mb:,.2f} MB; {len(heap_res):,}/{len(naive_res):,} exact parity"
            ),
        ),
        BenchmarkRow(
            experiment="Exp 5: Tenant Skew Top-K Window",
            variant="Salted 32-Way Two-Stage Top-K",
            bytes_scanned=scan_bytes,
            wall_time_sec=salted_sec,
            credits_per_run=compute_run_credits(salted_sec, "SMALL"),
            notes=(
                f"32 salt buckets for MPP skew ({salted_speedup}x speed ratio); "
                f"spill={salted_spill_mb:,.2f} MB; {len(salted_res):,}/{len(naive_res):,} exact parity"
            ),
        ),
    ]
    return rows, {
        "top_whale_tenant": 1,
        "total_rows": total_rows,
        "whale_rows": whale_rows,
        "whale_share_pct": whale_share_pct,
        "verified_output_rows": len(naive_res),
        "top_revenue_value": top_rev_val,
        "top_revenue_tie_count_tenant_1": top_rev_ties,
        "speedup_x": heap_speedup,
        "salted_speedup_x": salted_speedup,
        "naive_spill_peak_mb": naive_spill_mb,
        "heap_spill_peak_mb": heap_spill_mb,
        "salted_spill_peak_mb": salted_spill_mb,
    }
