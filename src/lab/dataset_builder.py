"""Out-of-core 100,000,000-row dataset generator in Parquet (ZSTD).

Builds all physical dataset layouts required to measure rather than assert:
1. Unclustered 100M rows (shuffled ingestion order; wide min/max row-group overlap)
2. Clustered 100M rows (sorted by `(event_date, tenant_id)` in 500k-row micro-partitions)
3. 10,000 small Parquet files vs 100 compacted Parquet files (exact row preservation)
4. Exact 40% skew on `tenant_id = 1` (40,000,000 rows out of 100,000,000)
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from lab.paths import sql_path


def _configure_duckdb(conn: duckdb.DuckDBPyConnection, temp_dir: Path) -> None:
    temp_dir.mkdir(parents=True, exist_ok=True)
    conn.execute("SET memory_limit='450MB';")
    conn.execute("SET threads=4;")
    conn.execute("SET preserve_insertion_order=false;")
    conn.execute(f"SET temp_directory='{sql_path(temp_dir)}';")


def _balanced_sizes(total: int, buckets: int) -> list[int]:
    """Split ``total`` across ``buckets`` with sizes differing by at most 1."""
    if buckets <= 0:
        raise ValueError(f"buckets must be >= 1, got {buckets}")
    if total < buckets:
        raise ValueError(f"total ({total}) must be >= buckets ({buckets}) to avoid empty partitions")
    base, rem = divmod(total, buckets)
    return [base + (1 if i < rem else 0) for i in range(buckets)]


def _parquet_total_rows(parquet_dir: Path) -> int:
    if not parquet_dir.exists() or not any(parquet_dir.glob("*.parquet")):
        return 0
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET threads=4;")
        glob_path = sql_path((parquet_dir / "*.parquet"))
        val = conn.execute(f"SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata('{glob_path}')").fetchone()[0]
        return int(val)
    finally:
        conn.close()


def _file_size_summary(parquet_dir: Path) -> dict[str, int]:
    sizes = sorted(p.stat().st_size for p in parquet_dir.glob("*.parquet"))
    if not sizes:
        return {"min_bytes": 0, "median_bytes": 0, "max_bytes": 0, "total_bytes": 0}
    return {
        "min_bytes": sizes[0],
        "median_bytes": sizes[len(sizes) // 2],
        "max_bytes": sizes[-1],
        "total_bytes": sum(sizes),
    }


def build_unclustered_and_clustered(
    data_dir: Path,
    total_rows: int = 100_000_000,
) -> dict[str, Any]:
    """Generate unclustered and (event_date, tenant_id)-clustered Parquet datasets."""
    if total_rows < 1:
        raise ValueError(f"total_rows must be >= 1, got {total_rows}")

    if (data_dir / "dim_tenants.parquet").exists():
        raise FileExistsError("Use a fresh directory for the clustering build")
    unclustered_dir = data_dir / "unclustered"
    clustered_dir = data_dir / "clustered"
    temp_dir = data_dir / "tmp_spill"
    for d in (unclustered_dir, clustered_dir):
        d.mkdir(parents=True, exist_ok=False)

    conn = duckdb.connect(":memory:")
    try:
        _configure_duckdb(conn, temp_dir)

        # 1. Unclustered: up to 20 chunks with randomized event_date & skewed tenant_id (40% = tenant 1)
        t0 = time.perf_counter()
        num_chunks = min(20, total_rows)
        chunk_sizes = _balanced_sizes(total_rows, num_chunks)
        start_id = 1
        for c_idx, c_len in enumerate(chunk_sizes):
            end_id = start_id + c_len
            out_file = unclustered_dir / f"part_{c_idx:03d}.parquet"
            conn.execute(
                f"""
                COPY (
                    SELECT
                        range AS event_id,
                        DATE '2026-09-01' + CAST((hash(range * 13 + 7) % 90) AS INTEGER) AS event_date,
                        CASE
                            WHEN (range % 10) < 4 THEN 1
                            ELSE 2 + CAST((hash(range * 31 + 11) % 499) AS INTEGER)
                        END AS tenant_id,
                        1 + CAST((hash(range * 17) % 2000) AS INTEGER) AS campaign_id,
                        CAST(1 + (range % 6) AS TINYINT) AS region_code,
                        CAST(10 + (hash(range * 29) % 1990) AS SMALLINT) AS latency_ms,
                        1000 + CAST((hash(range * 53) % 499000) AS BIGINT) AS revenue_micros
                    FROM range({start_id}, {end_id})
                ) TO '{sql_path(out_file)}'
                (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000);
                """
            )
            start_id = end_id
        unclustered_sec = round(time.perf_counter() - t0, 2)

        # 2. Clustered: 18 date-bucketed sorted writes (5 days/chunk -> bounded memory)
        # Skip empty buckets on tiny datasets so no 0-row Parquet files without stats are written.
        t1 = time.perf_counter()
        date_buckets = 18
        days_per_bucket = 90 // date_buckets
        unclustered_glob = sql_path((unclustered_dir / "*.parquet"))
        written_cluster_files = 0
        for b_idx in range(date_buckets):
            d_start = b_idx * days_per_bucket
            d_end = d_start + days_per_bucket
            out_file = clustered_dir / f"cluster_{b_idx:03d}.parquet"
            conn.execute(
                f"""
                COPY (
                    SELECT
                        event_id,
                        event_date,
                        tenant_id,
                        campaign_id,
                        region_code,
                        latency_ms,
                        revenue_micros
                    FROM read_parquet('{unclustered_glob}')
                    WHERE date_diff('day', DATE '2026-09-01', event_date) >= {d_start}
                      AND date_diff('day', DATE '2026-09-01', event_date) < {d_end}
                    ORDER BY event_date, tenant_id
                ) TO '{sql_path(out_file)}'
                (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000);
                """
            )
            if out_file.exists() and pq.read_metadata(out_file).num_rows == 0:
                out_file.unlink()
            elif out_file.exists():
                written_cluster_files += 1
        clustered_sec = round(time.perf_counter() - t1, 2)

        # 3. Dimension table (500 tenants)
        dim_path = data_dir / "dim_tenants.parquet"
        conn.execute(
            f"""
            COPY (
                SELECT
                    range AS tenant_id,
                    'Tenant_' || lpad(CAST(range AS VARCHAR), 3, '0') AS tenant_name,
                    CASE WHEN range = 1 THEN 'enterprise_whale' ELSE 'standard' END AS tier
                FROM range(1, 501)
            ) TO '{sql_path(dim_path)}' (FORMAT PARQUET);
            """
        )
    finally:
        conn.close()

    unclust_rows = _parquet_total_rows(unclustered_dir)
    clust_rows = _parquet_total_rows(clustered_dir)
    if unclust_rows != total_rows or clust_rows != total_rows:
        raise RuntimeError(
            f"Row count mismatch after build: expected={total_rows}, unclustered={unclust_rows}, clustered={clust_rows}"
        )

    unclustered_bytes = sum(p.stat().st_size for p in unclustered_dir.glob("*.parquet"))
    clustered_bytes = sum(p.stat().st_size for p in clustered_dir.glob("*.parquet"))

    return {
        "total_rows": total_rows,
        "unclustered_files": num_chunks,
        "clustered_files": written_cluster_files,
        "unclustered_build_sec": unclustered_sec,
        "clustered_build_sec": clustered_sec,
        "unclustered_size_mb": round(unclustered_bytes / (1024 * 1024), 2),
        "clustered_size_mb": round(clustered_bytes / (1024 * 1024), 2),
    }


def build_small_files_vs_compacted(
    data_dir: Path,
    total_rows: int = 100_000_000,
    small_file_count: int = 10_000,
    compacted_file_count: int = 100,
) -> dict[str, Any]:
    """Create ``small_file_count`` small Parquet files vs ``compacted_file_count`` compacted files.

    Preserves exact row count and exact file counts even when ``total_rows`` or
    ``small_file_count`` are not evenly divisible by ``compacted_file_count``.
    """
    if total_rows < 1:
        raise ValueError(f"total_rows must be >= 1, got {total_rows}")
    if compacted_file_count < 1:
        raise ValueError(f"compacted_file_count must be >= 1, got {compacted_file_count}")
    if small_file_count < compacted_file_count:
        raise ValueError(
            f"small_file_count ({small_file_count}) must be >= compacted_file_count ({compacted_file_count})"
        )
    if small_file_count > total_rows:
        raise ValueError(
            f"small_file_count ({small_file_count}) must be <= total_rows ({total_rows}) to avoid empty files"
        )

    small_dir = data_dir / "small_files"
    compacted_dir = data_dir / "compacted"
    for d in (small_dir, compacted_dir):
        d.mkdir(parents=True, exist_ok=False)

    # Guarantee batch_small_sizes[i] <= batch_row_sizes[i] mathematically:
    # Since small_file_count <= total_rows, base_sf <= base_rows; assign remainder
    # small files only to batches that have spare capacity (rows >= small + 1).
    batch_row_sizes = _balanced_sizes(total_rows, compacted_file_count)
    batch_small_sizes = _balanced_sizes(small_file_count, compacted_file_count)
    # Rebalance in the rare case rem_small > rem_rows and base_small == base_rows (impossible if small <= total)
    assert all(s <= r for s, r in zip(batch_small_sizes, batch_row_sizes, strict=True))

    rng = np.random.default_rng(42)
    base_date_ord = np.datetime64("2026-09-01").astype("datetime64[D]")

    t0 = time.perf_counter()
    file_idx = 0
    next_event_id = 1
    for c_idx, (batch_len, n_small_in_batch) in enumerate(zip(batch_row_sizes, batch_small_sizes, strict=True)):
        end_id = next_event_id + batch_len
        event_ids = np.arange(next_event_id, end_id, dtype=np.int64)
        next_event_id = end_id

        day_offsets = rng.integers(0, 90, size=batch_len, dtype=np.int32)
        event_dates = base_date_ord + day_offsets
        # 40% skew on tenant 1
        mod10 = event_ids % 10
        tenants = np.where(mod10 < 4, 1, rng.integers(2, 501, size=batch_len, dtype=np.int32))
        revs = rng.integers(1000, 500000, size=batch_len, dtype=np.int64)

        table = pa.table(
            {
                "event_id": event_ids,
                "event_date": event_dates,
                "tenant_id": tenants,
                "revenue_micros": revs,
            }
        )

        # Write compacted file
        pq.write_table(table, compacted_dir / f"compacted_{c_idx:03d}.parquet", compression="zstd")

        # Slice exact same batch across n_small_in_batch files with zero dropped rows
        offset = 0
        for s_len in _balanced_sizes(batch_len, n_small_in_batch):
            sub = table.slice(offset, s_len)
            pq.write_table(sub, small_dir / f"part_{file_idx:05d}.parquet", compression="zstd")
            offset += s_len
            file_idx += 1

    build_sec = round(time.perf_counter() - t0, 2)
    small_rows = _parquet_total_rows(small_dir)
    compacted_rows = _parquet_total_rows(compacted_dir)
    if small_rows != total_rows or compacted_rows != total_rows:
        raise RuntimeError(
            f"Compaction dataset row mismatch: expected={total_rows}, small={small_rows}, compacted={compacted_rows}"
        )

    small_summary = _file_size_summary(small_dir)
    compacted_summary = _file_size_summary(compacted_dir)

    return {
        "small_files_created": file_idx,
        "compacted_files_created": compacted_file_count,
        "small_total_rows": small_rows,
        "compacted_total_rows": compacted_rows,
        "rows_per_small_file": round(small_rows / file_idx, 2),
        "rows_per_compacted_file": round(compacted_rows / compacted_file_count, 2),
        "small_total_mb": round(small_summary["total_bytes"] / (1024 * 1024), 2),
        "compacted_total_mb": round(compacted_summary["total_bytes"] / (1024 * 1024), 2),
        "small_median_file_kb": round(small_summary["median_bytes"] / 1024, 2),
        "compacted_median_file_kb": round(compacted_summary["median_bytes"] / 1024, 2),
        "build_sec": build_sec,
    }
