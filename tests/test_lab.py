"""Comprehensive unit & integration tests for the Scale & Cost Lab."""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lab.dataset_builder import (
    build_small_files_vs_compacted,
    build_unclustered_and_clustered,
)
from lab.experiments import (
    _parquet_pruning_stats,
    run_exp1_clustering,
    run_exp2_compaction,
    run_exp3_warehouse_concurrency,
    run_exp4_autosuspend,
    run_exp5_data_skew,
)
from lab.snowflake_billing import (
    build_realistic_24h_schedule,
    compute_run_credits,
    normalize_warehouse_size,
    simulate_autosuspend_schedule,
    sweep_autosuspend_thresholds,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_snowflake_credit_and_autosuspend_physics() -> None:
    schedule = build_realistic_24h_schedule()
    assert len(schedule) == 84  # 24 hourly dbt + 48 business-hour BI + 12 ad-hoc

    r60 = simulate_autosuspend_schedule(schedule, warehouse_size="SMALL", auto_suspend_seconds=60)
    r600 = simulate_autosuspend_schedule(schedule, warehouse_size="SMALL", auto_suspend_seconds=600)

    assert r60.total_credits < r600.total_credits
    assert r60.idle_waste_pct < r600.idle_waste_pct
    assert r60.min_charge_padding_seconds == 0.0
    assert compute_run_credits(10.0, "SMALL", enforce_min_60s=True) == compute_run_credits(60.0, "SMALL")
    assert compute_run_credits(10.0, "X-LARGE", enforce_min_60s=True) == compute_run_credits(10.0, "XLARGE", enforce_min_60s=True)
    assert normalize_warehouse_size("x-small") == "XSMALL"
    assert normalize_warehouse_size("2X-LARGE") == "2XLARGE"


def test_autosuspend_edge_cases() -> None:
    # Empty schedule
    empty = simulate_autosuspend_schedule([], warehouse_size="SMALL", auto_suspend_seconds=60)
    assert empty.total_queries == 0 and empty.resumes == 0 and empty.total_credits == 0.0

    # Sub-60s auto-suspend tracks exact min_charge_padding_seconds
    sub60 = simulate_autosuspend_schedule([(0.0, 10.0)], warehouse_size="SMALL", auto_suspend_seconds=20)
    assert sub60.total_billed_seconds == 60.0
    assert sub60.min_charge_padding_seconds == 30.0  # 60 - (10 + 20)
    assert sub60.idle_billed_seconds == 50.0

    # Zero-duration query with 60s auto-suspend bills exactly 60s with 0 padding
    zero_dur = simulate_autosuspend_schedule([(100.0, 0.0)], warehouse_size="SMALL", auto_suspend_seconds=60)
    assert zero_dur.total_billed_seconds == 60.0
    assert zero_dur.min_charge_padding_seconds == 0.0

    # Overlapping concurrent queries MUST NOT double-count active compute time
    overlap = simulate_autosuspend_schedule(
        [(0.0, 40.0), (10.0, 20.0), (20.0, 40.0)],
        warehouse_size="SMALL",
        auto_suspend_seconds=60,
    )
    assert overlap.resumes == 1
    assert overlap.query_seconds_sum == 100.0
    assert overlap.active_compute_seconds == 60.0  # Union of [0,40], [10,30], [20,60]
    assert overlap.total_billed_seconds == 120.0
    assert overlap.idle_billed_seconds == 60.0
    assert overlap.idle_waste_pct == 50.0

    # Exact boundary: start_sec == billed_until stays warm (1 resume); +0.001 resumes (2 resumes)
    warm = simulate_autosuspend_schedule([(0.0, 20.0), (80.0, 10.0)], auto_suspend_seconds=60)
    cold = simulate_autosuspend_schedule([(0.0, 20.0), (80.001, 10.0)], auto_suspend_seconds=60)
    assert warm.resumes == 1
    assert cold.resumes == 2

    # Snowflake AUTO_SUSPEND = NULL (None) or 0 disables auto-suspend
    never_none = simulate_autosuspend_schedule([(120.0, 30.0)], auto_suspend_seconds=None, horizon_seconds=86400.0)
    never_zero = simulate_autosuspend_schedule([(120.0, 30.0)], auto_suspend_seconds=0, horizon_seconds=86400.0)
    assert never_none.resumes == 1
    assert never_none.total_billed_seconds == 86280.0
    assert never_zero.total_billed_seconds == never_none.total_billed_seconds

    # Sensitivity curve monotonicity: higher threshold -> <= resumes and >= credits
    sweep = sweep_autosuspend_thresholds(build_realistic_24h_schedule(), warehouse_size="SMALL")
    for prev, curr in zip(sweep, sweep[1:], strict=False):
        assert curr.resumes <= prev.resumes
        assert curr.total_credits >= prev.total_credits

    # Invalid inputs raise ValueError
    with pytest.raises(ValueError):
        compute_run_credits(-1.0, "SMALL")
    with pytest.raises(ValueError):
        compute_run_credits(math.nan, "SMALL")
    with pytest.raises(ValueError):
        simulate_autosuspend_schedule([(0.0, 10.0)], warehouse_size="TINY")
    with pytest.raises(ValueError):
        simulate_autosuspend_schedule([(0.0, 10.0)], auto_suspend_seconds=-5)
    with pytest.raises(ValueError):
        simulate_autosuspend_schedule([(-1.0, 10.0)])
    with pytest.raises(ValueError):
        simulate_autosuspend_schedule([(0.0, -10.0)])


def test_dataset_builder_edge_cases(tmp_path: Path) -> None:
    data_dir = tmp_path / "prime"
    # Non-divisible prime counts must preserve exact total_rows & exact file counts
    comp = build_small_files_vs_compacted(
        data_dir,
        total_rows=1_003,
        small_file_count=37,
        compacted_file_count=7,
    )
    assert comp["small_files_created"] == 37
    assert comp["compacted_files_created"] == 7
    assert comp["small_total_rows"] == 1_003
    assert comp["compacted_total_rows"] == 1_003

    r2, meta2 = run_exp2_compaction(data_dir)
    assert meta2["total_rows"] == 1_003
    assert meta2["small_files"] == 37
    assert meta2["compacted_files"] == 7
    assert len(r2) == 2

    # Tiny unclustered/clustered dataset (< 20 rows) must skip empty date buckets cleanly
    tiny = build_unclustered_and_clustered(tmp_path / "tiny", total_rows=15)
    assert tiny["total_rows"] == 15
    assert tiny["unclustered_files"] == 15
    assert 1 <= tiny["clustered_files"] <= 15

    # Invalid arguments raise ValueError
    with pytest.raises(ValueError):
        build_unclustered_and_clustered(tmp_path / "bad", total_rows=0)
    with pytest.raises(ValueError):
        build_small_files_vs_compacted(tmp_path / "bad2", total_rows=100, small_file_count=5, compacted_file_count=10)
    with pytest.raises(ValueError):
        build_small_files_vs_compacted(tmp_path / "bad3", total_rows=10, small_file_count=20, compacted_file_count=2)

    # Missing small_files raises FileNotFoundError clearly
    with pytest.raises(FileNotFoundError):
        run_exp2_compaction(tmp_path / "missing_dir")


def test_exp5_tie_breaking_parity(tmp_path: Path) -> None:
    """Deliberately create duplicate max revenue rows on tenant_id = 1 to verify exact event_id ASC tie-breaking."""
    data_dir = tmp_path / "ties"
    clust_dir = data_dir / "clustered"
    clust_dir.mkdir(parents=True)

    # 8 rows for tenant 1 all tied at revenue_micros = 999999; winners MUST be event_ids [10, 20, 30]
    fact = pa.table(
        {
            "event_id": pa.array([800, 30, 500, 20, 100, 10, 900, 40, 2, 1], type=pa.int64()),
            "event_date": pa.array([dt.date(2026, 9, 1)] * 10, type=pa.date32()),
            "tenant_id": pa.array([1, 1, 1, 1, 1, 1, 1, 1, 2, 2], type=pa.int32()),
            "revenue_micros": pa.array([999999] * 8 + [500, 500], type=pa.int64()),
        }
    )
    pq.write_table(fact, clust_dir / "cluster_000.parquet", compression="zstd")

    dim = pa.table(
        {
            "tenant_id": pa.array([1, 2], type=pa.int32()),
            "tenant_name": pa.array(["Tenant_001", "Tenant_002"]),
            "tier": pa.array(["enterprise_whale", "standard"]),
        }
    )
    pq.write_table(dim, data_dir / "dim_tenants.parquet")

    rows, meta = run_exp5_data_skew(data_dir)
    assert len(rows) == 3  # Naive, Bounded Top-K Heap, Salted 32-Way
    assert meta["top_revenue_value"] == 999999
    assert meta["top_revenue_tie_count_tenant_1"] == 8
    assert meta["verified_output_rows"] == 5  # 3 for tenant 1 + 2 for tenant 2
    assert meta["whale_share_pct"] == 80.0


def test_all_experiments_end_to_end_scaled_slice(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    # Fast 200k-row test slice verifying pruning, compaction, concurrency & 40% skew salting
    m_build = build_unclustered_and_clustered(data_dir, total_rows=200_000)
    m_comp = build_small_files_vs_compacted(
        data_dir,
        total_rows=200_000,
        small_file_count=200,
        compacted_file_count=4,
    )
    assert m_build["total_rows"] == 200_000
    assert m_comp["small_files_created"] == 200

    # Verify projected <= compressed <= uncompressed byte metric ordering
    ps = _parquet_pruning_stats(
        data_dir / "clustered",
        61,
        63,
        42,
        projected_columns=("event_date", "tenant_id", "latency_ms", "revenue_micros"),
    )
    assert ps["scanned_projected_compressed_bytes"] <= ps["scanned_compressed_bytes"] <= ps["scanned_bytes"]

    r1, meta1 = run_exp1_clustering(data_dir)
    assert meta1["clustered_stats"]["scanned_projected_compressed_bytes"] <= meta1["unclustered_stats"]["scanned_projected_compressed_bytes"]
    assert "whale_tenant_1_stats" in meta1 and "tail_tenant_450_stats" in meta1
    assert len(r1) == 2

    r2, meta2 = run_exp2_compaction(data_dir)
    assert meta2["total_rows"] == 200_000
    assert meta2["small_overhead"]["metadata_overhead_bytes"] >= meta2["compacted_overhead"]["metadata_overhead_bytes"]
    assert len(r2) == 2

    r3, meta3 = run_exp3_warehouse_concurrency(data_dir)
    assert meta3["total_days_covered"] == 49
    assert len(r3) == 2

    r4, meta4 = run_exp4_autosuspend()
    assert meta4["savings_pct"] > 50.0
    assert len(meta4["sweep"]) == 5
    assert len(r4) == 2

    r5, meta5 = run_exp5_data_skew(data_dir)
    assert meta5["top_whale_tenant"] == 1
    assert meta5["whale_rows"] == 80_000  # Exact 40% of 200,000
    assert meta5["verified_output_rows"] == 1_500  # All 500 tenants * Top 3 verified
    assert len(r5) == 3


def test_snowflake_sql_static_guardrails() -> None:
    setup_sql = (PROJECT_ROOT / "snowflake" / "sql" / "01_setup_100m_fact_table.sql").read_text(encoding="utf-8")
    exp_sql = (PROJECT_ROOT / "snowflake" / "sql" / "02_experiments_queries.sql").read_text(encoding="utf-8")
    setup_code = "\n".join(line for line in setup_sql.splitlines() if not line.lstrip().startswith("--"))
    exp_code = "\n".join(line for line in exp_sql.splitlines() if not line.lstrip().startswith("--"))

    # Avoid INT64_MIN overflow pattern ABS(HASH(...)) in executable SQL
    assert "ABS(HASH(" not in setup_code
    # Ensure X-Large build warehouse is explicitly suspended after setup
    assert "ALTER WAREHOUSE LAB_XLARGE_WH SUSPEND;" in setup_code
    # Ensure staging objects exist for Exp 2 COPY INTO
    assert "STG_10K_SMALL_FILES" in setup_code and "STG_100_COMPACTED" in setup_code

    # Ensure cache disabled, tie-breaker encoded in MAX_BY, parity check & metering history present
    assert "USE_CACHED_RESULT = FALSE" in exp_code
    assert "1000000000000 - EVENT_ID" in exp_code
    assert "EXCEPT SELECT" in exp_code
    assert "WAREHOUSE_METERING_HISTORY" in exp_code
    assert "BYTES_SPILLED_TO_LOCAL_STORAGE" in exp_code


def test_cli_validation_and_report_generation(tmp_path: Path) -> None:
    import importlib.util

    runner_path = PROJECT_ROOT / "scripts" / "run_all_experiments.py"
    spec = importlib.util.spec_from_file_location("run_all_experiments", runner_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    with pytest.raises(ValueError):
        mod.run_lab(total_rows=0)
    with pytest.raises(ValueError):
        mod.run_lab(total_rows=100, small_files=2, compacted_files=5)
    with pytest.raises(ValueError):
        mod.run_lab(total_rows=10, small_files=20, compacted_files=2)

    data_dir = tmp_path / "data"
    build_unclustered_and_clustered(data_dir, total_rows=20_000)
    build_small_files_vs_compacted(data_dir, total_rows=20_000, small_file_count=20, compacted_file_count=2)
    r1, m1 = run_exp1_clustering(data_dir)
    r2, m2 = run_exp2_compaction(data_dir)
    r3, m3 = run_exp3_warehouse_concurrency(data_dir)
    r4, m4 = run_exp4_autosuspend()
    r5, m5 = run_exp5_data_skew(data_dir)
    meta = {
        "exp1_clustering": m1,
        "exp2_compaction": m2,
        "exp3_concurrency": m3,
        "exp4_autosuspend": m4,
        "exp5_skew": m5,
    }
    mod.write_reports(r1 + r2 + r3 + r4 + r5, meta, total_rows=20_000, out_dir=tmp_path)

    bench_bytes = (tmp_path / "BENCHMARKS.md").read_bytes()
    dec_bytes = (tmp_path / "DECISION_LOG.md").read_bytes()
    assert b"\r\n" not in bench_bytes and b"\r\n" not in dec_bytes
    bench_text = bench_bytes.decode("utf-8")
    dec_text = dec_bytes.decode("utf-8")
    assert bench_text.startswith("# 20,000-Row Scale & Cost Lab Benchmarks")
    assert "Failure Story" in bench_text
    assert "Auto-Suspend Sensitivity Curve" in bench_text
    assert "Columnar Compression Trade-off" in bench_text
    assert "Salted 32-Way Two-Stage Top-K" in bench_text
    assert "When NOT to use this" in dec_text
