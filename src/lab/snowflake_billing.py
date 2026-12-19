"""Snowflake warehouse credit billing model & auto-suspend trace simulator.

Follows Snowflake's Virtual Warehouse metering rules:
- Credits/hour by size: XSMALL=1, SMALL=2, MEDIUM=4, LARGE=8, XLARGE=16, 2XLARGE=32
- Minimum 60-second charge on every warehouse resume from SUSPENDED state
- Per-second billing thereafter until ``auto_suspend_seconds`` of idle time elapses
- ``AUTO_SUSPEND = 0`` or ``NULL`` (``None``) disables auto-suspend (warehouse stays
  running until the end of ``horizon_seconds`` or the last query finishes)
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

WAREHOUSE_CREDITS_PER_HOUR: dict[str, float] = {
    "XSMALL": 1.0,
    "SMALL": 2.0,
    "MEDIUM": 4.0,
    "LARGE": 8.0,
    "XLARGE": 16.0,
    "2XLARGE": 32.0,
}


def normalize_warehouse_size(warehouse_size: str) -> str:
    """Normalize Snowflake warehouse size spellings (e.g. 'X-LARGE' -> 'XLARGE')."""
    normalized = warehouse_size.strip().upper().replace("-", "").replace("_", "").replace(" ", "")
    if normalized not in WAREHOUSE_CREDITS_PER_HOUR:
        valid = ", ".join(sorted(WAREHOUSE_CREDITS_PER_HOUR))
        raise ValueError(f"Unsupported warehouse_size {warehouse_size!r}; expected one of: {valid}")
    return normalized


def compute_run_credits(wall_time_sec: float, warehouse_size: str, enforce_min_60s: bool = False) -> float:
    """Compute Snowflake credits for a query or isolated cold-start run."""
    if not math.isfinite(wall_time_sec) or wall_time_sec < 0.0:
        raise ValueError(f"wall_time_sec must be finite and >= 0, got {wall_time_sec!r}")
    norm_size = normalize_warehouse_size(warehouse_size)
    rate_per_sec = WAREHOUSE_CREDITS_PER_HOUR[norm_size] / 3600.0
    billed_sec = max(60.0, wall_time_sec) if enforce_min_60s else wall_time_sec
    return round(billed_sec * rate_per_sec, 6)


def _merge_active_seconds(intervals: Sequence[tuple[float, float]]) -> float:
    """Return union length of [start, end] intervals so overlapping queries are not double-counted."""
    if not intervals:
        return 0.0
    ordered = sorted(intervals, key=lambda x: (x[0], x[1]))
    cur_start, cur_end = ordered[0]
    total = 0.0
    for start, end in ordered[1:]:
        if start <= cur_end:
            cur_end = max(cur_end, end)
        else:
            total += cur_end - cur_start
            cur_start, cur_end = start, end
    total += cur_end - cur_start
    return total


@dataclass
class AutoSuspendResult:
    auto_suspend_seconds: int | None
    warehouse_size: str
    total_queries: int
    resumes: int
    active_compute_seconds: float
    query_seconds_sum: float
    idle_billed_seconds: float
    min_charge_padding_seconds: float
    total_billed_seconds: float
    total_credits: float
    idle_waste_pct: float


def simulate_autosuspend_schedule(
    query_intervals: Sequence[tuple[float, float]],
    warehouse_size: str = "SMALL",
    auto_suspend_seconds: int | None = 60,
    horizon_seconds: float | None = None,
) -> AutoSuspendResult:
    """Simulate query arrival intervals ``[(start_sec, duration_sec), ...]`` under auto-suspend.

    Each query either hits an already-RUNNING warehouse or triggers a resume
    (subject to Snowflake's 60-second minimum billing window per resume).
    Passing ``auto_suspend_seconds=None`` or ``0`` matches Snowflake's DDL rule
    where auto-suspend is disabled; the warehouse stays billed until
    ``max(last_query_end, horizon_seconds)``.

    Note: Snowflake accepts ``1 <= AUTO_SUSPEND < 60`` in DDL, though its
    background monitor checks roughly once per minute. This simulator applies
    the configured value literally so sub-60s ``min_charge_padding_seconds``
    behavior can also be verified.
    """
    norm_size = normalize_warehouse_size(warehouse_size)
    if auto_suspend_seconds is not None and auto_suspend_seconds < 0:
        raise ValueError(f"auto_suspend_seconds must be >= 0 or None, got {auto_suspend_seconds!r}")
    if horizon_seconds is not None and (not math.isfinite(horizon_seconds) or horizon_seconds < 0.0):
        raise ValueError(f"horizon_seconds must be finite and >= 0, got {horizon_seconds!r}")

    if not query_intervals:
        return AutoSuspendResult(
            auto_suspend_seconds=auto_suspend_seconds,
            warehouse_size=norm_size,
            total_queries=0,
            resumes=0,
            active_compute_seconds=0.0,
            query_seconds_sum=0.0,
            idle_billed_seconds=0.0,
            min_charge_padding_seconds=0.0,
            total_billed_seconds=0.0,
            total_credits=0.0,
            idle_waste_pct=0.0,
        )

    validated: list[tuple[float, float]] = []
    for start_sec, dur_sec in query_intervals:
        if not math.isfinite(start_sec) or start_sec < 0.0:
            raise ValueError(f"Query start_sec must be finite and >= 0, got {start_sec!r}")
        if not math.isfinite(dur_sec) or dur_sec < 0.0:
            raise ValueError(f"Query dur_sec must be finite and >= 0, got {dur_sec!r}")
        validated.append((float(start_sec), float(dur_sec)))

    ordered = sorted(validated, key=lambda x: (x[0], x[1]))
    query_sum = sum(dur for _, dur in ordered)
    total_active = _merge_active_seconds([(s, s + d) for s, d in ordered])

    never_suspend = auto_suspend_seconds is None or auto_suspend_seconds == 0
    total_billed = 0.0
    total_padding = 0.0
    resumes = 0

    if never_suspend:
        resumes = 1
        first_start = ordered[0][0]
        last_end = max(s + d for s, d in ordered)
        window_end = max(last_end, horizon_seconds) if horizon_seconds is not None else last_end
        raw_window = window_end - first_start
        billed_window = max(60.0, raw_window)
        total_billed = billed_window
        total_padding = billed_window - raw_window
    else:
        assert auto_suspend_seconds is not None
        active_end = -1.0
        billed_until = -1.0
        resume_start = -1.0

        for start_sec, dur_sec in ordered:
            q_end = start_sec + dur_sec
            if start_sec > billed_until:
                if resumes > 0:
                    raw_window = billed_until - resume_start
                    billed_window = max(60.0, raw_window)
                    total_billed += billed_window
                    total_padding += billed_window - raw_window
                resumes += 1
                resume_start = start_sec
                active_end = q_end
                billed_until = q_end + auto_suspend_seconds
            else:
                active_end = max(active_end, q_end)
                billed_until = max(billed_until, active_end + auto_suspend_seconds)

        if resumes > 0:
            raw_window = billed_until - resume_start
            billed_window = max(60.0, raw_window)
            total_billed += billed_window
            total_padding += billed_window - raw_window

    idle_billed = max(0.0, total_billed - total_active)
    rate_per_sec = WAREHOUSE_CREDITS_PER_HOUR[norm_size] / 3600.0
    credits = total_billed * rate_per_sec
    waste_pct = (idle_billed / total_billed * 100.0) if total_billed > 0 else 0.0

    return AutoSuspendResult(
        auto_suspend_seconds=auto_suspend_seconds,
        warehouse_size=norm_size,
        total_queries=len(ordered),
        resumes=resumes,
        active_compute_seconds=round(total_active, 2),
        query_seconds_sum=round(query_sum, 2),
        idle_billed_seconds=round(idle_billed, 2),
        min_charge_padding_seconds=round(total_padding, 2),
        total_billed_seconds=round(total_billed, 2),
        total_credits=round(credits, 4),
        idle_waste_pct=round(waste_pct, 2),
    )


def sweep_autosuspend_thresholds(
    query_intervals: Sequence[tuple[float, float]],
    warehouse_size: str = "SMALL",
    thresholds: Sequence[int | None] = (60, 120, 300, 600, None),
    horizon_seconds: float = 86400.0,
) -> list[AutoSuspendResult]:
    """Evaluate a cost-vs-resumes sensitivity curve across auto-suspend settings."""
    return [
        simulate_autosuspend_schedule(
            query_intervals,
            warehouse_size=warehouse_size,
            auto_suspend_seconds=threshold,
            horizon_seconds=horizon_seconds,
        )
        for threshold in thresholds
    ]


def build_realistic_24h_schedule() -> list[tuple[float, float]]:
    """Build a deterministic 24-hour workload trace (84 total queries):

    - 24 hourly dbt incremental transforms (42s runtime, at :02 past each hour)
    - 48 BI dashboard refreshes every 15m from 08:05 to 19:50 (18s runtime)
    - 12 ad-hoc analyst queries every 45m from 09:08 to 17:23 (25s runtime)
    """
    events: list[tuple[float, float]] = []
    for hour in range(24):
        events.append((hour * 3600.0 + 120.0, 42.0))
    for step in range(48):
        t = 8 * 3600.0 + step * 900.0 + 300.0
        events.append((t, 18.0))
    for idx in range(12):
        events.append((9 * 3600.0 + idx * 2700.0 + 480.0, 25.0))
    return sorted(events)
