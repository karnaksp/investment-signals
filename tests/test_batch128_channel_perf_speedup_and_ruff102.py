"""Batch 128 tests: channel_performance_card speedup & permanent 102-rule ruff guard (zero RUF005)."""

from __future__ import annotations

from datetime import date, datetime, timezone
import shutil
import subprocess

import pytest

from tinvest_signal_engine.adapters.channel_performance_card import (
    _cached_shadow_mask,
    render_channel_performance_png,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    HorizonBucketSummary,
    SignalOutcomeObservation,
    SignalTypeSummary,
)

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_RUFF_102_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039"
)


def _sample_weekly_report() -> ChannelPerformanceReport:
    obs1 = SignalOutcomeObservation(
        signal_id="s1",
        ticker="SMLT",
        instrument_id="SMLT_TQBR",
        signal_type="aggressive_trade_burst",
        direction="long",
        detected_at=datetime(2026, 12, 16, 10, 15, tzinfo=timezone.utc),
        entry_price=1120.0,
        best_return_pct=4.12,
        best_horizon_seconds=900,
    )
    obs2 = SignalOutcomeObservation(
        signal_id="s2",
        ticker="NGF7",
        instrument_id="NGF7_SPBFUT",
        signal_type="bull_trap_short",
        direction="short",
        detected_at=datetime(2026, 12, 17, 14, 5, tzinfo=timezone.utc),
        entry_price=3.72,
        best_return_pct=2.84,
        best_horizon_seconds=300,
    )
    obs3 = SignalOutcomeObservation(
        signal_id="s3",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="price_jump",
        direction="long",
        detected_at=datetime(2026, 12, 18, 11, 20, tzinfo=timezone.utc),
        entry_price=270.4,
        best_return_pct=-0.35,
        best_horizon_seconds=60,
    )
    return ChannelPerformanceReport(
        period_start=date(2026, 12, 14),
        period_end=date(2026, 12, 19),
        total_evaluated=3,
        positive_count=2,
        negative_count=1,
        total_return_pct=6.61,
        avg_positive_return_pct=3.48,
        avg_negative_return_pct=-0.35,
        median_realization_minutes=5.0,
        equity_curve=(0.0, 4.12, 6.96, 6.61),
        by_horizon=(
            HorizonBucketSummary(60, "1 м", 1, 0, -0.35, -0.35),
            HorizonBucketSummary(300, "5 м", 1, 1, 2.84, 2.84),
            HorizonBucketSummary(900, "15 м", 1, 1, 4.12, 4.12),
        ),
        best_signal=obs1,
        top_signals=(obs1, obs2),
        by_type=(
            SignalTypeSummary("Всплеск сделок", 1, 1, 4.12, 4.12, "SMLT"),
            SignalTypeSummary("Ложный пробой", 1, 1, 2.84, 2.84, "NGF7"),
            SignalTypeSummary("Импульс цены", 1, 0, -0.35, -0.35, "SBER"),
        ),
        observations=(obs1, obs2, obs3),
    )


def test_channel_performance_shadow_mask_cache_reuses_and_renders() -> None:
    _cached_shadow_mask.cache_clear()
    report = _sample_weekly_report()
    png1 = render_channel_performance_png(report)
    png2 = render_channel_performance_png(report)
    assert png1.startswith(_PNG_MAGIC) and len(png1) > 10_000
    assert png1 == png2
    assert _cached_shadow_mask.cache_info().hits >= 2


def test_ruff_102_rule_selector_count_and_zero_warnings() -> None:
    rules = _RUFF_102_RULES.split(",")
    assert len(rules) == 102
    assert len(set(rules)) == 102
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_102_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 102-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"
