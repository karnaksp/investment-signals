"""Unit tests for conservative short-term TP compression and buffered sweep stop-losses."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    evaluate_tracked_signal,
)
from tinvest_signal_engine.domain.trade_sizing import (
    calibrate_short_term_levels,
    extract_trade_sizing,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.signal_interpretation import build_signal_interpretation


def test_crh7_pdl_sweep_long_lowers_target_and_buffers_stop() -> None:
    raw_payload = {
        "trigger_close": 12.661,
        "invalidation_price": 12.644,
        "sweep_extreme": 12.644,
        "prev_day_low": 12.656,
        "swept_level": 12.656,
        "target_price": 12.6889,
        "rejection_atr_multiple": 4.0,
        "sweep_bps": 9.5,
    }
    cal = calibrate_short_term_levels(raw_payload, ticker="CRH7", signal_type="pdl_sweep_long")
    assert cal["levels_calibrated"] is True
    assert cal["raw_target_price"] == 12.6889
    assert cal["raw_invalidation_price"] == 12.644
    # Stretched 4xATR -> target compressed lower (strictly below 12.68)
    assert 12.661 < cal["target_price"] < 12.680
    # Stop buffered beyond wick with FX min stop floor 0.22%
    assert cal["invalidation_price"] < 12.636

    # Idempotent on second call
    cal2 = calibrate_short_term_levels(cal, ticker="CRH7", signal_type="pdl_sweep_long")
    assert cal2["target_price"] == cal["target_price"]
    assert cal2["invalidation_price"] == cal["invalidation_price"]

    plan = extract_trade_sizing(cal, signal_type="pdl_sweep_long")
    assert plan is not None
    assert plan.direction == "long"
    assert plan.stop_price == cal["invalidation_price"]
    assert plan.target_price == cal["target_price"]

    sig = TriggerSignal(
        signal_id="crh7-1",
        detected_at=datetime(2026, 12, 21, 6, 10, tzinfo=UTC),
        instrument_id="CRH7_SPBFUT",
        ticker="CRH7",
        class_code="SPBFUT",
        alias="CR",
        source_event_type="bar_5m",
        signal_type="pdl_sweep_long",
        severity="high",
        metric_value=4.0,
        baseline_value=1.0,
        z_score=3.0,
        window_seconds=300,
        summary="",
        payload=cal,
    )
    interp = build_signal_interpretation(sig)
    assert f"{cal['target_price']:.4f}".replace(".", ",") in interp["headline_ru"]
    assert f"{cal['invalidation_price']:.4f}".replace(".", ",") in interp["headline_ru"]


def test_ngz6_bull_trap_short_raises_target_and_widens_stop() -> None:
    raw = {
        "trigger_close": 3.591,
        "fakeout_peak": 3.600,
        "invalidation_price": 3.600,
        "target_price": 3.5838,
        "flush_atr_multiple": 2.1,
    }
    cal = calibrate_short_term_levels(raw, ticker="NGZ6", signal_type="bull_trap_short")
    assert cal["levels_calibrated"] is True
    assert 3.5838 < cal["target_price"] < 3.591
    assert cal["invalidation_price"] >= 3.613  # NG 0.65% min stop floor

    sig = TriggerSignal(
        signal_id="ngz6-1",
        detected_at=datetime(2026, 12, 20, 15, 55, tzinfo=UTC),
        instrument_id="NGZ6_SPBFUT",
        ticker="NGZ6",
        class_code="SPBFUT",
        alias="NG",
        source_event_type="bar_5m",
        signal_type="bull_trap_short",
        severity="high",
        metric_value=2.1,
        baseline_value=1.0,
        z_score=2.5,
        window_seconds=300,
        summary="",
        payload=cal,
    )
    interp = build_signal_interpretation(sig)
    assert f"{cal['invalidation_price']:.4f}".replace(".", ",") in interp["headline_ru"]
    assert f"{cal['target_price']:.4f}".replace(".", ",") in interp["headline_ru"]


def test_rual_equity_level_calibration_and_bear_trap_headline() -> None:
    raw = {
        "trigger_close": 19.84,
        "spring_low": 19.78,
        "invalidation_price": 19.78,
        "target_price": 19.9075,
        "reclaim_atr_multiple": 2.5,
    }
    cal = calibrate_short_term_levels(raw, ticker="RUAL", signal_type="bear_trap_long")
    assert cal["levels_calibrated"] is True
    assert 19.84 < cal["target_price"] < 19.9075
    # Default MOEX equity min stop floor 0.40% -> <= 19.7606
    assert cal["invalidation_price"] <= 19.761

    sig = TriggerSignal(
        signal_id="rual-1",
        detected_at=datetime(2026, 12, 21, 6, 5, tzinfo=UTC),
        instrument_id="RUAL_TQBR",
        ticker="RUAL",
        class_code="TQBR",
        alias="RUAL",
        source_event_type="bar_5m",
        signal_type="bear_trap_long",
        severity="high",
        metric_value=2.5,
        baseline_value=1.0,
        z_score=2.5,
        window_seconds=300,
        summary="",
        payload=cal,
    )
    interp = build_signal_interpretation(sig)
    assert f"{cal['invalidation_price']:.4f}".replace(".", ",") in interp["headline_ru"]


def test_lifecycle_breakeven_triggers_before_conservative_target() -> None:
    t0 = datetime(2026, 12, 21, 6, 10, tzinfo=UTC)
    tracked = TrackedSignal(
        signal_id="crh7-be",
        ticker="CRH7",
        instrument_id="CRH7_SPBFUT",
        signal_type="pdl_sweep_long",
        direction="long",
        entry_price=12.661,
        stop_price=12.633,  # risk = 0.028
        target_price=12.676,  # target = 0.015 (65% = 0.00975 -> 12.67075)
        chat_id="-1001",
        message_id=1,
        message_thread_id=None,
        opened_at=t0,
    )
    updated, upd = evaluate_tracked_signal(tracked, current_price=12.672, now=t0 + timedelta(minutes=8))
    assert upd is not None
    assert upd.kind == "BREAKEVEN"
    assert updated.breakeven_notified is True
