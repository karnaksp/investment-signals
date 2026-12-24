"""Unit tests for alpha turnaround upgrades (thin-session guard, Smart Recovery shadow audit, confirmed_impulse levels)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import DeliveryPolicy
from tinvest_signal_engine.domain.indicators.microstructure import (
    compute_confirmed_impulse_levels,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    is_thin_session_blocked_signal,
    simulate_shadow_bar_path_bps,
)
from tinvest_signal_engine.models import TriggerSignal


def test_thin_session_guard_blocks_general_5m_but_keeps_thin_specialists() -> None:
    morning_msk = datetime(2026, 12, 22, 5, 30, tzinfo=UTC)  # 08:30 MSK
    main_msk = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)  # 13:00 MSK
    evening_msk = datetime(2026, 12, 22, 17, 0, tzinfo=UTC)  # 20:00 MSK
    weekend_msk = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)  # Sunday 13:00 MSK

    for st in ("bull_trap_short", "bear_trap_long", "fvg_retest_short", "absorption_pinbar_long"):
        assert is_thin_session_blocked_signal(st, morning_msk) is True
        assert is_thin_session_blocked_signal(st, evening_msk) is True
        assert is_thin_session_blocked_signal(st, weekend_msk) is True
        assert is_thin_session_blocked_signal(st, main_msk) is False

    # Thin-market specialists MUST remain allowed outside main session
    for st in (
        "evening_thin_dislocation_long",
        "evening_thin_dislocation_short",
        "morning_open_gap_play_long",
        "prev_day_dump_open_bounce_long",
        "weekend_neo_anchor_fade_long",
        "global_crypto_lead_lag_long",
    ):
        assert is_thin_session_blocked_signal(st, morning_msk) is False
        assert is_thin_session_blocked_signal(st, evening_msk) is False
        assert is_thin_session_blocked_signal(st, weekend_msk) is False


def test_simulate_shadow_bar_path_bps_catches_stop_cap_and_tp_and_recovery() -> None:
    # Catastrophe cap hit even though later bars rally back
    cap_bps = simulate_shadow_bar_path_bps(
        entry_price=100.0,
        is_long=True,
        forward_bars=[(100.1, 98.9, 99.0), (100.2, 98.9, 101.5)],
        target_price=100.6,
        stop_price=99.5,
    )
    assert cap_bps == pytest.approx(-90.0)  # min(150, 50*1.8=90) bps

    # Soft SL wick recovers to breakeven -> 0 bps
    rec_bps = simulate_shadow_bar_path_bps(
        entry_price=100.0,
        is_long=True,
        forward_bars=[(99.9, 99.4, 99.5), (100.1, 99.6, 100.05)],
        target_price=100.6,
        stop_price=99.5,
    )
    assert rec_bps == pytest.approx(0.0)

    # Genuine TP hit before SL
    tp_bps = simulate_shadow_bar_path_bps(
        entry_price=100.0,
        is_long=False,
        forward_bars=[(100.2, 99.3, 99.4), (100.9, 99.5, 100.8)],
        target_price=99.4,
        stop_price=100.5,
    )
    assert tp_bps == pytest.approx(60.0)


def test_compute_confirmed_impulse_levels_long_and_short() -> None:
    tp_l, sl_l = compute_confirmed_impulse_levels(entry_price=100.0, direction="long") or (0.0, 0.0)
    assert tp_l == pytest.approx(100.8)
    assert sl_l == pytest.approx(98.8)

    tp_s, sl_s = compute_confirmed_impulse_levels(
        entry_price=200.0,
        direction="short",
        atr_bps=50.0,
    ) or (0.0, 0.0)
    assert tp_s == pytest.approx(198.0)  # 100 bps below
    assert sl_s == pytest.approx(202.8)  # 140 bps capped above

    assert compute_confirmed_impulse_levels(entry_price=0.0, direction="long") is None
    assert compute_confirmed_impulse_levels(entry_price=100.0, direction="sideways") is None


def test_delivery_policy_honors_shadow_override_and_thin_session_guard(monkeypatch) -> None:
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", "conf/delivery-notional-policy.json")
    monkeypatch.setenv("SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB", "100000000")
    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    policy = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({}, {"bear_trap_long": "SHADOW"}),
    )

    # Demoted bear_trap_long blocked even during main session
    sig_bear = TriggerSignal(
        signal_id="s1",
        detected_at=datetime(2026, 12, 22, 10, 0, tzinfo=UTC),
        instrument_id="GDH7_SPBFUT",
        ticker="GDH7",
        class_code="SPBFUT",
        alias="GDH7",
        source_event_type="trade",
        signal_type="bear_trap_long",
        severity=2,
        metric_value=10.0,
        baseline_value=1.0,
        z_score=3.0,
        window_seconds=300,
        summary="test",
        payload={"quality_score": 90, "window_notional": 100_000_000},
    )
    assert policy.apply(sig_bear).payload["delivery_reason"] == "shadow_manual_override"

    # Active bull_trap_short blocked at 20:00 MSK, delivered at 13:00 MSK
    sig_bull_eve = TriggerSignal(
        signal_id="s2",
        detected_at=datetime(2026, 12, 22, 17, 0, tzinfo=UTC),
        instrument_id="GDH7_SPBFUT",
        ticker="GDH7",
        class_code="SPBFUT",
        alias="GDH7",
        source_event_type="trade",
        signal_type="bull_trap_short",
        severity=2,
        metric_value=10.0,
        baseline_value=1.0,
        z_score=3.0,
        window_seconds=300,
        summary="test",
        payload={"quality_score": 90, "window_notional": 100_000_000},
    )
    assert policy.apply(sig_bull_eve).payload["delivery_reason"] == "thin_session_structural_blocked"

    sig_bull_main = TriggerSignal(
        signal_id="s3",
        detected_at=datetime(2026, 12, 22, 10, 0, tzinfo=UTC),
        instrument_id="GDH7_SPBFUT",
        ticker="GDH7",
        class_code="SPBFUT",
        alias="GDH7",
        source_event_type="trade",
        signal_type="bull_trap_short",
        severity=2,
        metric_value=10.0,
        baseline_value=1.0,
        z_score=3.0,
        window_seconds=300,
        summary="test",
        payload={"quality_score": 90, "window_notional": 100_000_000},
    )
    assert policy.apply(sig_bull_main).payload["delivery_status"] == "delivered"
