"""Unit tests for the C5 profitable signal system (alignment gate + dynamic lifecycle + dynamic bot sim)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from tinvest_signal_engine.domain.channel_performance import (
    simulate_dynamic_bot_trade,
)
from tinvest_signal_engine.domain.signal_alignment import (
    evaluate_pre_entry_alignment,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    evaluate_tracked_signal,
)


def test_pre_entry_alignment_blocks_counter_trend_and_allows_aligned_and_specialists() -> None:
    main_ts = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)  # 13:00 MSK
    eve_ts = datetime(2026, 12, 22, 17, 0, tzinfo=UTC)  # 20:00 MSK

    # Counter 1h trend (long while price fell from 101 to 100)
    v1 = evaluate_pre_entry_alignment(
        signal_type="confirmed_impulse_long",
        direction="long",
        entry_price=100.0,
        px_60m_ago=101.0,
        session_vwap=99.5,
        at_utc=main_ts,
    )
    assert v1.allowed is False
    assert v1.reason == "counter_trend_60m"

    # Counter session VWAP (short while price sits above VWAP)
    v2 = evaluate_pre_entry_alignment(
        signal_type="bull_trap_short",
        direction="short",
        entry_price=100.0,
        px_60m_ago=100.5,
        session_vwap=99.5,
        at_utc=main_ts,
    )
    assert v2.allowed is False
    assert v2.reason == "counter_session_vwap"

    # Fully aligned long (1h up AND above VWAP)
    v3 = evaluate_pre_entry_alignment(
        signal_type="price_jump",
        direction="long",
        entry_price=101.0,
        px_60m_ago=100.0,
        session_vwap=100.2,
        at_utc=main_ts,
    )
    assert v3.allowed is True
    assert v3.reason == "aligned"

    # Outside main session blocked for general directional signals
    v4 = evaluate_pre_entry_alignment(
        signal_type="price_jump",
        direction="long",
        entry_price=101.0,
        px_60m_ago=100.0,
        session_vwap=100.2,
        at_utc=eve_ts,
    )
    assert v4.allowed is False
    assert v4.reason == "outside_main_session"

    # Thin-market specialist exempt even at 20:00 MSK against trend
    v5 = evaluate_pre_entry_alignment(
        signal_type="evening_thin_dislocation_long",
        direction="long",
        entry_price=100.0,
        px_60m_ago=102.0,
        session_vwap=101.5,
        at_utc=eve_ts,
    )
    assert v5.allowed is True
    assert v5.reason == "exempt"

    # Fail-open when Redis lacks 60m / VWAP context
    v6 = evaluate_pre_entry_alignment(
        signal_type="price_jump",
        direction="long",
        entry_price=101.0,
        px_60m_ago=None,
        session_vwap=None,
        at_utc=main_ts,
    )
    assert v6.allowed is True


def test_dynamic_lifecycle_early_cancel_breakeven_and_trailing_exit() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    base = TrackedSignal(
        signal_id="dyn-1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="price_jump",
        direction="long",
        entry_price=100.0,
        stop_price=99.5,
        target_price=100.8,
        chat_id="-1001",
        message_id=10,
        message_thread_id=None,
        opened_at=t0,
        dynamic_exit_mode=True,
    )

    # Round-trip serialization preserves dynamic fields
    assert TrackedSignal.from_dict(base.to_dict()) == base

    # 1. Early cancel on minute 5 when price drops -0.20% without follow-through
    s_ec, u_ec = evaluate_tracked_signal(base, current_price=99.8, now=t0 + timedelta(minutes=5))
    assert u_ec is not None
    assert u_ec.kind == "EARLY_CANCEL_5M"
    assert s_ec.status == "CLOSED"

    # 2. Profit run: +0.25% arms BE, +0.60% lifts trail to +0.40%, drop to +0.35% exits TRAIL
    s1, u1 = evaluate_tracked_signal(base, current_price=100.25, now=t0 + timedelta(minutes=4))
    assert u1 is not None
    assert u1.kind == "BREAKEVEN"
    assert s1.breakeven_notified is True
    assert s1.trailing_stop_pct == pytest.approx(0.08)

    s2, u2 = evaluate_tracked_signal(s1, current_price=100.60, now=t0 + timedelta(minutes=12))
    assert u2 is None
    assert s2.peak_return_pct == pytest.approx(0.60)
    assert s2.trailing_stop_pct == pytest.approx(0.40)

    s3, u3 = evaluate_tracked_signal(s2, current_price=100.35, now=t0 + timedelta(minutes=15))
    assert u3 is not None
    assert u3.kind == "TRAILING_EXIT"
    assert s3.status == "CLOSED"

    # 3. Breakeven exit after +0.20% peak
    s_b1, _ = evaluate_tracked_signal(base, current_price=100.20, now=t0 + timedelta(minutes=3))
    s_b2, u_b2 = evaluate_tracked_signal(s_b1, current_price=100.05, now=t0 + timedelta(minutes=8))
    assert u_b2 is not None
    assert u_b2.kind == "BREAKEVEN_EXIT"
    assert s_b2.status == "CLOSED"


def test_simulate_dynamic_bot_trade_outcomes() -> None:
    # TRAIL: peak +0.60% -> trail +0.40% -> exit +0.40 - 0.08 = +0.32%
    r_tr = simulate_dynamic_bot_trade(
        direction="long",
        entry_price=100.0,
        forward_prices=(100.20, 100.60, 100.35),
    )
    assert r_tr is not None
    assert r_tr[0] == "TRAIL"
    assert r_tr[1] == pytest.approx(0.32)

    # BE: peak +0.20% -> BE +0.08% -> pullback -> 0.0%
    r_be = simulate_dynamic_bot_trade(
        direction="long",
        entry_price=100.0,
        forward_prices=(100.20, 100.05),
    )
    assert r_be == ("BE", 0.0)

    # EARLY_5M: bar 5 at -0.20% with peak < +0.12% -> -0.28%
    r_ec = simulate_dynamic_bot_trade(
        direction="long",
        entry_price=100.0,
        forward_prices=(100.05, 99.98, 99.95, 99.90, 99.80, 99.50),
    )
    assert r_ec is not None
    assert r_ec[0] == "EARLY_5M"
    assert r_ec[1] == pytest.approx(-0.28)

    # STOP: instant drop past -0.50% -> -0.58%
    r_sl = simulate_dynamic_bot_trade(
        direction="long",
        entry_price=100.0,
        forward_prices=(99.40,),
    )
    assert r_sl is not None
    assert r_sl[0] == "STOP"
    assert r_sl[1] == pytest.approx(-0.58)
