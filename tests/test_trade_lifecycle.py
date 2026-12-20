"""Unit tests for Stage 2 trade sizing and signal lifecycle reply tracker."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    evaluate_tracked_signal,
)
from tinvest_signal_engine.domain.trade_sizing import (
    extract_trade_sizing,
    format_trade_sizing_html,
)


def test_trade_sizing_computes_rr_and_optional_risk_units() -> None:
    payload = {
        "trigger_close": 300.0,
        "invalidation_price": 297.0,
        "target_price": 309.0,
    }
    plan_no_risk = extract_trade_sizing(payload, signal_type="bear_trap_long")
    assert plan_no_risk is not None
    assert plan_no_risk.direction == "long"
    assert plan_no_risk.stop_distance_pct == 1.0
    assert plan_no_risk.target_distance_pct == 3.0
    assert plan_no_risk.risk_reward_ratio == 3.0
    assert plan_no_risk.suggested_units is None
    html_no_risk = format_trade_sizing_html(plan_no_risk)
    assert "R:R 1:3.0" in html_no_risk
    assert "объём" not in html_no_risk

    plan_with_risk = extract_trade_sizing(payload, signal_type="bear_trap_long", risk_rub=9000.0)
    assert plan_with_risk is not None
    assert plan_with_risk.suggested_units == 3000
    assert "объём" in format_trade_sizing_html(plan_with_risk)


def test_signal_lifecycle_emits_at_most_two_replies() -> None:
    t0 = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    sig = TrackedSignal(
        signal_id="sig-1",
        ticker="SRZ6",
        instrument_id="SRZ6_SPBFUT",
        signal_type="bear_trap_long",
        direction="long",
        entry_price=300.0,
        stop_price=298.0,
        target_price=306.0,
        chat_id="-100123",
        message_id=42,
        message_thread_id=None,
        opened_at=t0,
    )
    # 1. No trigger yet
    s1, u1 = evaluate_tracked_signal(sig, current_price=301.0, now=t0 + timedelta(minutes=5))
    assert u1 is None
    assert s1.status == "OPEN"

    # 2. +1R (302.0) -> breakeven reply once
    s2, u2 = evaluate_tracked_signal(s1, current_price=302.5, now=t0 + timedelta(minutes=12))
    assert u2 is not None
    assert u2.kind == "BREAKEVEN"
    assert s2.breakeven_notified is True

    # 3. Still at +1R -> NO duplicate reply
    s3, u3 = evaluate_tracked_signal(s2, current_price=303.0, now=t0 + timedelta(minutes=15))
    assert u3 is None

    # 4. Target hit -> closes tracking
    s4, u4 = evaluate_tracked_signal(s3, current_price=306.2, now=t0 + timedelta(minutes=25))
    assert u4 is not None
    assert u4.kind == "TARGET_HIT"
    assert s4.status == "CLOSED"

    # 5. Stop out branch
    s_stop, u_stop = evaluate_tracked_signal(sig, current_price=297.5, now=t0 + timedelta(minutes=10))
    assert u_stop is not None
    assert u_stop.kind == "STOPPED_OUT"
    assert s_stop.status == "CLOSED"

    # 6. Silent expiry after 3h
    s_exp, u_exp = evaluate_tracked_signal(sig, current_price=300.5, now=t0 + timedelta(hours=4))
    assert u_exp is not None
    assert u_exp.kind == "EXPIRED"
    assert u_exp.reply_html == ""
    assert s_exp.status == "CLOSED"
