"""Unit tests for Stage 17 /riskcalc position sizer and /alert inline delete buttons."""

from __future__ import annotations

from tinvest_signal_engine.domain.price_alerts import PriceAlert
from tinvest_signal_engine.domain.risk_calculator import (
    compute_position_size,
    format_position_size_html,
    format_riskcalc_usage_html,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_alert_list_keyboard,
    parse_callback_data,
)


def test_compute_position_size_long_explicit_price() -> None:
    plan, err = compute_position_size(
        ticker="SBER",
        entry_price=300.0,
        stop_token="294",
        risk_rub=6000.0,
        profile_risk_rub=10000.0,
    )
    assert err == ""
    assert plan is not None
    assert plan.side == "long"
    assert abs(plan.stop_distance_pct - 2.0) < 1e-6
    assert abs(plan.position_value_rub - 300_000.0) < 1e-3
    assert abs(plan.approx_qty - 1000.0) < 1e-3
    assert abs(plan.tp_2r - 312.0) < 1e-6
    assert abs(plan.tp_3r - 318.0) < 1e-6
    assert plan.used_default_risk is False
    html_out = format_position_size_html(plan)
    assert "SBER" in html_out
    assert "ЛОНГ" in html_out
    assert "1:2" in html_out


def test_compute_position_size_short_explicit_and_pct() -> None:
    plan_ex, err1 = compute_position_size(
        ticker="GDH7", entry_price=2800.0, stop_token="2856", risk_rub=None, profile_risk_rub=5000.0
    )
    assert err1 == ""
    assert plan_ex is not None
    assert plan_ex.side == "short"
    assert plan_ex.risk_rub == 5000.0
    assert plan_ex.used_default_risk is False
    assert plan_ex.tp_2r < 2800.0

    plan_pct, err2 = compute_position_size(
        ticker="GAZP", entry_price=140.0, stop_token="+2%", risk_rub=None, profile_risk_rub=None
    )
    assert err2 == ""
    assert plan_pct is not None
    assert plan_pct.side == "short"
    assert abs(plan_pct.stop_price - 142.8) < 1e-6
    assert plan_pct.used_default_risk is True
    assert plan_pct.risk_rub == 10_000.0


def test_compute_position_size_long_pct_and_rejections() -> None:
    plan, err = compute_position_size(
        ticker="SBER", entry_price=300.0, stop_token="1.5%", risk_rub=1500.0
    )
    assert err == ""
    assert plan is not None
    assert plan.side == "long"
    assert abs(plan.stop_price - 295.5) < 1e-6

    assert compute_position_size(ticker="SBER", entry_price=300.0, stop_token="300")[0] is None
    assert compute_position_size(ticker="SBER", entry_price=300.0, stop_token="0")[0] is None
    assert compute_position_size(ticker="SBER", entry_price=300.0, stop_token="299.99")[0] is None
    assert compute_position_size(ticker="SBER", entry_price=300.0, stop_token="abc")[0] is None
    assert "/riskcalc" in format_riskcalc_usage_html()


def test_alert_list_keyboard_round_trip() -> None:
    assert build_alert_list_keyboard(()) is None
    alerts = tuple(
        PriceAlert(
            alert_id=f"a{i:05d}",
            ticker="SBER" if i % 2 == 0 else "GDH7",
            condition="gt" if i % 2 == 0 else "pdh",
            target_price=305.0 if i % 2 == 0 else None,
            chat_id="1",
            thread_id=None,
            created_at="2026-12-19T12:00:00Z",
        )
        for i in range(8)
    )
    kb = build_alert_list_keyboard(alerts)
    assert kb is not None
    rows = kb["inline_keyboard"]
    flat = [btn for row in rows for btn in row]
    assert len(flat) == 6
    assert all(len(row) <= 2 for row in rows)
    for btn in flat:
        parsed = parse_callback_data(btn["callback_data"])
        assert parsed is not None
        assert parsed.kind == "alert"
        assert parsed.action == "del"
