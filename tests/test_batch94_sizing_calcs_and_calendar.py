"""Batch 94 tests (Stages 383-386): trade_sizing sanity guard, /rr & /riskcalc precision/bounds, /margin & /tax zero-safe, calendar footer."""

from __future__ import annotations

from tinvest_signal_engine.adapters.visual_cards import render_calendar_card_png
from tinvest_signal_engine.domain.chart_models import CalendarCardData, CalendarCardRow
from tinvest_signal_engine.domain.margin_calculator import (
    _fmt_rub as _margin_fmt_rub,
)
from tinvest_signal_engine.domain.margin_calculator import (
    compute_margin_carry,
    format_margin_carry_html,
)
from tinvest_signal_engine.domain.risk_calculator import (
    compute_position_size,
    format_position_size_html,
)
from tinvest_signal_engine.domain.rr_calculator import (
    compute_risk_reward,
    format_rr_html,
)
from tinvest_signal_engine.domain.ru_tax_calculator import _fmt_rub as _tax_fmt_rub
from tinvest_signal_engine.domain.trade_sizing import extract_trade_sizing

# ---------------------------------------------------------------------------
# Stage 383: trade_sizing direction inference & sanity guard
# ---------------------------------------------------------------------------


def test_trade_sizing_direction_inference_and_contradictory_levels() -> None:
    p_long = extract_trade_sizing(
        {"last_price": 300.0, "invalidation_price": 295.0, "target_price": 310.0},
        signal_type="liquidity_sweep_low",
    )
    assert p_long is not None
    assert p_long.direction == "long"

    p_short = extract_trade_sizing(
        {"last_price": 300.0, "invalidation_price": 305.0, "target_price": 290.0},
        signal_type="liquidity_sweep_high",
    )
    assert p_short is not None
    assert p_short.direction == "short"

    # Contradictory levels rejected cleanly
    assert (
        extract_trade_sizing(
            {"last_price": 300.0, "invalidation_price": 305.0, "target_price": 310.0},
            signal_type="price_impulse_long",
        )
        is None
    )
    assert (
        extract_trade_sizing(
            {"last_price": 300.0, "invalidation_price": 295.0, "target_price": 290.0},
            signal_type="price_impulse_long",
        )
        is None
    )
    assert (
        extract_trade_sizing(
            {"last_price": 300.0, "invalidation_price": 295.0, "target_price": 290.0},
            signal_type="bull_trap",
        )
        is None
    )


# ---------------------------------------------------------------------------
# Stage 384: /rr Brent 2-dec & zero-safe EV; /riskcalc negative target guard
# ---------------------------------------------------------------------------


def test_rr_brent_decimals_and_zero_safe_ev() -> None:
    res = compute_risk_reward(89.0, 87.0, 92.0, label="BMF7")
    html_out = format_rr_html(res)
    assert "89.00" in html_out
    assert "87.00" in html_out
    assert "92.00" in html_out
    assert "-0.00R" not in html_out
    assert "0.00R" in html_out

    res_tiny_neg = compute_risk_reward(100.0, 98.0, 102.999, label="SBER")
    html_neg = format_rr_html(res_tiny_neg)
    assert "-0.00R" not in html_neg
    assert "0.00R" in html_neg


def test_riskcalc_short_wide_stop_clamps_negative_target() -> None:
    plan, err = compute_position_size(
        ticker="SBER",
        entry_price=300.0,
        stop_token="+40%",
        risk_rub=10_000.0,
    )
    assert err == ""
    assert plan is not None
    assert plan.side == "short"
    assert plan.tp_2r == 60.0
    assert plan.tp_3r == 0.0
    html_out = format_position_size_html(plan)
    assert "1:3 → <code>—</code>" in html_out
    assert "-60" not in html_out


# ---------------------------------------------------------------------------
# Stage 385: /margin & /tax zero-safe formatting
# ---------------------------------------------------------------------------


def test_margin_and_tax_zero_safe_formatting() -> None:
    assert _margin_fmt_rub(-0.1) == "0"
    assert _tax_fmt_rub(-0.1) == "0 ₽"

    res_4x = compute_margin_carry(notional_rub=400_000.0, leverage=4.0, annual_rate_pct=0.0)
    assert res_4x is not None
    html_4x = format_margin_carry_html(res_4x)
    assert "-0.0%" not in html_4x
    assert "0.0%" in html_4x
    assert "-0 ₽" not in html_4x


# ---------------------------------------------------------------------------
# Stage 386: Calendar card Russian footer date & clamp smoke
# ---------------------------------------------------------------------------


def test_calendar_card_png_russian_footer_smoke() -> None:
    data = CalendarCardData(
        session_label="CLOSED",
        updated_label="22:55 МСК",
        rows=(
            CalendarCardRow(
                date_str="2026-12-23",
                time_msk="12:00",
                category="MACRO",
                title_ru="Очень длинное название важного макроэкономического события Банка России и Минфина РФ",
            ),
        ),
    )
    png = render_calendar_card_png(data)
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000
