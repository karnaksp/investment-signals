"""Tests for ATR volatility stop & target planner."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.atr_stops import (
    compute_atr_stop_plan,
    format_atr_plan_html,
    format_atr_usage_html,
)


def test_atr_stop_plan_long_and_short() -> None:
    plan = compute_atr_stop_plan("sber_tqbr", 270.0, [4.0, 6.0, 5.0], multiplier=1.5, source_note="3 дн.")
    assert plan.ticker == "SBER"
    assert plan.atr_abs == pytest.approx(5.0)
    assert plan.stop_distance_abs == pytest.approx(7.5)
    assert plan.long_stop == pytest.approx(262.5)
    assert plan.long_t1_2r == pytest.approx(285.0)
    assert plan.long_t2_3r == pytest.approx(292.5)
    assert plan.short_stop == pytest.approx(277.5)
    assert plan.short_t1_2r == pytest.approx(255.0)
    assert plan.short_t2_3r == pytest.approx(247.5)
    assert "Умеренная" in plan.volatility_bucket_ru


def test_atr_high_volatility_bucket() -> None:
    plan = compute_atr_stop_plan("VTBR", 100.0, [6.5], multiplier=1.0)
    assert "Высокая" in plan.volatility_bucket_ru


@pytest.mark.parametrize(
    ("ticker", "price", "ranges", "mult"),
    [
        ("", 100.0, [2.0], 1.5),
        ("SBER", 0.0, [2.0], 1.5),
        ("SBER", 100.0, [], 1.5),
        ("SBER", 100.0, [0.0, -1.0], 1.5),
        ("SBER", 100.0, [2.0], 0.1),
        ("SBER", 100.0, [2.0], 10.0),
    ],
)
def test_atr_invalid_inputs_raise(ticker: str, price: float, ranges: list[float], mult: float) -> None:
    with pytest.raises(ValueError, match=r"тикер|цена|Множитель|Недостаточно"):
        compute_atr_stop_plan(ticker, price, ranges, multiplier=mult)


def test_atr_html_formatting() -> None:
    plan = compute_atr_stop_plan("SBER", 270.0, [5.0], multiplier=1.5)
    out = format_atr_plan_html(plan)
    assert "SBER" in out
    assert "ЛОНГА" in out
    assert "ШОРТА" in out
    assert "/atr" in format_atr_usage_html()
