"""Batch 283 tests: complete 12/12 MOEX domain calculator NaN/Inf immunity."""

from __future__ import annotations

import math

import pytest

from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan
from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
from tinvest_signal_engine.domain.risk_calculator import compute_position_size
from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_kelly_and_position_size_reject_non_finite(bad: float) -> None:
    assert compute_kelly(win_rate_pct=bad, avg_win_pct=2.0, avg_loss_pct=1.0) is None
    assert compute_kelly(win_rate_pct=55.0, avg_win_pct=bad, avg_loss_pct=1.0) is None
    assert compute_kelly(win_rate_pct=55.0, avg_win_pct=2.0, avg_loss_pct=bad) is None

    assert compute_position_size(ticker="SBER", entry_price=bad, stop_token="265")[0] is None
    assert compute_position_size(ticker="SBER", entry_price=270.0, stop_token="nan")[0] is None
    assert compute_position_size(ticker="SBER", entry_price=270.0, stop_token="inf")[0] is None

    plan, _ = compute_position_size(
        ticker="SBER",
        entry_price=270.0,
        stop_token="265",
        risk_rub=bad,
        profile_risk_rub=bad,
    )
    assert plan is not None
    assert plan.used_default_risk is True
    assert plan.risk_rub == 10_000.0


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_rr_atr_pivot_cbr_reject_non_finite(bad: float) -> None:
    with pytest.raises(ValueError, match="Цена входа"):
        compute_risk_reward(bad, 265.0, 280.0)
    with pytest.raises(ValueError, match="Цена входа"):
        compute_risk_reward(270.0, bad, 280.0)
    with pytest.raises(ValueError, match="Цена входа"):
        compute_risk_reward(270.0, 265.0, bad)

    with pytest.raises(ValueError, match="Текущая цена"):
        compute_atr_stop_plan("SBER", bad, [1.5, 2.0])
    with pytest.raises(ValueError, match="Множитель"):
        compute_atr_stop_plan("SBER", 270.0, [1.5, 2.0], multiplier=bad)

    with pytest.raises(ValueError, match="PDH"):
        compute_pivot_levels("SBER", pdh=bad, pdl=265.0, prev_close=270.0, last_price=270.0)
    with pytest.raises(ValueError, match="PDH"):
        compute_pivot_levels("SBER", pdh=275.0, pdl=bad, prev_close=270.0, last_price=270.0)
    with pytest.raises(ValueError, match="PDH"):
        compute_pivot_levels("SBER", pdh=275.0, pdl=265.0, prev_close=bad, last_price=270.0)
    with pytest.raises(ValueError, match="PDH"):
        compute_pivot_levels("SBER", pdh=275.0, pdl=265.0, prev_close=270.0, last_price=bad)

    with pytest.raises(ValueError, match="Ключевая ставка"):
        compute_cbr_benchmark(bad)
    with pytest.raises(ValueError, match="Целевая доходность"):
        compute_cbr_benchmark(14.0, target_yield_pct=bad)
