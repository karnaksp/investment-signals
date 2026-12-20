"""Tests for CBR key rate & money-market fund benchmark calculator."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.cbr_benchmark import (
    DEFAULT_CBR_KEY_RATE_PCT,
    compute_cbr_benchmark,
    format_cbr_benchmark_html,
    format_cbr_usage_html,
)


def test_cbr_default_benchmark() -> None:
    res = compute_cbr_benchmark()
    assert res.key_rate_pct == pytest.approx(DEFAULT_CBR_KEY_RATE_PCT)
    assert res.mmf_gross_pct == pytest.approx(13.5)
    assert res.mmf_net_annual_pct == pytest.approx(13.5 * 0.87)
    assert res.equity_hurdle_annual_pct == pytest.approx(18.5)
    assert res.alpha_vs_mmf_pct is None


def test_cbr_target_comparison_positive_and_negative() -> None:
    good = compute_cbr_benchmark(16.0, target_yield_pct=25.0)
    assert good.alpha_vs_mmf_pct is not None
    assert good.alpha_vs_mmf_pct > 0
    assert "обгоняет" in format_cbr_benchmark_html(good)

    weak = compute_cbr_benchmark(21.0, target_yield_pct=15.0)
    assert weak.alpha_vs_mmf_pct is not None
    assert weak.alpha_vs_mmf_pct < 0
    assert "уступает" in format_cbr_benchmark_html(weak)


@pytest.mark.parametrize(
    ("rate", "target"),
    [
        (0.0, None),
        (55.0, None),
        (16.0, -100.0),
        (16.0, 600.0),
    ],
)
def test_cbr_invalid_inputs_raise(rate: float, target: float | None) -> None:
    with pytest.raises(ValueError, match=r"Ключевая ставка|Целевая доходность"):
        compute_cbr_benchmark(rate, target_yield_pct=target)


def test_cbr_usage_html() -> None:
    assert "/cbr" in format_cbr_usage_html()
