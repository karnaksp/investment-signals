"""Batch 281 tests: sqrt bar scaling & crisp badge in /margin and expanded /spread KPI label."""

from __future__ import annotations

from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import (
    _margin_carry_bar_frac,
    render_margin_carry_png,
)
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry

_ROOT = Path(__file__).resolve().parents[1]


def test_margin_carry_bar_frac_monotonic_and_readable() -> None:
    assert _margin_carry_bar_frac(0.0, 55_000.0) == 0.0
    assert _margin_carry_bar_frac(-5.0, 55_000.0) == 0.0
    assert _margin_carry_bar_frac(100.0, 0.0) == 0.0

    f_day = _margin_carry_bar_frac(151.0, 55_000.0)
    f_week = _margin_carry_bar_frac(1_055.0, 55_000.0)
    f_month = _margin_carry_bar_frac(4_521.0, 55_000.0)
    f_year = _margin_carry_bar_frac(55_000.0, 55_000.0)

    assert 0.04 < f_day < f_week < f_month < f_year == 1.0
    assert f_week > f_day * 2.0


def test_margin_and_spread_render_smoke() -> None:
    res = compute_margin_carry(notional_rub=500_000.0, leverage=2.0)
    assert res is not None
    png = render_margin_carry_png(res, updated_label="10:12 МСК")
    assert png.startswith(b"\x89PNG")

    vc_src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "Отклонение от среднего" in vc_src
