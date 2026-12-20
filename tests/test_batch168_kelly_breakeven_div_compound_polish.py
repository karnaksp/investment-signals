"""Batch 168 (Stages 679-682): breakeven Kelly semantics and /kelly, /div, /compound visual polish."""

from __future__ import annotations

import inspect
from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_compound_growth_png,
    render_dividend_card_png,
    render_kelly_card_png,
)
from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly


def _open_rgb(png: bytes) -> Image.Image:
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 760)
    return img


def test_compute_kelly_exact_breakeven_verdict() -> None:
    be = compute_kelly(win_rate_pct=50.0, avg_win_pct=1.0, avg_loss_pct=1.0)
    assert be is not None
    assert be.expectancy_pct == 0.0
    assert be.full_kelly_pct == 0.0
    assert "безубыток" in be.verdict_ru
    assert "Отрицательное" not in be.verdict_ru

    neg = compute_kelly(win_rate_pct=49.99, avg_win_pct=1.0, avg_loss_pct=1.0)
    assert neg is not None
    assert "Отрицательное" in neg.verdict_ru


def test_kelly_png_breakeven_uses_neutral_pill_dot_and_kpi() -> None:
    be = compute_kelly(win_rate_pct=50.0, avg_win_pct=1.0, avg_loss_pct=1.0, source_label="Тест")
    assert be is not None
    img = _open_rgb(render_kelly_card_png(be))

    # Top-right EV pill is neutral _PILL_BG (226, 232, 240)
    assert img.getpixel((1030, 56)) == (226, 232, 240)
    # Middle verdict dot at (78, 526) is neutral slate (not red/green)
    dr, dg, db = img.getpixel((78, 526))
    assert abs(dr - dg) < 25
    assert abs(dg - db) < 40
    # Right bottom KPI value area ("0.00%") has no red or emerald pixels
    kpi_crop = img.crop((570, 658, 760, 698))
    vivid = [p for p in kpi_crop.getdata() if (p[0] > p[1] + 40) or (p[1] > p[0] + 40)]
    assert not vivid
    # Stray English label eliminated
    assert "Payoff ratio" not in inspect.getsource(render_kelly_card_png)


def test_dividend_png_long_label_and_high_price_no_overflow() -> None:
    res = compute_dividend_math(
        label="СВЕРХДЛИННЫЙТИКЕРМОЕКС24",
        price=125_000.0,
        div_rub=15_000.0,
        qty=10,
    )
    assert res is not None
    _open_rgb(render_dividend_card_png(res, updated_label="20.12 01:10 МСК"))


def test_compound_png_billion_scale_horizon_renders_cleanly() -> None:
    res = compute_compound_growth(start_rub=10_000_000.0, monthly_pct=10.0, months=60)
    assert res is not None
    assert res.final_rub > 3_000_000_000.0
    assert res.total_return_pct > 30_000.0
    img = _open_rgb(render_compound_growth_png(res))
    # Leftmost 4px margin stays clean canvas _BG (242, 245, 249) across y-axis labels
    left_strip = img.crop((0, 150, 4, 460))
    assert all(p == (242, 245, 249) for p in left_strip.getdata())
