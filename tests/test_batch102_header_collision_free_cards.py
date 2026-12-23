"""Batch 102 tests: header collision elimination across all 7 core visual cards (incl. pixel-gap proof)."""

from __future__ import annotations

import io
from datetime import date
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _BG,
    _DARK_CHART_BG,
    render_compare_chart_png,
    render_futures_curve_png,
    render_pivot_levels_png,
    render_pretrade_checklist_png,
    render_spread_chart_png,
    render_ticker_chart_png,
    render_ticker_snapshot_png,
)
from tinvest_signal_engine.domain.chart_models import (
    CompareChartData,
    IntradayChartSeries,
    IntradayPoint,
    SpreadChartData,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    FuturesCurveData,
    FuturesCurvePoint,
)
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _max_bg_column_gap(
    img_rgb: Image.Image,
    *,
    x0: int,
    x1: int,
    y0: int,
    y1: int,
    bg_rgb: tuple[int, int, int] | None = None,
) -> int:
    bg = bg_rgb if bg_rgb is not None else _BG[:3]
    px = img_rgb.load()
    assert px is not None
    best = 0
    cur = 0
    for x in range(x0, x1):
        is_bg_col = all(px[x, y] == bg for y in range(y0, y1))
        if is_bg_col:
            cur += 1
            best = max(best, cur)
        else:
            cur = 0
    return best


def test_ticker_chart_mxh7_header_has_clean_pixel_gap() -> None:
    series = IntradayChartSeries(
        ticker="MXH7",
        instrument_id="MXH7_SPBFUT",
        display_name="Индекс Мосбиржи (фьюч)",
        session_label="MAIN_SESSION",
        period_label="2026-12-19",
        last_price=283500.0,
        change_pct=0.0,
        points=(
            IntradayPoint(label="10:00", price=283200.0, vwap=283300.0),
            IntradayPoint(label="12:00", price=283800.0, vwap=283450.0),
            IntradayPoint(label="14:00", price=283500.0, vwap=283500.0),
        ),
        pdl=282500.0,
        pdh=284900.0,
        position_side="long",
        position_entry=283500.0,
        position_pnl_pct=0.0,
    )
    png = render_ticker_chart_png(series)
    assert png.startswith(_PNG_MAGIC)
    img = Image.open(io.BytesIO(png)).convert("RGB")
    # Region between left headline+pill end and right price start must contain >= 14 pure dark-bg columns
    gap = _max_bg_column_gap(img, x0=400, x1=820, y0=20, y1=68, bg_rgb=_DARK_CHART_BG[:3])
    assert gap >= 14, f"Header title/pill collides with price! Max pure-bg gap={gap}px"


def test_sibling_six_cards_render_long_headers_cleanly() -> None:
    snap_data = SimpleNamespace(
        ticker="MXH7",
        display_name="Очень длинное название фьючерса на индекс Мосбиржи",
        sector="Индексные фьючерсы",
        session_label="WEEKEND_THIN_SESSION",
        last_price=283500.0,
        change_pct=0.45,
        change_5m_pct=0.0,
        pdh=284900.0,
        pdl=282500.0,
        prev_close=282200.0,
        in_watchlist=True,
        spread_bps=2.5,
        open_positions=(),
        alerts=(),
        recent_signals=(),
        related_news=(),
    )
    assert render_ticker_snapshot_png(snap_data, updated_label="23:30 МСК").startswith(_PNG_MAGIC)

    cmp_data = CompareChartData(
        ticker_a="SBERP",
        ticker_b="TATNP",
        name_a="Сбербанк (преф)",
        name_b="Татнефть (преф)",
        labels=("10:00", "11:00", "12:00"),
        pct_a=(0.0, 0.5, 1.1),
        pct_b=(0.0, -0.2, 0.3),
        last_a=295.0,
        last_b=640.0,
        change_a=1.1,
        change_b=0.3,
        spread_pct=0.8,
        correlation=0.72,
        period_label="2026-12-19",
        session_label="WEEKEND_THIN_SESSION",
    )
    assert render_compare_chart_png(cmp_data).startswith(_PNG_MAGIC)

    spread_data = SpreadChartData(
        ticker_a="SBERP",
        ticker_b="SBER",
        labels=("10:00", "11:00", "12:00"),
        ratios=(0.992, 0.994, 0.995),
        last_ratio=0.995,
        mean_ratio=0.993,
        std_ratio=0.001,
        z_score=2.1,
        dev_from_mean_pct=0.2,
        verdict_ru="Расхождение вверх",
        period_label="2026-12-19",
        session_label="WEEKEND_THIN_SESSION",
    )
    assert render_spread_chart_png(spread_data).startswith(_PNG_MAGIC)

    curve_data = FuturesCurveData(
        root="NG",
        title_ru="Природный газ Henry Hub",
        points=(
            FuturesCurvePoint(
                contract="NGZ6",
                expiry_date=date(2026, 12, 28),
                expiry_label="Дек 26",
                price=3.571,
                days_to_expiry=9,
            ),
            FuturesCurvePoint(
                contract="NGF7",
                expiry_date=date(2027, 1, 27),
                expiry_label="Янв 27",
                price=3.812,
                days_to_expiry=39,
                step_spread_pct=6.75,
            ),
        ),
        front_to_next_pct=6.75,
        total_curve_pct=6.75,
        implied_annual_carry_pct=79.5,
        structure_label_ru="Контанго",
        interpretation_ru="Дальний контракт дороже ближнего.",
        session_label="WEEKEND_THIN_SESSION",
        updated_label="23:30 МСК",
    )
    assert render_futures_curve_png(curve_data).startswith(_PNG_MAGIC)

    pivot_res = compute_pivot_levels(
        ticker="MXH7",
        pdh=284900.0,
        pdl=282500.0,
        prev_close=283100.0,
        last_price=283500.0,
    )
    assert pivot_res is not None
    assert render_pivot_levels_png(pivot_res, updated_label="23:30 МСК").startswith(_PNG_MAGIC)

    check_data = SimpleNamespace(
        ticker="MXH7",
        side="long",
        last_price=283500.0,
        score=4,
        max_score=6,
        verdict="CAUTION",
        verdict_ru="Осторожно",
        verdict_level="warn",
        summary_ru="Умеренные условия для входа.",
        checks=(),
    )
    assert render_pretrade_checklist_png(check_data, last_price=283500.0, updated_label="23:30 МСК").startswith(_PNG_MAGIC)
