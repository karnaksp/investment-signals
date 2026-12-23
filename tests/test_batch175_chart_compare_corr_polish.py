"""Batch 175 (Stages 707-710): flagship /chart, /compare, and /corr crash-guard, clamping, and semantic color polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_compare_chart_png,
    render_correlation_matrix_png,
    render_ticker_chart_png,
)
from tinvest_signal_engine.domain.chart_models import IntradayChartSeries, IntradayPoint


def test_ticker_chart_zero_price_points_no_crash_and_clamps_long_subtitle() -> None:
    series = IntradayChartSeries(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        display_name="Сбербанк",
        last_price=270.5,
        change_pct=0.0,
        session_label="CLOSED",
        period_label="Очень длинный период отображения графика для проверки аккуратной обрезки подзаголовка",
        points=(IntradayPoint(label="10:00", price=0.0), IntradayPoint(label="10:05", price=0.0)),
    )
    img = Image.open(BytesIO(render_ticker_chart_png(series))).convert("RGB")
    assert img.size == (1080, 760)


def test_compare_chart_zero_spread_muted_and_positive_spread_emerald() -> None:
    base = {
        "ticker_a": "SBER",
        "ticker_b": "GAZP",
        "name_a": "Сбер",
        "name_b": "Газпром",
        "session_label": "CLOSED",
        "period_label": "24 ч",
        "labels": ("10:00", "14:00", "18:00"),
        "pct_a": (0.0, 0.5, 1.0),
        "pct_b": (0.0, 0.5, 1.0),
        "change_a": 1.0,
        "change_b": 1.0,
        "last_a": 270.0,
        "last_b": 150.0,
        "spread_pct": 0.0,
        "correlation": 0.95,
    }
    img_z = Image.open(BytesIO(render_compare_chart_png(SimpleNamespace(**base)))).convert("RGB")
    assert img_z.size == (1080, 670)
    right_z = img_z.crop((710, 568, 920, 610))
    vivid_z = [p for p in right_z.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid_z

    pos_data = {**base, "change_a": 3.5, "pct_a": (0.0, 1.5, 3.5), "spread_pct": 2.5}
    img_p = Image.open(BytesIO(render_compare_chart_png(SimpleNamespace(**pos_data)))).convert("RGB")
    right_p = img_p.crop((710, 568, 920, 610))
    green_p = [p for p in right_p.getdata() if p[1] > p[0] + 40]
    assert green_p


def test_corr_matrix_all_negative_strongest_pair_uses_red_not_green() -> None:
    data = SimpleNamespace(
        tickers=("SI", "IMOEX", "GD"),
        matrix=((1.0, -0.42, 0.0), (-0.42, 1.0, 0.0), (0.0, 0.0, 1.0)),
        session_label="CLOSED",
        period_label="72 ч",
        strongest_pair=("SI", "IMOEX", -0.42),
        weakest_pair=("GD", "IMOEX", 0.0),
    )
    img = Image.open(BytesIO(render_correlation_matrix_png(data))).convert("RGB")
    assert img.size == (1080, 760)
    left_kpi = img.crop((60, 656, 420, 700))
    red_px = [p for p in left_kpi.getdata() if p[0] > p[1] + 40 and p[0] > p[2] + 40]
    green_px = [p for p in left_kpi.getdata() if p[1] > p[0] + 40]
    assert red_px
    assert not green_px

    right_kpi = img.crop((570, 656, 930, 700))
    vivid_r = [p for p in right_kpi.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid_r
