"""Batch 177 (Stages 715-718): /parity, /topspreads, and /hours empty-state, clamp, and neutral-zero polish."""

from __future__ import annotations

import inspect
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_hourly_stats_png,
    render_parity_chart_png,
    render_top_spreads_png,
)


def test_parity_empty_state_and_muted_fallback_kpis() -> None:
    data = SimpleNamespace(
        session_label="CLOSED",
        updated_label="04:38 МСК",
        items=(),
    )
    img = Image.open(BytesIO(render_parity_chart_png(data))).convert("RGB")
    assert img.size == (1080, 680)
    assert "Данные глобального паритета обновляются" in inspect.getsource(render_parity_chart_png)
    kpi_strip = img.crop((50, 560, 1020, 625))
    vivid = [p for p in kpi_strip.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid


def test_topspreads_empty_and_zero_zscore_neutral() -> None:
    empty = SimpleNamespace(session_label="CLOSED", updated_label="04:38 МСК", items=())
    img_e = Image.open(BytesIO(render_top_spreads_png(empty))).convert("RGB")
    assert img_e.size == (1080, 660)
    assert "Недостаточно общих свечей для расчёта спредов" in inspect.getsource(render_top_spreads_png)

    zero_item = SimpleNamespace(
        ticker_a="SBER",
        ticker_b="SBERP",
        last_ratio=1.0,
        z_score=0.0,
        dev_from_mean_pct=0.0,
    )
    data_z = SimpleNamespace(session_label="CLOSED", updated_label="04:38 МСК", items=(zero_item,))
    img_z = Image.open(BytesIO(render_top_spreads_png(data_z))).convert("RGB")
    right_lbl = img_z.crop((820, 280, 1020, 380))
    vivid = [p for p in right_lbl.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid


def test_hourly_stats_empty_shows_muted_dash_kpis() -> None:
    data = SimpleNamespace(
        session_label="CLOSED",
        days=7,
        total_signals=0,
        updated_label="04:38 МСК",
        buckets=(),
        best_hour=None,
        noisiest_hour=None,
    )
    img = Image.open(BytesIO(render_hourly_stats_png(data))).convert("RGB")
    assert img.size == (1080, 680)
    assert "Оценённых сигналов по часам пока нет" in inspect.getsource(render_hourly_stats_png)
    kpi_strip = img.crop((50, 570, 1020, 620))
    vivid = [p for p in kpi_strip.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid
