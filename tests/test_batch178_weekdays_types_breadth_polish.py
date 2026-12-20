"""Batch 178 (Stages 719-722): /weekdays, /types, and /breadth empty-state, clamp, and neutral-zero polish."""

from __future__ import annotations

import inspect
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_breadth_card_png,
    render_signal_types_png,
    render_weekday_stats_png,
)


def test_weekday_stats_empty_shows_fallback_and_muted_kpis() -> None:
    data = SimpleNamespace(
        session_label="CLOSED",
        days=14,
        total_signals=0,
        updated_label="04:40 МСК",
        buckets=(),
        best_day=None,
        weakest_day=None,
    )
    img = Image.open(BytesIO(render_weekday_stats_png(data))).convert("RGB")
    assert img.size == (1080, 680)
    assert "Оценённых сигналов по дням недели пока нет" in inspect.getsource(render_weekday_stats_png)
    kpi_strip = img.crop((50, 570, 1020, 625))
    vivid = [p for p in kpi_strip.getdata() if (p[1] > p[0] + 40) or (p[0] > p[1] + 40)]
    assert not vivid


def test_signal_types_empty_hides_guide_and_shows_muted_dash_kpis() -> None:
    data = SimpleNamespace(
        session_label="CLOSED",
        days=7,
        total_signals=0,
        overall_win_rate_pct=0.0,
        updated_label="04:40 МСК",
        items=(),
        best_item=None,
    )
    img = Image.open(BytesIO(render_signal_types_png(data))).convert("RGB")
    assert img.size[0] == 1080
    assert "Оценённых типов сигналов пока нет" in inspect.getsource(render_signal_types_png)
    kpi_strip = img.crop((50, img.size[1] - 110, 1020, img.size[1] - 50))
    vivid = [
        p
        for p in kpi_strip.getdata()
        if (p[1] > p[0] + 40) or (p[0] > p[1] + 40) or (p[2] > p[0] + 40)
    ]
    assert not vivid


def test_breadth_zero_median_and_zero_strong_moves_use_muted_slate() -> None:
    data = SimpleNamespace(
        session_label="CLOSED",
        total=0,
        regime_label_ru="Флэт",
        updated_label="04:40 МСК",
        advancing=0,
        unchanged=0,
        declining=0,
        adv_pct=0.0,
        flat_pct=0.0,
        dec_pct=0.0,
        levels_total=0,
        above_pdh=0,
        inside_range=0,
        below_pdl=0,
        median_change_pct=0.001,
        mean_change_pct=0.0,
        strong_up_count=0,
        strong_down_count=0,
    )
    img = Image.open(BytesIO(render_breadth_card_png(data))).convert("RGB")
    assert img.size == (1080, 680)
    kpi_vals = img.crop((55, 576, 1020, 616))
    bad = [
        p
        for p in kpi_vals.getdata()
        if (p[1] > p[0] + 40) or (p[0] > p[1] + 40) or (p[0] < 40 and p[1] < 40 and p[2] < 50)
    ]
    assert not bad
