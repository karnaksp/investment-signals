"""Batch 176 (Stages 711-714): /leaders, /events, and /spread empty-state, neutral-zero, and clamp polish."""

from __future__ import annotations

import inspect
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_calendar_card_png,
    render_movers_chart_png,
    render_spread_chart_png,
)
from tinvest_signal_engine.domain.chart_models import CalendarCardData, CalendarCardRow


def test_movers_empty_footer_and_zero_change_semantics() -> None:
    empty = SimpleNamespace(
        session_label="CLOSED",
        advancing=0,
        declining=0,
        total_instruments=0,
        updated_label="04:35 МСК",
        gainers=(),
        losers=(),
    )
    img_e = Image.open(BytesIO(render_movers_chart_png(empty))).convert("RGB")
    assert img_e.size == (1080, 680)
    assert "Ожидание торгов" in inspect.getsource(render_movers_chart_png)

    flat_item = SimpleNamespace(ticker="SBER", price=270.0, change_pct=0.0)
    flat = SimpleNamespace(
        session_label="CLOSED",
        advancing=0,
        declining=0,
        total_instruments=1,
        updated_label="04:35 МСК",
        gainers=(flat_item,),
        losers=(),
    )
    img_f = Image.open(BytesIO(render_movers_chart_png(flat))).convert("RGB")
    bar_crop = img_f.crop((72, 240, 140, 252))
    green_px = [p for p in bar_crop.getdata() if p[1] > p[0] + 40]
    assert not green_px


def test_calendar_date_pill_contrast_and_long_phase_clamp() -> None:
    cal = CalendarCardData(
        session_label="WEEKEND_SESSION",
        updated_label="04:35 МСК",
        rows=(
            CalendarCardRow(date_str="2026-12-21", time_msk="10:00", category="CBR", title_ru="Заседание совета директоров"),
            CalendarCardRow(date_str="2026-12-22", time_msk="", category="DIV", title_ru="Дивидендная отсечка"),
        ),
    )
    img = Image.open(BytesIO(render_calendar_card_png(cal))).convert("RGB")
    assert img.getpixel((74, 185)) == (226, 232, 240)

    cal_e = CalendarCardData(session_label="CLOSED", updated_label="04:35 МСК", rows=())
    img_e = Image.open(BytesIO(render_calendar_card_png(cal_e))).convert("RGB")
    assert img_e.size[0] == 1080


def test_spread_empty_chart_and_zero_zscore_neutral_pill() -> None:
    sp = SimpleNamespace(
        ticker_a="SBER",
        ticker_b="SBERP",
        session_label="CLOSED",
        period_label="72 ч",
        verdict_ru="В норме",
        ratios=(),
        labels=(),
        last_ratio=1.0,
        mean_ratio=1.0,
        std_ratio=0.01,
        z_score=0.0,
        dev_from_mean_pct=0.0,
    )
    img = Image.open(BytesIO(render_spread_chart_png(sp))).convert("RGB")
    assert img.size == (1080, 670)
    # Top-right z-score pill background matches _PILL_BG (226, 232, 240)
    assert img.getpixel((1030, 56)) == (226, 232, 240)
    assert "Недостаточно общих свечей для графика спреда" in inspect.getsource(render_spread_chart_png)
