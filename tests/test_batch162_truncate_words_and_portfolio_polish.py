"""Batch 162 regression tests: preposition-safe Russian news truncation & /portfolio radar polish."""

from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_portfolio_radar_png
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import (
    _truncate_words,
    evaluate_pretrade_checklist,
)


def _blue_text_pixels(img: Image.Image, box: tuple[int, int, int, int]) -> int:
    x0, y0, x1, y1 = box
    return sum(
        1
        for x in range(x0, x1)
        for y in range(y0, y1)
        if (px := img.getpixel((x, y)))[2] > 165 and px[2] - px[0] > 70 and px[1] < 135
    )


def test_truncate_words_drops_dangling_russian_stopwords() -> None:
    headline = "ЦБ считает важным учесть интересы владельцев облигаций при добанкротной санации «Самолета»"
    short = _truncate_words(headline, 65)
    assert short.endswith("…")
    assert not short.endswith("при…")
    assert short.endswith("облигаций…")

    longer = _truncate_words(headline, 85)
    assert "добанкр" in longer
    assert "санации" in longer

    clock = compute_moex_session_clock(datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc))
    res = evaluate_pretrade_checklist(
        ticker="SMLT",
        side="long",
        last_price=215.35,
        pdh=222.6,
        pdl=213.1,
        clock=clock,
        risk_rub=10_000.0,
        open_positions=(),
        sector="Энергетика и пром.",
        anti_tilt_warning=None,
        recent_news=(("NEGATIVE", headline),),
    )
    assert "добанкр" in res.gates[-1].detail
    assert "санации" in res.gates[-1].detail


def test_portfolio_radar_empty_pill_contrast_zero_kpis_and_ru_label() -> None:
    root = Path(__file__).resolve().parents[1]
    src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "WR {j_wr" not in src
    assert "в плюс {j_wr" in src

    empty_prof = SimpleNamespace(positions=(), watchlist=(), risk_rub=None)
    empty_png = render_portfolio_radar_png(
        profile=empty_prof,
        alerts=(),
        journal=(),
        moex_prices={},
        updated_label="03:48 МСК",
    )
    assert empty_png.startswith(b"\x89PNG")
    img_empty = Image.open(BytesIO(empty_png)).convert("RGB")
    pill_box = (840, 32, 1040, 66)
    pill_bg_px = sum(
        1 for x in range(pill_box[0], pill_box[2]) for y in range(pill_box[1], pill_box[3])
        if img_empty.getpixel((x, y)) == (226, 232, 240)
    )
    blue_pill_px = sum(
        1 for x in range(pill_box[0], pill_box[2]) for y in range(pill_box[1], pill_box[3])
        if img_empty.getpixel((x, y)) == (239, 246, 255)
    )
    assert pill_bg_px >= 500
    assert blue_pill_px == 0
    assert _blue_text_pixels(img_empty, (370, 114, 700, 224)) == 0

    pop_prof = SimpleNamespace(
        positions=(
            SimpleNamespace(ticker="SMLT", side="long", entry_price=215.0),
            SimpleNamespace(ticker="BMF7", side="short", entry_price=90.0),
        ),
        watchlist=("SBER",),
        risk_rub=10_000.0,
    )
    alert = SimpleNamespace(alert_id="a1", ticker="SBER", condition="gt", target_price=280.0)
    pop_png = render_portfolio_radar_png(
        profile=pop_prof,
        alerts=(alert,),
        journal=(),
        moex_prices={"SMLT_TQBR": {"last": 215.35}, "BMF7_SPBFUT": {"last": 90.52}},
        updated_label="03:48 МСК",
    )
    assert pop_png.startswith(b"\x89PNG")
    assert len(pop_png) > 5000
    img_pop = Image.open(BytesIO(pop_png)).convert("RGB")
    assert _blue_text_pixels(img_pop, (370, 114, 700, 224)) > 40
