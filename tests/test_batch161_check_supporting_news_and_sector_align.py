"""Batch 161 regression tests: /check supporting-news intelligence, sector fallback alignment & semantic news accents."""

from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_pretrade_checklist_png
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import (
    _classify_position_sector,
    evaluate_pretrade_checklist,
)


def _eval(
    *,
    ticker: str = "FIXR",
    side: str = "long",
    recent_news: tuple[tuple[str, str], ...] = (),
):
    clock = compute_moex_session_clock(datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc))
    return evaluate_pretrade_checklist(
        ticker=ticker,
        side=side,
        last_price=0.619,
        pdh=0.6317,
        pdl=0.6027,
        clock=clock,
        risk_rub=10_000.0,
        open_positions=(),
        sector="IT и ритейл",
        anti_tilt_warning=None,
        recent_news=recent_news,
    )


def test_check_supporting_and_conflicting_news_gates() -> None:
    res_long_sup = _eval(
        side="long",
        recent_news=(("POSITIVE", '"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию'),),
    )
    g6_ls = res_long_sup.gates[-1]
    assert g6_ls.status == "pass"
    assert g6_ls.detail.startswith("Поддержка фона:")

    res_short_sup = _eval(
        side="short",
        recent_news=(("NEGATIVE", "Компания снизила прогноз выручки"),),
    )
    g6_ss = res_short_sup.gates[-1]
    assert g6_ss.status == "pass"
    assert g6_ss.detail.startswith("Поддержка фона:")

    res_conflict = _eval(
        side="long",
        recent_news=(
            ("POSITIVE", "Хороший отчёт"),
            ("NEGATIVE", "Новые санкции и штрафы"),
        ),
    )
    g6_cf = res_conflict.gates[-1]
    assert g6_cf.status == "warn"
    assert g6_cf.detail.startswith("Конфликтная новость:")

    res_neu = _eval(
        side="long",
        recent_news=(("NEUTRAL", "Обычное сообщение биржи"),),
    )
    g6_n = res_neu.gates[-1]
    assert g6_n.status == "pass"
    assert g6_n.detail == "Противоречащих новостей не найдено"


def test_classify_position_sector_fallback_aligned() -> None:
    assert _classify_position_sector("UNKNOWN_MOEX") == "Энергетика и пром."
    assert _classify_position_sector("YNDX") == "IT и ритейл"
    assert _classify_position_sector("BR") == "Фьючерсы"


def test_check_png_semantic_news_gate_detail_accents() -> None:
    res_sup = _eval(
        side="long",
        recent_news=(("POSITIVE", '"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию'),),
    )
    img_sup = Image.open(
        BytesIO(render_pretrade_checklist_png(res_sup, last_price=0.619, updated_label="03:45 МСК"))
    ).convert("RGB")
    # Gate #6 detail strip (cy0=116, cy1=618, 6 rows -> row_h=79, i=5 -> ry=525, ry_mid=564, y=569..592)
    green_px = sum(
        1
        for x in range(184, 980)
        for y in range(565, 595)
        if (px := img_sup.getpixel((x, y)))[1] > 125 and px[1] - px[0] > 60
    )
    assert green_px > 50

    res_conf = _eval(
        side="long",
        recent_news=(("NEGATIVE", "Риск добанкротной санации застройщика"),),
    )
    img_conf = Image.open(
        BytesIO(render_pretrade_checklist_png(res_conf, last_price=0.619, updated_label="03:45 МСК"))
    ).convert("RGB")
    amber_px = sum(
        1
        for x in range(184, 980)
        for y in range(565, 595)
        if (px := img_conf.getpixel((x, y)))[0] > 160 and px[0] - px[2] > 100
    )
    assert amber_px > 50
