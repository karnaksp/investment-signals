"""Regression tests for Batch 182 (Stages 735–738) /toptickers, /exp, /session, and /breakouts chip polish."""

from __future__ import annotations

from datetime import date
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_breakout_radar_png,
    render_futures_expiration_png,
    render_moex_session_png,
    render_top_tickers_png,
)
from tinvest_signal_engine.domain.breakout_radar import BreakoutItem, BreakoutRadarScan


def _open_rgba(png: bytes) -> Image.Image:
    """Decode PNG bytes into an RGBA Pillow Image."""
    img = Image.open(BytesIO(png))
    img.load()
    return img.convert("RGBA")


def _count_bright_accent_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count saturated green, red, blue, or amber accent pixels in a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if max(r, g, b) - min(r, g, b) >= 45:
                count += 1
    return count


def _count_non_white_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count pixels visibly brighter than the dark card pane (#10182B) inside a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if r > 45 or g > 55 or b > 75:
                count += 1
    return count


def test_top_tickers_zero_avg_kpi_stays_neutral_and_empty_mutes() -> None:
    """Zero average return KPI stays neutral slate and empty state mutes both KPIs."""
    zero_row = SimpleNamespace(
        ticker="SBER",
        count=4,
        win_rate_pct=50.0,
        avg_return_pct=0.0,
        best_return_pct=0.4,
    )
    img = _open_rgba(render_top_tickers_png([zero_row], days=14, updated_label="обновл."))
    ky0 = img.height - 144
    assert _count_bright_accent_pixels(img, 550, ky0 + 40, 1030, ky0 + 82) == 0

    empty_img = _open_rgba(render_top_tickers_png([], days=14, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 240, 190, 840, 260) > 120
    assert _count_bright_accent_pixels(empty_img, 40, empty_img.height - 150, 1040, empty_img.height - 30) == 0


def test_futures_expiration_empty_renders_centered_fallback() -> None:
    """Empty /exp card displays centered fallback message and muted left KPI."""
    img = _open_rgba(render_futures_expiration_png([], updated_label="обновл."))
    assert img.width == 1080
    assert img.height >= 450
    assert _count_non_white_pixels(img, 240, 190, 840, 260) > 120
    assert _count_bright_accent_pixels(img, 40, img.height - 150, 530, img.height - 30) == 0


def test_moex_session_empty_countdown_and_long_countdown_render_cleanly() -> None:
    """Empty countdown stays muted and long countdown auto-fits inside box bounds."""
    empty_clock = SimpleNamespace(
        is_holiday=False,
        is_weekend=True,
        now_msk_str="Воскресенье, 20 дек 2026",
        tqbr_status="Закрыта (ночь)",
        forts_status="Закрыта",
        next_event_title="Открытие",
        liquidity_tip="Совет",
        countdown_str="",
    )
    empty_img = _open_rgba(render_moex_session_png(empty_clock, current_minute_msk=300))
    assert empty_img.size == (1080, 680)
    assert _count_bright_accent_pixels(empty_img, 804, 522, 1012, 620) == 0

    long_clock = SimpleNamespace(
        is_holiday=False,
        is_weekend=False,
        now_msk_str="Понедельник, 21 дек 2026 · Основная сессия MOEX",
        tqbr_status="Открыта (основная сессия)",
        forts_status="Открыта (основная сессия)",
        next_event_title="Дневной клиринг",
        liquidity_tip="Ликвидность высокая",
        countdown_str="2д 14ч 20м 45с",
    )
    long_img = _open_rgba(render_moex_session_png(long_clock, current_minute_msk=690))
    assert long_img.size == (1080, 680)
    px = long_img.load()
    assert px[1025, 570][:3] == (16, 24, 43)


def test_breakout_near_chip_zero_diff_is_neutral_and_populated_cards_render() -> None:
    """Near-level 0.00% chip stays neutral and populated /exp & /toptickers render cleanly."""
    scan = BreakoutRadarScan(
        above_pdh=(),
        below_pdl=(),
        near_levels=(BreakoutItem("SNGS", 22.0, "PDL", 22.0, 0.0),),
        scanned_count=10,
        total_near_levels=1,
    )
    br_img = _open_rgba(render_breakout_radar_png(scan, session_label="MAIN", updated_label="обновл."))
    near_y1 = br_img.height - 30
    near_y0 = near_y1 - 148
    assert _count_bright_accent_pixels(br_img, 70, near_y0 + 96, 230, near_y1 - 24) == 0

    long_badge = "Выходной день · последний срез MOEX 2026-12-20 04:50 MSK"
    exp_items = [
        SimpleNamespace(
            quarter_code="H7",
            month_name_ru="Март",
            expiration_date=date(2027, 3, 18),
            days_left=5,
            is_rollover_window=True,
            examples=("SiH7", "CRH7", "MXH7"),
        ),
        SimpleNamespace(
            quarter_code="M7",
            month_name_ru="Июнь",
            expiration_date=date(2027, 6, 17),
            days_left=96,
            is_rollover_window=False,
            examples=("SiM7", "CRM7", "MXM7"),
        ),
    ]
    exp_img = _open_rgba(render_futures_expiration_png(exp_items, updated_label=long_badge))
    assert exp_img.width == 1080
    assert exp_img.height >= 450

    rows = [
        SimpleNamespace(
            ticker="SBER",
            count=6,
            win_rate_pct=66.7,
            avg_return_pct=0.85,
            best_return_pct=2.1,
        ),
    ]
    tt_img = _open_rgba(render_top_tickers_png(rows, days=30, updated_label=long_badge))
    assert tt_img.width == 1080
    assert tt_img.height >= 450
