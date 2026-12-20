"""Regression tests for Batch 186 (Stages 751–754) /snap, /avg, and /check card polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_avg_entry_png,
    render_pretrade_checklist_png,
    render_ticker_snapshot_png,
)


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
    """Count pixels darker than pure card white inside a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if r < 235 or g < 235 or b < 235:
                count += 1
    return count


def test_ticker_snapshot_missing_levels_mutes_tactical_kpis_and_centers_fallback() -> None:
    """Missing PDH/PDL on /snap centers fallback copy and mutes tactical KPI cards."""
    data = SimpleNamespace(
        ticker="SIH7",
        display_name="USD/RUB Фьючерс",
        sector="Валюта",
        session_label="WEEKEND",
        last_price=85030.0,
        change_pct=0.0,
        change_5m_pct=0.0,
        pdh=None,
        pdl=None,
        prev_close=None,
        in_watchlist=False,
    )
    img = _open_rgba(render_ticker_snapshot_png(data, updated_label="обновл."))
    assert img.size == (1080, 760)
    assert _count_non_white_pixels(img, 200, 255, 880, 315) > 150
    assert _count_bright_accent_pixels(img, 40, 376, 1040, 506) == 0


def test_avg_entry_empty_legs_and_huge_cost_render_cleanly() -> None:
    """Empty /avg mutes breakeven and KPI cards; huge billion-ruble legs render cleanly."""
    empty_res = SimpleNamespace(
        legs_count=0,
        total_qty=0.0,
        total_cost_rub=0.0,
        avg_price=0.0,
        breakeven_long=0.0,
        delta_vs_first_pct=0.0,
        legs=(),
    )
    empty_img = _open_rgba(render_avg_entry_png(empty_res, updated_label="обновл."))
    assert empty_img.size == (1080, 760)
    assert _count_bright_accent_pixels(empty_img, 40, 616, 1040, 730) == 0
    assert _count_bright_accent_pixels(empty_img, 724, 140, 1010, 242) == 0

    huge_res = SimpleNamespace(
        legs_count=3,
        total_qty=5_000_000.0,
        total_cost_rub=1_500_000_000.0,
        avg_price=300.0,
        breakeven_long=300.24,
        delta_vs_first_pct=-3.23,
        legs=((310.0, 2_000_000.0), (295.0, 2_000_000.0), (290.0, 1_000_000.0)),
    )
    long_badge = "Выходной день · последний срез 2026-12-20 05:05 MSK"
    assert _open_rgba(render_avg_entry_png(huge_res, updated_label=long_badge)).size == (1080, 760)


def test_pretrade_checklist_empty_gates_renders_neutral_fallback() -> None:
    """Empty /check renders centered fallback copy and stays neutral everywhere."""
    empty_res = SimpleNamespace(
        ticker="SBER",
        side="long",
        score=0,
        max_score=6,
        gates=(),
        verdict="",
    )
    img = _open_rgba(render_pretrade_checklist_png(empty_res, last_price=270.5, updated_label="обновл."))
    assert img.size == (1080, 800)
    assert _count_non_white_pixels(img, 240, 330, 840, 400) > 120
    assert _count_bright_accent_pixels(img, 0, 0, img.width, img.height) == 0


def test_snap_avg_check_populated_and_long_badges_render_cleanly() -> None:
    """Populated /snap, /avg, and /check cards handle huge prices and long badges cleanly."""
    long_badge = "Выходной день · срез 2026-12-20 05:05 MSK"
    snap = SimpleNamespace(
        ticker="SIH7",
        display_name="Очень длинное название фьючерса USD/RUB Si-3.27",
        sector="Валютные контракты и кроссы FORTS MOEX",
        session_label="MAIN",
        last_price=85030.0,
        change_pct=1.25,
        change_5m_pct=0.18,
        pdh=84800.0,
        pdl=83900.0,
        prev_close=84000.0,
        in_watchlist=True,
        position_side="long",
        position_entry=84200.0,
        position_pnl_pct=0.99,
        alert_summaries=("85500 ↑", "83500 ↓"),
        recent_news=(("POSITIVE", "Рубль слабеет на фоне снижения нефти"),),
        recent_signals=(
            SimpleNamespace(signal_type="volume_spike", delivered_at_msk="12:30", best_return_pct=0.45),
        ),
    )
    assert _open_rgba(render_ticker_snapshot_png(snap, updated_label=long_badge)).size == (1080, 760)

    gates = tuple(
        SimpleNamespace(
            status=("pass" if i < 4 else ("warn" if i == 4 else "fail")),
            title=f"Фильтр #{i + 1}",
            detail="Поддержка фона: нейтрально" if i == 0 else "Проверка ликвидности и волатильности",
        )
        for i in range(6)
    )
    chk = SimpleNamespace(
        ticker="SBER",
        side="long",
        score=4,
        max_score=6,
        gates=gates,
        verdict="Умеренный риск — снизьте объём и дождитесь подтверждения уровня.",
    )
    assert _open_rgba(render_pretrade_checklist_png(chk, last_price=270.54, updated_label=long_badge)).size == (1080, 800)
