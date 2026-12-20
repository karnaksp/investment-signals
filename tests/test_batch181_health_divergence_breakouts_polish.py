"""Regression tests for Batch 181 (Stages 731–734) /health, /divergence, and /breakouts card polish."""

from __future__ import annotations

from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_breakout_radar_png,
    render_divergence_card_png,
    render_system_health_png,
)
from tinvest_signal_engine.domain.breakout_radar import BreakoutItem, BreakoutRadarScan
from tinvest_signal_engine.domain.divergence_radar import (
    DivergenceItem,
    DivergenceRadarSnapshot,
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


def test_system_health_empty_feeds_and_zero_kpis_render_cleanly() -> None:
    """Empty /health shows feeds fallback copy and muted first two KPI cards."""
    png = render_system_health_png(
        {"feed_health": {}, "stats_cache_30d_ttl": -2},
        updated_label="обновл.",
    )
    img = _open_rgba(png)
    assert img.width == 1080
    assert img.height >= 450
    assert _count_non_white_pixels(img, 300, 374, 780, 424) > 80
    assert _count_bright_accent_pixels(img, 40, img.height - 150, 710, img.height - 30) == 0


def test_divergence_card_empty_and_zero_gap_render_neutral() -> None:
    """Empty /divergence mutes KPIs and zero-gap row renders no colored bar or text."""
    empty_snap = DivergenceRadarSnapshot(global_moex=(), fx_exporters=(), ord_pref=())
    empty_img = _open_rgba(render_divergence_card_png(empty_snap, session_label="WEEKEND", updated_label="обновл."))
    assert empty_img.width == 1080
    assert empty_img.height >= 360
    assert _count_non_white_pixels(empty_img, 240, 180, 840, 245) > 120
    assert _count_bright_accent_pixels(empty_img, 40, empty_img.height - 150, 1040, empty_img.height - 30) == 0

    zero_snap = DivergenceRadarSnapshot(
        global_moex=(DivergenceItem("global_moex", "Золото / GD", 0.0, 0.0, 0.0, "баланс"),),
        fx_exporters=(),
        ord_pref=(),
    )
    zero_img = _open_rgba(render_divergence_card_png(zero_snap, session_label="MAIN", updated_label="обновл."))
    # Track and right value strip for the single row must stay free of green/red accents.
    assert _count_bright_accent_pixels(zero_img, 520, 190, 1020, 236) == 0


def test_breakout_radar_empty_uses_neutral_zero_pills_and_zero_diff_guard() -> None:
    """Empty /breakouts stays neutral everywhere and zero-diff row hides its bar."""
    empty_scan = BreakoutRadarScan(
        above_pdh=(),
        below_pdl=(),
        near_levels=(),
        scanned_count=0,
    )
    empty_img = _open_rgba(render_breakout_radar_png(empty_scan, session_label="WEEKEND", updated_label="обновл."))
    assert empty_img.width == 1080
    assert empty_img.height >= 450
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    zero_scan = BreakoutRadarScan(
        above_pdh=(BreakoutItem("SBER", 300.0, "PDH", 300.0, 0.0),),
        below_pdl=(),
        near_levels=(),
        scanned_count=10,
        total_above_pdh=1,
    )
    zero_img = _open_rgba(render_breakout_radar_png(zero_scan, session_label="MAIN", updated_label="обновл."))
    # Bar track for row 0 in left column (cx0=40 -> tx0=308, tx1=418) stays neutral.
    assert _count_bright_accent_pixels(zero_img, 308, 210, 418, 234) == 0


def test_health_divergence_breakouts_populated_and_long_badge_render_cleanly() -> None:
    """Populated /health, /divergence, and /breakouts handle long badges cleanly."""
    long_badge = "Выходной день · последний срез сессии MOEX 2026-12-20 04:48 MSK"
    health_data = {
        "session_phase": "WEEKEND",
        "llm_used": 12500,
        "llm_limit": 150000,
        "news_count": 67,
        "feed_health": {"RBC": "ok:12", "IFX": "ok_304", "KOMM": "backoff", "TASS": "err"},
        "prices_count": 120,
        "active_prices_count": 85,
        "levels_count": 90,
        "alerts_count": 3,
        "notes_count": 5,
        "positions_count": 2,
        "shadow_candidates": 2,
        "shadow_detectors": 12,
        "stats_cache_30d_ttl": 42000,
        "watchdog_checked_at": "2026-12-20T01:30:13+00:00",
    }
    health_img = _open_rgba(render_system_health_png(health_data, updated_label=long_badge))
    assert health_img.width == 1080
    assert health_img.height >= 450

    div_snap = DivergenceRadarSnapshot(
        global_moex=(DivergenceItem("global_moex", "Золото / GD", 1.5, 0.2, 1.3, "GD отстаёт"),),
        fx_exporters=(DivergenceItem("fx_exporter", "USD / LKOH", 0.4, -0.8, -1.2, "давление"),),
        ord_pref=(DivergenceItem("ord_pref", "SBER / SBERP", 0.5, 0.5, 0.0, "паритет"),),
    )
    div_img = _open_rgba(render_divergence_card_png(div_snap, session_label="MAIN", updated_label=long_badge))
    assert div_img.width == 1080
    assert div_img.height >= 360

    br_scan = BreakoutRadarScan(
        above_pdh=(BreakoutItem("SBER", 302.5, "PDH", 300.0, 0.83),),
        below_pdl=(BreakoutItem("GAZP", 128.0, "PDL", 130.0, -1.54),),
        near_levels=(BreakoutItem("LKOH", 6990.0, "PDH", 7000.0, -0.14),),
        scanned_count=69,
        total_above_pdh=1,
        total_below_pdl=1,
        total_near_levels=1,
    )
    br_img = _open_rgba(render_breakout_radar_png(br_scan, session_label="MAIN", updated_label=long_badge))
    assert br_img.width == 1080
    assert br_img.height >= 450
