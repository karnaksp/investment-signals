"""Regression tests for Batch 180 (Stages 727–730) /pairs, /vol, and /shadow card polish."""

from __future__ import annotations

from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_pairs_card_png,
    render_shadow_lab_png,
    render_volatility_card_png,
)
from tinvest_signal_engine.domain.moex_analytics_views import PairSpreadRow
from tinvest_signal_engine.domain.volatility_scanner import (
    BreakoutItem,
    RangeItem,
    VolatilityScanSnapshot,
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
    """Count pixels visibly brighter than the dark card pane (#10182B) inside a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if r > 45 or g > 55 or b > 75:
                count += 1
    return count


def test_pairs_card_empty_hides_zero_axis_and_mutes_kpis() -> None:
    """Empty /pairs card hides the 0 bps axis and renders muted KPIs."""
    png = render_pairs_card_png([], session_label="WEEKEND", updated_label="обновл.")
    img = _open_rgba(png)
    assert img.width == 1080
    assert img.height >= 450
    px = img.load()
    axis_dark_pixels = sum(
        1 for y in range(165, 195) if px[629, y][:3] != (16, 24, 43) and px[629, y][0] > 45
    )
    assert axis_dark_pixels == 0
    assert _count_non_white_pixels(img, 240, 215, 840, 275) > 150
    assert _count_bright_accent_pixels(img, 40, img.height - 150, 1040, img.height - 30) == 0


def test_volatility_card_empty_renders_centered_fallback_and_muted_kpis() -> None:
    """Empty /vol card centers fallback copy in both panels and mutes KPIs."""
    empty_snap = VolatilityScanSnapshot(
        breakouts_up=(),
        breakouts_down=(),
        widest_range=(),
        tightest_coil=(),
        total_scanned=0,
    )
    png = render_volatility_card_png(empty_snap, session_label="WEEKEND", updated_label="обновл.")
    img = _open_rgba(png)
    assert img.size == (1080, 680)
    assert _count_non_white_pixels(img, 160, 310, 420, 390) > 120
    assert _count_non_white_pixels(img, 660, 310, 920, 390) > 120
    assert _count_bright_accent_pixels(img, 40, 536, 1040, 650) == 0


def test_shadow_lab_empty_and_zero_bps_render_cleanly() -> None:
    """Empty /shadow hides dashed 50% line and zero-bps best KPI stays neutral slate."""
    empty_payload = {"detectors": [], "window_days": 14, "instruments_scanned": 0}
    empty_img = _open_rgba(render_shadow_lab_png(empty_payload, session_label="WEEKEND", updated_label="обновл."))
    assert empty_img.width == 1080
    assert empty_img.height >= 450
    px = empty_img.load()
    dash_pixels = sum(
        1 for y in range(165, 195) if px[588, y][:3] != (16, 24, 43) and px[588, y][0] > 45
    )
    assert dash_pixels == 0
    assert _count_non_white_pixels(empty_img, 240, 215, 840, 275) > 150
    assert _count_bright_accent_pixels(empty_img, 40, empty_img.height - 150, 1040, empty_img.height - 30) == 0

    zero_bps_payload = {
        "detectors": [
            {
                "signal_type": "morning_open_gap_play_long",
                "n": 5,
                "avg_return_bps": 0.0,
                "positive_rate_pct": 50.0,
                "gate_status": "SHADOW",
            }
        ],
        "window_days": 14,
        "instruments_scanned": 50,
    }
    zero_img = _open_rgba(render_shadow_lab_png(zero_bps_payload, session_label="MAIN", updated_label="обновл."))
    ky0 = zero_img.height - 144
    # Right bottom KPI ("Лучший средний доход") must not render 0.0 bps in red/green.
    assert _count_bright_accent_pixels(zero_img, 550, ky0 + 40, 1030, ky0 + 82) == 0


def test_pairs_vol_shadow_populated_and_long_badge_render_cleanly() -> None:
    """Populated /pairs, /vol, and /shadow cards handle long badges and zero changes cleanly."""
    long_badge = "Выходной день · последний срез сессии MOEX 2026-12-20 04:45 MSK"
    pairs_rows = [
        PairSpreadRow("Сбербанк", "SBER", 300.0, "SBERP", 298.5, 1.0050, 1.2, 0.7, 50.0),
        PairSpreadRow("Татнефть", "TATN", 650.0, "TATNP", 648.0, 1.0031, -0.4, -0.1, -30.0),
        PairSpreadRow("Мечел", "MTLR", 110.0, "MTLRP", 112.0, 0.9821, 0.0, 0.0, 0.0),
    ]
    pairs_img = _open_rgba(render_pairs_card_png(pairs_rows, session_label="MAIN", updated_label=long_badge))
    assert pairs_img.width == 1080
    assert pairs_img.height >= 450

    vol_snap = VolatilityScanSnapshot(
        breakouts_up=(BreakoutItem("SBER", 302.0, "up", "PDH", 300.0, 0.67),),
        breakouts_down=(BreakoutItem("GAZP", 128.0, "down", "PDL", 130.0, -1.54),),
        widest_range=(RangeItem("NVTK", 1100.0, 4.2, 0.0),),
        tightest_coil=(RangeItem("ROSN", 520.0, 0.65, 0.12),),
        total_scanned=42,
        total_breakouts_up=1,
        total_breakouts_down=1,
    )
    vol_img = _open_rgba(render_volatility_card_png(vol_snap, session_label="MAIN", updated_label=long_badge))
    assert vol_img.size == (1080, 680)

    shadow_payload = {
        "detectors": [
            {
                "signal_type": "clearing_trap_rebound_long",
                "n": 18,
                "avg_return_bps": 24.5,
                "positive_rate_pct": 66.7,
                "gate_status": "CANDIDATE",
            },
            {
                "signal_type": "evening_thin_dislocation_short",
                "n": 10,
                "avg_return_bps": -12.3,
                "positive_rate_pct": 30.0,
                "gate_status": "REJECTED",
            },
        ],
        "window_days": 14,
        "instruments_scanned": 95,
    }
    shadow_img = _open_rgba(render_shadow_lab_png(shadow_payload, session_label="MAIN", updated_label=long_badge))
    assert shadow_img.width == 1080
    assert shadow_img.height >= 450
