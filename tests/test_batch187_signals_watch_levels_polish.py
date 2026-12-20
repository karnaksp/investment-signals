"""Regression tests for Batch 187 (Stages 755–758) /signals, /watch, and /levels card polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_key_levels_png,
    render_recent_signals_png,
    render_watchlist_board_png,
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


def test_recent_signals_empty_and_long_filter_render_cleanly() -> None:
    """Empty /signals stays neutral everywhere and pending/zero rows render cleanly."""
    empty_img = _open_rgba(
        render_recent_signals_png(
            [],
            ticker_filter="ОЧЕНЬ_ДЛИННЫЙ_ФИЛЬТР_ТИКЕРА_MOEX",
            updated_label="Выходной день · 2026-12-20 05:10 МСК",
        )
    )
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 240, 170, 840, 220) > 100
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    rows = [
        SimpleNamespace(ticker="SBER", direction="long", delivered_at_msk="12:30", signal_type="volume_spike", best_return_pct=None),
        SimpleNamespace(ticker="GAZP", direction="short", delivered_at_msk="12:40", signal_type="volume_spike", best_return_pct=0.0),
    ]
    scored_img = _open_rgba(render_recent_signals_png(rows, updated_label="05:10 МСК"))
    assert scored_img.width == 1080
    ky0 = scored_img.height - 144
    assert _count_bright_accent_pixels(scored_img, 550, ky0 + 40, 1030, ky0 + 82) == 0


def test_watchlist_board_empty_and_all_positive_render_cleanly() -> None:
    """Empty /watch stays neutral and tiny -0.001% laggard KPI stays neutral slate."""
    empty_img = _open_rgba(render_watchlist_board_png([], moex_prices={}, moex_levels={}, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 220, 165, 860, 215) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    tiny_img = _open_rgba(
        render_watchlist_board_png(
            ["SBER"],
            moex_prices={"SBER_TQBR": {"last": 270.5, "change_pct": -0.001, "change_5m_pct": 0.0}},
            moex_levels={},
            updated_label="05:10 МСК",
        )
    )
    ky0 = tiny_img.height - 144
    assert _count_bright_accent_pixels(tiny_img, 550, ky0 + 40, 1030, ky0 + 82) == 0

    pos_img = _open_rgba(
        render_watchlist_board_png(
            ["SBER", "LKOH"],
            moex_prices={
                "SBER_TQBR": {"last": 275.0, "change_pct": 1.2, "change_5m_pct": 0.1},
                "LKOH_TQBR": {"last": 7100.0, "change_pct": 0.8, "change_5m_pct": 0.0},
            },
            moex_levels={},
            updated_label="Выходной день · 2026-12-20 05:10 МСК",
        )
    )
    assert pos_img.width == 1080


def test_key_levels_empty_and_flat_pdh_pdl_render_cleanly() -> None:
    """Empty /levels stays neutral and flat pdh==pdl renders a neutral status pill."""
    empty_img = _open_rgba(render_key_levels_png({}, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 215) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    flat_img = _open_rgba(
        render_key_levels_png(
            {"SBER_TQBR": {"pdh": 270.0, "pdl": 270.0, "last": 270.0}},
            priority_tickers=["SBER"],
            updated_label="05:10 МСК",
        )
    )
    assert flat_img.width == 1080
    assert _count_bright_accent_pixels(flat_img, 880, 130, 1012, 195) == 0


def test_signals_watch_levels_populated_and_long_badges_render_cleanly() -> None:
    """Populated /signals, /watch, and /levels handle long badges and mixed states cleanly."""
    long_badge = "Выходной день · последний срез 2026-12-20 05:10 MSK"
    sig_rows = [
        SimpleNamespace(ticker="SBER", direction="long", delivered_at_msk="10:15", signal_type="volume_spike", best_return_pct=1.4),
        SimpleNamespace(ticker="GAZP", direction="short", delivered_at_msk="10:25", signal_type="oi_squeeze", best_return_pct=-0.6),
        SimpleNamespace(ticker="LKOH", direction="info", delivered_at_msk="10:35", signal_type="news_catalyst", best_return_pct=None),
    ]
    assert _open_rgba(render_recent_signals_png(sig_rows, ticker_filter="", updated_label=long_badge)).width == 1080

    watch_prices = {
        "SBER_TQBR": {"last": 275.5, "change_pct": 1.8, "change_5m_pct": 0.2},
        "GAZP_TQBR": {"last": 128.0, "change_pct": -1.4, "change_5m_pct": -0.15},
    }
    watch_levels = {
        "SBER_TQBR": {"pdh": 274.0, "pdl": 270.0},
        "GAZP_TQBR": {"pdh": 132.0, "pdl": 129.0},
    }
    assert _open_rgba(
        render_watchlist_board_png(
            ["SBER", "GAZP", "MISSING"],
            moex_prices=watch_prices,
            moex_levels=watch_levels,
            updated_label=long_badge,
        )
    ).width == 1080

    levels_map = {
        "SBER_TQBR": {"pdh": 274.0, "pdl": 270.0, "last": 275.5},
        "GAZP_TQBR": {"pdh": 132.0, "pdl": 129.0, "last": 128.0},
        "LKOH_TQBR": {"pdh": 7100.0, "pdl": 6900.0, "last": 7000.0},
    }
    assert _open_rgba(
        render_key_levels_png(
            levels_map,
            priority_tickers=["SBER", "GAZP", "LKOH"],
            updated_label=long_badge,
        )
    ).width == 1080
