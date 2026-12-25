"""Regression tests for Batch 188 (Stages 759–762) /metals, /portfolio, and /market card polish."""

from __future__ import annotations

from datetime import UTC, datetime
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_market_compass_png,
    render_metals_board_png,
    render_portfolio_radar_png,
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


def test_metals_board_empty_and_zero_change_render_cleanly() -> None:
    """Empty /metals stays neutral everywhere and zero/None changes render cleanly."""
    empty_img = _open_rgba(render_metals_board_png([], brent_rub=None, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 220) > 120
    assert _count_bright_accent_pixels(empty_img, 36, 0, empty_img.width, empty_img.height) == 0

    quotes = [
        SimpleNamespace(symbol="GC=F", label_ru="Золото", price=2730.0, change_pct=0.0),
        SimpleNamespace(symbol="SI=F", label_ru="Серебро", price=31.5, change_pct=None),
    ]
    pop_img = _open_rgba(render_metals_board_png(quotes, brent_rub=6850.0, updated_label="05:12 МСК"))
    assert pop_img.width == 1080
    # Change pills for row 0 (0.0%) and row 1 (None) stay neutral slate.
    assert _count_bright_accent_pixels(pop_img, 890, 136, 1012, 246) == 0


def test_portfolio_radar_empty_and_concentration_banner_render_cleanly() -> None:
    """Empty /portfolio stays neutral and concentration banner handles long text cleanly."""
    empty_profile = SimpleNamespace(positions=(), watchlist=(), risk_rub=None)
    empty_img = _open_rgba(
        render_portfolio_radar_png(
            profile=empty_profile,
            alerts=(),
            journal=(),
            moex_prices={},
            updated_label="обновл.",
        )
    )
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 285, 880, 345) > 120
    assert _count_bright_accent_pixels(empty_img, 36, 0, empty_img.width, empty_img.height) == 0

    conc_profile = SimpleNamespace(
        positions=(
            SimpleNamespace(ticker="SBER", side="long", entry_price=270.0),
            SimpleNamespace(ticker="VTBR", side="short", entry_price=85.0),
        ),
        watchlist=("SBER", "VTBR"),
        risk_rub=15_000.0,
    )
    long_badge = "Выходной день · последний срез 2026-12-20 05:12 MSK"
    conc_img = _open_rgba(
        render_portfolio_radar_png(
            profile=conc_profile,
            alerts=(SimpleNamespace(ticker="SBER"),),
            journal=(),
            moex_prices={},
            updated_label=long_badge,
        )
    )
    assert conc_img.width == 1080
    assert conc_img.height > 460


def test_market_compass_empty_and_long_guidance_render_cleanly() -> None:
    """Empty /market mutes KPI cards and unbroken guidance tokens clamp inside card."""
    empty_snap = SimpleNamespace(
        session_phase=None,
        equity_regime=None,
        fx_contour_regime=None,
        imoex_change_pct=None,
        rub_change_pct=None,
        breadth_advancing_ratio=None,
        trading_guidance_ru="",
        calendar_events=(),
        captured_at=None,
    )
    empty_img = _open_rgba(render_market_compass_png(empty_snap, global_quotes=(), updated_label="обновл."))
    assert empty_img.size == (1080, 810)
    assert _count_bright_accent_pixels(empty_img, 40, 114, 1040, 224) == 0

    long_snap = SimpleNamespace(
        session_phase=None,
        equity_regime=None,
        fx_contour_regime=None,
        imoex_change_pct=0.0,
        rub_change_pct=0.0,
        breadth_advancing_ratio=0.5,
        trading_guidance_ru="ОЧЕНЬДЛИННОЕБЕЗПРОБЕЛОВСЛОВО" * 4,
        calendar_events=(
            SimpleNamespace(event_date="2026-12-25", time_msk="13:30", title_ru="Заседание совета директоров"),
            SimpleNamespace(event_date="2026-12-26", time_msk="19:00", title_ru="Данные по инфляции РФ"),
            SimpleNamespace(event_date="2026-12-27", time_msk="", title_ru="Экспирация серии"),
        ),
        captured_at=datetime(2026, 12, 20, 2, 12, tzinfo=UTC),
    )
    quotes = [
        SimpleNamespace(symbol=f"Q{i}", label_ru=f"Инструмент {i}", price=100.0 + i, change_pct=(0.0 if i % 3 == 0 else (None if i % 3 == 1 else 1.25)))
        for i in range(8)
    ]
    long_img = _open_rgba(
        render_market_compass_png(
            long_snap,
            global_quotes=quotes,
            updated_label="Выходной день · 2026-12-20 05:12 MSK",
        )
    )
    assert long_img.size == (1080, 810)
    px = long_img.load()
    # Gap between left guidance tile (ends 531) and right events tile (starts 549) stays free of bright text.
    assert all(px[540, y][0] < 30 for y in range(600, 760))


def test_metals_portfolio_compass_long_badges_render_cleanly() -> None:
    """Populated /metals, /portfolio, and /market render cleanly with long badges."""
    long_badge = "Выходной день · последний срез 2026-12-20 05:12 MSK"
    metals = [
        SimpleNamespace(symbol="GC=F", label_ru="Золото", price=2730.0, change_pct=0.8),
        SimpleNamespace(symbol="SI=F", label_ru="Серебро", price=31.2, change_pct=-0.4),
        SimpleNamespace(symbol="PL=F", label_ru="Платина", price=950.0, change_pct=0.2),
        SimpleNamespace(symbol="PA=F", label_ru="Палладий", price=1010.0, change_pct=-1.1),
        SimpleNamespace(symbol="HG=F", label_ru="Медь", price=4.2, change_pct=0.5),
        SimpleNamespace(symbol="BZ=F", label_ru="Brent", price=74.5, change_pct=-0.9),
        SimpleNamespace(symbol="NG=F", label_ru="Природный газ", price=3.5, change_pct=2.1),
    ]
    assert _open_rgba(render_metals_board_png(metals, brent_rub=6300.0, updated_label=long_badge)).width == 1080

    prof = SimpleNamespace(
        positions=(SimpleNamespace(ticker="SBER", side="long", entry_price=268.0),),
        watchlist=("SBER",),
        risk_rub=10_000.0,
    )
    assert _open_rgba(
        render_portfolio_radar_png(
            profile=prof,
            alerts=(),
            journal=(),
            moex_prices={"SBER_TQBR": {"last": 270.5}},
            updated_label=long_badge,
        )
    ).width == 1080
