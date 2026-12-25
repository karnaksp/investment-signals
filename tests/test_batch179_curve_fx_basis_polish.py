"""Regression tests for Batch 179 (Stages 723–726) /curve, /fx, and /basis card polish."""

from __future__ import annotations

from datetime import date
from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_basis_card_png,
    render_futures_curve_png,
    render_fx_contour_png,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    FuturesCurveData,
    FuturesCurvePoint,
)
from tinvest_signal_engine.domain.fx_contour import FxContourSnapshot
from tinvest_signal_engine.domain.moex_analytics_views import BasisRow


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
            # Saturated emerald/red/blue/amber text/bars stand out clearly above neutral slate grays.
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


def test_futures_curve_empty_renders_fallback_and_muted_kpis() -> None:
    """Empty /curve card shows fallback copy and muted KPIs with no saturated accent pixels."""
    empty_curve = FuturesCurveData(
        root="SI",
        title_ru="USD/RUB (Si)",
        points=(),
        front_to_next_pct=0.0,
        total_curve_pct=0.0,
        implied_annual_carry_pct=0.0,
        structure_label_ru="Плоская",
        interpretation_ru="",
        session_label="WEEKEND",
        updated_label="тест",
    )
    png = render_futures_curve_png(empty_curve)
    img = _open_rgba(png)
    assert img.size == (1080, 680)
    # Main card center must contain rendered fallback text.
    assert _count_non_white_pixels(img, 240, 290, 840, 355) > 150
    # Bottom KPI band must stay neutral slate (no blue/green/red accents).
    assert _count_bright_accent_pixels(img, 40, 536, 1040, 650) == 0


def test_fx_contour_empty_and_none_spreads_render_fallback_and_muted_kpis() -> None:
    """Empty /fx card with None spreads renders fallback text and muted KPIs."""
    empty_fx = FxContourSnapshot(
        si_contract=None,
        si_usdrub=None,
        cr_contract=None,
        cr_cnyrub=None,
        eu_contract=None,
        eu_eurrub=None,
        global_usdcny=None,
        cross_usdrub_via_cny=None,
        spread_si_vs_cny_pct=None,
        gl_contract=None,
        gl_rub_per_gram=None,
        global_gold_usd_oz=None,
        gold_implied_usdrub=None,
        spread_gold_vs_si_pct=None,
        verdict_ru="",
    )
    png = render_fx_contour_png(empty_fx, session_label="WEEKEND", updated_label="обновл.")
    img = _open_rgba(png)
    assert img.size == (1080, 680)
    assert _count_non_white_pixels(img, 240, 290, 840, 355) > 150
    assert _count_bright_accent_pixels(img, 40, 536, 1040, 650) == 0


def test_basis_card_empty_hides_zero_axis_and_mutes_kpis() -> None:
    """Empty /basis card hides the 0% vertical axis and renders muted KPIs."""
    png = render_basis_card_png([], session_label="WEEKEND", updated_label="обновл.")
    img = _open_rgba(png)
    assert img.width == 1080
    assert img.height >= 450
    # Zero axis at x = (434 + 824) // 2 = 629 must not be drawn near the top of the card.
    px = img.load()
    axis_dark_pixels = sum(
        1 for y in range(165, 195) if px[629, y][:3] != (16, 24, 43) and px[629, y][0] > 45
    )
    assert axis_dark_pixels == 0
    # Card center must show fallback message.
    assert _count_non_white_pixels(img, 240, 215, 840, 275) > 150
    # Bottom KPI cards must stay neutral slate.
    assert _count_bright_accent_pixels(img, 40, img.height - 150, 1040, img.height - 30) == 0


def test_curve_fx_basis_long_badge_and_populated_render_cleanly() -> None:
    """Populated /curve, /fx, and /basis cards handle long badges and zero spreads cleanly."""
    long_badge = "Выходной день · последний срез сессии MOEX 2026-12-20 04:30 MSK"
    curve = FuturesCurveData(
        root="SI",
        title_ru="Очень длинное название фьючерсной кривой USD/RUB (Si)",
        points=(
            FuturesCurvePoint("SiH7", date(2027, 3, 18), "18 мар 27", 95400.0, 88, None),
            FuturesCurvePoint("SiM7", date(2027, 6, 17), "17 июн 27", 95400.0, 179, 0.0),
            FuturesCurvePoint("SiU7", date(2027, 9, 16), "16 сен 27", 97200.0, 270, 1.89),
        ),
        front_to_next_pct=0.0,
        total_curve_pct=1.89,
        implied_annual_carry_pct=0.01,
        structure_label_ru="Контанго",
        interpretation_ru="Тест",
        session_label="WEEKEND",
        updated_label=long_badge,
    )
    curve_img = _open_rgba(render_futures_curve_png(curve))
    assert curve_img.size == (1080, 680)
    # Near-zero carry KPI (right bottom card) stays muted neutral.
    assert _count_bright_accent_pixels(curve_img, 550, 575, 1030, 620) == 0

    fx = FxContourSnapshot(
        si_contract="SiH7",
        si_usdrub=95.4,
        cr_contract="CRH7",
        cr_cnyrub=13.12,
        eu_contract="EuH7",
        eu_eurrub=101.5,
        global_usdcny=7.25,
        cross_usdrub_via_cny=95.12,
        spread_si_vs_cny_pct=0.29,
        gl_contract="GLH7",
        gl_rub_per_gram=8450.0,
        global_gold_usd_oz=2730.0,
        gold_implied_usdrub=96.26,
        spread_gold_vs_si_pct=0.90,
        verdict_ru="Закрытый контур в балансе",
    )
    fx_img = _open_rgba(render_fx_contour_png(fx, session_label="MAIN", updated_label=long_badge))
    assert fx_img.size == (1080, 680)
    # Right edge margin around secondary quote chips remains clean card white.
    px = fx_img.load()
    assert px[1025, 466][:3] == (16, 24, 43)

    basis_rows = [
        BasisRow("Si vs USDRUBF", "SiH7", 95400.0, "USDRUBF", 94200.0, 127.0, "контанго"),
        BasisRow("MX vs IMOEXF", "MXH7", 2950.0, "IMOEXF", 2965.0, -50.6, "бэквордация"),
        BasisRow("Flat test", "SRH7", 30000.0, "SBER", 300.0, 0.0, ""),
    ]
    basis_img = _open_rgba(render_basis_card_png(basis_rows, session_label="MAIN", updated_label=long_badge))
    assert basis_img.width == 1080
    assert basis_img.height >= 450
