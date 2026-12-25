"""Regression tests for Batch 189 (Stages 763–766) /rating, /curve overview, and /digest card polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_futures_curves_overview_png,
    render_personal_digest_png,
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




def test_futures_curves_overview_empty_and_near_zero_carry_render_cleanly() -> None:
    """Empty /curve overview stays neutral and near-zero carry KPI stays muted slate."""
    empty_img = _open_rgba(render_futures_curves_overview_png([], updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 220) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    flat_curve = SimpleNamespace(
        root="SI",
        title_ru="Фьючерс USD/RUB",
        points=(SimpleNamespace(contract="SiH7"), SimpleNamespace(contract="SiM7")),
        structure_label_ru="Флэт",
        implied_annual_carry_pct=0.02,
        total_curve_pct=0.01,
    )
    near_zero_img = _open_rgba(
        render_futures_curves_overview_png([flat_curve], updated_label="05:12 МСК")
    )
    assert near_zero_img.width == 1080
    # Left KPI ("Макс. кэри (годовых)") at ky0=288..ky1=402 must remain muted for abs(tc) < 0.05.
    assert _count_bright_accent_pixels(near_zero_img, 40, 288, 531, 402) == 0


def test_personal_digest_empty_and_unbroken_headline_render_cleanly() -> None:
    """Empty /digest mutes top KPIs; unbroken headline token and warning fit inside cards."""
    empty_data = SimpleNamespace(
        clock_str="",
        session_phase_ru="Выходной день",
        next_event_line="",
        pulse_score=None,
        pulse_mood="",
        breadth_line="",
        positions_summary=(),
        watch_movers=(),
        nearest_alerts=(),
        top_news=(),
        anti_tilt_warning="",
    )
    empty_img = _open_rgba(render_personal_digest_png(empty_data, updated_label=""))
    assert empty_img.size == (1080, 752)
    assert _count_bright_accent_pixels(empty_img, 40, 114, 1040, 224) == 0

    long_data = SimpleNamespace(
        clock_str="Выходной день · 2026-12-20 05:12 MSK",
        session_phase_ru="Основная сессия (MOEX TQBR дневной режим)",
        next_event_line="Очень длинная строка следующего события " * 4,
        pulse_score=50,
        pulse_mood="Нейтрально",
        breadth_line="",
        positions_summary=("SBER long 270.00 (0.00%)",),
        watch_movers=("GAZP 130.00 (+0.00%)",),
        nearest_alerts=(),
        top_news=(("NEUTRAL", "СУПЕРДЛИННОЕБЕЗПРОБЕЛОВСЛОВОДЛЯПРОВЕРКИПЕРЕПОЛНЕНИЯ" * 2),),
        anti_tilt_warning="⚠️ " + ("Высокая волатильность — снизьте объём риска и проверьте стопы! " * 3),
    )
    long_img = _open_rgba(render_personal_digest_png(long_data, updated_label="05:12 МСК"))
    assert long_img.size == (1080, 840)
    px = long_img.load()
    assert px[1028, 540][:3] == (16, 24, 43)
    # Exact 0.00% position pill stays neutral slate.
    assert _count_bright_accent_pixels(long_img, 400, 328, 503, 358) == 0


