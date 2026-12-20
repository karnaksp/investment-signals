"""Regression tests for Batch 183 (Stages 739–742) /stats, /cbr, and /pivot card polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_cbr_benchmark_png,
    render_pivot_levels_png,
    render_signal_stats_png,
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


def test_signal_stats_empty_and_zero_return_render_neutral() -> None:
    """Empty /stats mutes summary & KPIs and zero-return KPIs stay neutral slate."""
    empty_img = _open_rgba(render_signal_stats_png([], days=7, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 240, 230, 840, 310) > 120
    assert _count_bright_accent_pixels(empty_img, 40, 145, 1040, 200) == 0
    assert _count_bright_accent_pixels(empty_img, 40, empty_img.height - 150, 1040, empty_img.height - 30) == 0

    zero_row = SimpleNamespace(
        signal_type="volume_spike",
        count=3,
        positive_count=1,
        win_rate_pct=33.3,
        avg_return_pct=0.0,
        best_ticker="SBER",
        best_return_pct=0.0,
    )
    zero_img = _open_rgba(render_signal_stats_png([zero_row], days=7, updated_label="обновл."))
    ky0 = zero_img.height - 144
    assert _count_bright_accent_pixels(zero_img, 40, ky0 + 40, 1030, ky0 + 82) == 0


def test_cbr_benchmark_zero_alpha_renders_neutral_bar_and_kpi() -> None:
    """Exact-parity 0.00 pp idea renders neutral gray bar and muted KPI."""
    res = SimpleNamespace(
        key_rate_pct=16.0,
        mmf_gross_pct=15.5,
        mmf_net_annual_pct=13.485,
        mmf_net_monthly_pct=1.12,
        equity_hurdle_annual_pct=21.0,
        equity_hurdle_monthly_pct=1.75,
        monthly_rub_per_1m=11238.0,
        daily_rub_per_1m=370.0,
        target_yield_pct=15.5,
        target_net_pct=13.485,
        alpha_vs_mmf_pct=0.0,
    )
    img = _open_rgba(render_cbr_benchmark_png(res, updated_label="обновл."))
    assert img.width == 1080
    assert _count_bright_accent_pixels(img, 420, 430, 1020, 495) == 0
    ky0 = img.height - 144
    assert _count_bright_accent_pixels(img, 550, ky0 + 40, 1030, ky0 + 82) == 0


def test_pivot_levels_exact_at_pivot_renders_neutral_pill_and_no_stub_bar() -> None:
    """Price exactly at Pivot uses neutral top badge, no bar stub, and muted KPI."""
    res = SimpleNamespace(
        ticker="SBER",
        last_price=300.0,
        pdh=306.0,
        pdl=294.0,
        prev_close=300.0,
        pivot=300.0,
        r1=306.0,
        r2=312.0,
        s1=294.0,
        s2=288.0,
        zone_label_ru="На уровне Pivot (баланс)",
        dist_to_pivot_pct=0.0,
    )
    img = _open_rgba(render_pivot_levels_png(res, updated_label="обновл."))
    assert img.size == (1080, 794)
    assert _count_bright_accent_pixels(img, 760, 148, 1004, 178) == 0
    # Row 2 ("P" row) track must stay free of any blue bar stub.
    assert _count_bright_accent_pixels(img, 608, 450, 868, 480) == 0
    # Right KPI ("Отклонение от Pivot") stays neutral slate.
    assert _count_bright_accent_pixels(img, 550, 690, 1030, 730) == 0


def test_stats_cbr_pivot_populated_and_long_badge_render_cleanly() -> None:
    """Populated /stats, /cbr, and /pivot cards handle long badges cleanly."""
    long_badge = "Выходной день · последний срез MOEX 2026-12-20 04:52 MSK"
    stats_rows = [
        SimpleNamespace(
            signal_type="volume_spike",
            count=5,
            positive_count=4,
            win_rate_pct=80.0,
            avg_return_pct=1.42,
            best_ticker="SBER",
            best_return_pct=3.15,
        ),
    ]
    assert _open_rgba(render_signal_stats_png(stats_rows, days=30, updated_label=long_badge)).width == 1080

    cbr_no_target = SimpleNamespace(
        key_rate_pct=16.0,
        mmf_gross_pct=15.5,
        mmf_net_annual_pct=13.485,
        mmf_net_monthly_pct=1.12,
        equity_hurdle_annual_pct=21.0,
        equity_hurdle_monthly_pct=1.75,
        monthly_rub_per_1m=11238.0,
        daily_rub_per_1m=370.0,
    )
    assert _open_rgba(render_cbr_benchmark_png(cbr_no_target, updated_label=long_badge)).width == 1080

    cbr_target = SimpleNamespace(
        key_rate_pct=16.0,
        mmf_gross_pct=15.5,
        mmf_net_annual_pct=13.485,
        mmf_net_monthly_pct=1.12,
        equity_hurdle_annual_pct=21.0,
        equity_hurdle_monthly_pct=1.75,
        monthly_rub_per_1m=11238.0,
        daily_rub_per_1m=370.0,
        target_yield_pct=24.0,
        target_net_pct=20.88,
        alpha_vs_mmf_pct=7.395,
    )
    assert _open_rgba(render_cbr_benchmark_png(cbr_target, updated_label=long_badge)).width == 1080

    pivot_res = SimpleNamespace(
        ticker="SBER",
        last_price=303.5,
        pdh=306.0,
        pdl=294.0,
        prev_close=300.0,
        pivot=300.0,
        r1=306.0,
        r2=312.0,
        s1=294.0,
        s2=288.0,
        zone_label_ru="Очень длинное название зоны между Pivot и сопротивлением R1 (выше баланса)",
        dist_to_pivot_pct=1.17,
    )
    assert _open_rgba(render_pivot_levels_png(pivot_res, updated_label=long_badge)).size == (1080, 794)
