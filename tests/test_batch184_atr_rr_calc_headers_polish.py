"""Regression tests for Batch 184 (Stages 743–746) /atr, /rr, /bond, /tax, and /compound polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_atr_plan_png,
    render_bond_yield_png,
    render_compound_growth_png,
    render_rr_card_png,
    render_ru_tax_png,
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


def test_atr_plan_zero_atr_mutes_kpis_and_stop_rows() -> None:
    """Zero ATR plan mutes both KPI cards and keeps stop/target rows neutral."""
    plan = SimpleNamespace(
        ticker="SBER",
        last_price=300.0,
        atr_abs=0.0,
        atr_pct=0.0,
        multiplier=1.5,
        stop_distance_abs=0.0,
        stop_distance_pct=0.0,
        long_stop=300.0,
        long_t1_2r=300.0,
        long_t2_3r=300.0,
        short_stop=300.0,
        short_t1_2r=300.0,
        short_t2_3r=300.0,
        volatility_bucket_ru="Нулевая",
        source_note="тест",
    )
    img = _open_rgba(render_atr_plan_png(plan, updated_label="обновл."))
    assert img.size == (1080, 710)
    assert _count_bright_accent_pixels(img, 40, 564, 1040, 678) == 0


def test_rr_card_long_label_and_quality_clamped_cleanly() -> None:
    """Very long /rr label and quality strings clamp without exceptions."""
    res = SimpleNamespace(
        label="ОЧЕНЬ_ДЛИННЫЙ_ТИКЕР_И_ОПИСАНИЕ_СДЕЛКИ_MOEX_2026",
        direction="long",
        entry=270.0,
        stop=265.0,
        target=285.0,
        risk_abs=5.0,
        reward_abs=15.0,
        risk_pct=1.85,
        reward_pct=5.56,
        rr_ratio=3.0,
        breakeven_win_rate_pct=25.0,
        ev_at_40_r=0.6,
        ev_at_50_r=1.0,
        ev_at_60_r=1.4,
        quality_label="Отличное соотношение риск/прибыль для свинг-сделки (выше 2R)",
    )
    img = _open_rgba(render_rr_card_png(res, updated_label="обновл."))
    assert img.size == (1080, 760)


def test_compound_zero_return_uses_neutral_header_badge() -> None:
    """Zero-return /compound renders a neutral slate header pill instead of green."""
    res = SimpleNamespace(
        start_rub=100_000.0,
        monthly_pct=0.0,
        months=12,
        final_rub=100_000.0,
        total_profit_rub=0.0,
        total_return_pct=0.0,
        net_after_ndfl_rub=100_000.0,
        milestones=(),
    )
    img = _open_rgba(render_compound_growth_png(res, updated_label="обновл."))
    assert img.size == (1080, 760)
    assert _count_bright_accent_pixels(img, 880, 38, 1040, 74) == 0


def test_bond_and_tax_long_badges_render_cleanly() -> None:
    """Bond and tax cards handle long header badges and high profit cleanly."""
    long_badge = "Выходной день · последний срез MOEX ОФЗ 2026-12-20 04:55 MSK"
    bond_res = SimpleNamespace(
        clean_price_rub=920.0,
        price_pct=92.0,
        annual_coupon_rub=110.0,
        coupons_per_year=2,
        years_to_maturity=3.0,
        ytm_gross_pct=15.4,
        ytm_net_pct=13.4,
        current_yield_pct=11.96,
        total_net_profit_rub=356.7,
        capital_gain_rub=80.0,
        total_coupons_rub=330.0,
    )
    assert _open_rgba(render_bond_yield_png(bond_res, updated_label=long_badge)).size == (1080, 760)

    tax_res = SimpleNamespace(
        gross_profit_rub=5_500_000.0,
        loss_offset_rub=500_000.0,
        taxable_base_rub=5_000_000.0,
        tax_13_rub=312_000.0,
        tax_15_rub=390_000.0,
        total_tax_rub=702_000.0,
        net_profit_rub=4_798_000.0,
        effective_rate_pct=14.04,
        tax_saved_by_loss_rub=75_000.0,
    )
    assert _open_rgba(render_ru_tax_png(tax_res, updated_label=long_badge)).size == (1080, 760)
