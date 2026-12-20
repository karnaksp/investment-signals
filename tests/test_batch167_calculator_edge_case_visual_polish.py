"""Batch 167 (Stages 675-678): calculator edge-case visual polish tests (/tax, /margin, /bond)."""

from __future__ import annotations

from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_bond_yield_png,
    render_margin_carry_png,
    render_ru_tax_png,
)
from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry
from tinvest_signal_engine.domain.ru_tax_calculator import compute_ru_investment_tax


def _open_rgb(png: bytes) -> Image.Image:
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 760)
    return img


def test_tax_png_full_loss_offset_draws_emerald_full_bar_and_zero_tax_kpi() -> None:
    res = compute_ru_investment_tax(500_000.0, loss_offset_rub=500_000.0)
    assert res.total_tax_rub == 0.0
    assert res.tax_saved_by_loss_rub > 0.0

    img = _open_rgb(render_ru_tax_png(res))
    # Right edge of stacked bar fills cleanly in emerald (16, 185, 129)
    br, bg, bb = img.getpixel((1000, 214))
    assert bg > br + 40
    assert bg > bb
    # Top-right efficiency pill is emerald
    pr, pg, _pb = img.getpixel((1030, 56))
    assert pg > pr
    # Left bottom KPI value area ("0 ₽") uses emerald, not warm amber
    kpi_crop = img.crop((60, 658, 220, 698))
    amber_pixels = [
        p for p in kpi_crop.getdata() if p[0] > 165 and 70 <= p[1] <= 110 and p[2] < 35
    ]
    assert not amber_pixels


def test_tax_png_zero_profit_uses_neutral_pill_and_muted_kpis() -> None:
    res = compute_ru_investment_tax(0.0, loss_offset_rub=0.0)
    img = _open_rgb(render_ru_tax_png(res))
    # Top-right pill background matches _PILL_BG (226, 232, 240)
    assert img.getpixel((1030, 56)) == (226, 232, 240)
    # Left bottom KPI value area has no emerald or warm-amber ink
    kpi_crop = img.crop((60, 658, 220, 698))
    vivid_pixels = [
        p
        for p in kpi_crop.getdata()
        if (p[0] > 165 and 70 <= p[1] <= 110 and p[2] < 35) or (p[1] > p[0] + 40)
    ]
    assert not vivid_pixels


def test_margin_png_extreme_leverage_and_zero_rate_semantics() -> None:
    res = compute_margin_carry(notional_rub=500_000.0, leverage=4.0, annual_rate_pct=0.0)
    assert res is not None
    assert res.approx_margin_call_drop_pct == 0.0
    assert res.monthly_cost_rub == 0.0

    img = _open_rgb(render_margin_carry_png(res))
    # Top-right leverage pill is crisp red-100 (254, 226, 226) for >=4x
    assert img.getpixel((1030, 56)) == (254, 226, 226)
    # Zero-rate right bottom KPI value area ("0 ₽") has no warm-amber pixels
    kpi_crop = img.crop((570, 658, 760, 698))
    amber_pixels = [
        p for p in kpi_crop.getdata() if p[0] > 165 and 70 <= p[1] <= 110 and p[2] < 35
    ]
    assert not amber_pixels


def test_margin_png_normal_leverage_preserves_blue_and_amber_tiers() -> None:
    res_2x = compute_margin_carry(notional_rub=500_000.0, leverage=2.0, annual_rate_pct=22.0)
    res_3x = compute_margin_carry(notional_rub=500_000.0, leverage=3.0, annual_rate_pct=22.0)
    assert res_2x is not None
    assert res_3x is not None

    img_2x = _open_rgb(render_margin_carry_png(res_2x))
    img_3x = _open_rgb(render_margin_carry_png(res_3x))
    assert img_2x.getpixel((1030, 56)) == (219, 234, 254)
    assert img_3x.getpixel((1030, 56)) == (254, 243, 199)


def test_bond_png_zero_coupon_and_negative_ytm_render_cleanly() -> None:
    zero_c = compute_bond_yield(price_pct=75.0, annual_coupon_rub=0.0, years_to_maturity=2.0)
    assert zero_c.total_coupons_rub == 0.0
    _open_rgb(render_bond_yield_png(zero_c))

    neg_y = compute_bond_yield(price_pct=150.0, annual_coupon_rub=50.0, years_to_maturity=1.0)
    assert neg_y.ytm_net_pct < 0.0
    img_neg = _open_rgb(render_bond_yield_png(neg_y))
    # Negative YTM left bottom KPI value area contains red ink (r > g + 40)
    kpi_crop = img_neg.crop((60, 658, 280, 698))
    red_pixels = [p for p in kpi_crop.getdata() if p[0] > p[1] + 40 and p[0] > p[2] + 40]
    assert red_pixels
