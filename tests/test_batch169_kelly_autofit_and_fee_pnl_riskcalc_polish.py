"""Batch 169 (Stages 683-686): /kelly verdict auto-fit and /fee, /pnl, /riskcalc edge-case polish."""

from __future__ import annotations

from io import BytesIO

from PIL import Image, ImageDraw

from tinvest_signal_engine.adapters.visual_cards import (
    _clamp_text,
    _fit_font,
    render_fee_breakdown_png,
    render_kelly_card_png,
    render_position_size_png,
    render_trade_pnl_png,
)
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.risk_calculator import compute_position_size
from tinvest_signal_engine.domain.trade_math import compute_trade_pnl


def _open_rgb(png: bytes) -> Image.Image:
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 760)
    return img


def test_kelly_breakeven_verdict_fits_without_ellipsis() -> None:
    be = compute_kelly(win_rate_pct=50.0, avg_win_pct=1.0, avg_loss_pct=1.0, source_label="Безубыток")
    assert be is not None
    canvas = Image.new("RGBA", (1080, 100))
    draw = ImageDraw.Draw(canvas)
    fv = _fit_font(draw, be.verdict_ru, 932.0, bold=True, start_size=18, min_size=14)
    assert draw.textlength(be.verdict_ru, font=fv) <= 932.0
    assert "…" not in _clamp_text(draw, be.verdict_ru, fv, 932.0)
    _open_rgb(render_kelly_card_png(be))


def test_fee_negative_rates_clamped_and_zero_comm_short_uses_muted_kpi() -> None:
    fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=270.0,
        qty=100,
        side="short",
        commission_pct_per_side=-0.2,
        ndfl_pct=-5.0,
    )
    assert fb is not None
    assert fb.commission_pct_per_side == 0.0
    assert fb.ndfl_pct == 0.0
    assert fb.roundtrip_fee_rub == 0.0
    assert fb.breakeven_price == 270.0

    img = _open_rgb(render_fee_breakdown_png(fb))
    # Left bottom KPI value area ("0 ₽") has no warm-amber pixels
    kpi_crop = img.crop((60, 658, 220, 698))
    amber_pixels = [p for p in kpi_crop.getdata() if p[0] > 165 and 70 <= p[1] <= 110 and p[2] < 35]
    assert not amber_pixels


def test_fee_high_commission_negative_net_draws_red_bar() -> None:
    fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=270.0,
        qty=100,
        side="long",
        commission_pct_per_side=0.6,
    )
    assert fb is not None
    assert fb.scenarios[0].net_rub < 0.0

    img = _open_rgb(render_fee_breakdown_png(fb))
    # Row 0 bar track (ry_mid = 130 + 78 + 46 = 254, x = 480..836)
    track_crop = img.crop((485, 248, 530, 260))
    red_pixels = [p for p in track_crop.getdata() if p[0] > p[1] + 40 and p[0] > p[2] + 40]
    assert red_pixels


def test_position_size_and_trade_pnl_render_cleanly() -> None:
    plan, err = compute_position_size(
        ticker="SIH7",
        entry_price=85_000.0,
        stop_token="86500",
        risk_rub=25_000.0,
    )
    assert err == ""
    assert plan is not None
    _open_rgb(render_position_size_png(plan))

    pnl = compute_trade_pnl(
        entry_price=270.0,
        exit_price=270.0,
        qty=100.0,
        side="long",
        commission_pct_per_side=0.0,
    )
    assert pnl is not None
    _open_rgb(render_trade_pnl_png(pnl))
