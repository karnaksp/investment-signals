"""Batch 143 regression tests: /fee short-side sign (HTML + PNG) and final Russian UI/menu labels."""

from __future__ import annotations

from io import BytesIO

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_fee_breakdown_png
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.moex_fee_calculator import (
    compute_moex_fee_breakdown,
    format_fee_breakdown_html,
)
from tinvest_signal_engine.domain.paper_trading import (
    PaperAccount,
    format_paper_portfolio_html,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_shadow_command_html,
)


def test_fee_breakdown_html_shows_minus_sign_for_short_and_plus_for_long() -> None:
    short_fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=300.0,
        qty=100,
        side="short",
    )
    assert short_fb is not None
    short_html = format_fee_breakdown_html(short_fb)
    for move in ("-0.5%", "-1.0%", "-2.0%", "-3.0%"):
        assert f"<b>{move}</b>" in short_html
    assert "<b>+0.5%</b>" not in short_html
    assert "<b>+3.0%</b>" not in short_html

    long_fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=300.0,
        qty=100,
        side="long",
    )
    assert long_fb is not None
    long_html = format_fee_breakdown_html(long_fb)
    for move in ("+0.5%", "+1.0%", "+2.0%", "+3.0%"):
        assert f"<b>{move}</b>" in long_html


def test_fee_breakdown_png_renders_distinct_short_vs_long_badges() -> None:
    short_fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=300.0,
        qty=100,
        side="short",
    )
    long_fb = compute_moex_fee_breakdown(
        label="SBER",
        entry_price=300.0,
        qty=100,
        side="long",
    )
    assert short_fb is not None
    assert long_fb is not None

    short_png = render_fee_breakdown_png(short_fb, updated_label="19.12 23:30")
    long_png = render_fee_breakdown_png(long_fb, updated_label="19.12 23:30")
    for raw in (short_png, long_png):
        assert raw.startswith(b"\x89PNG")
        assert len(raw) > 5000

    # Sample scenario move pill area (left column x=76..155, scenario rows y=230..570).
    short_img = Image.open(BytesIO(short_png)).convert("RGB")
    long_img = Image.open(BytesIO(long_png)).convert("RGB")

    short_pixels = [
        short_img.getpixel((x, y))
        for x in range(78, 145)
        for y in range(230, 560)
    ]
    long_pixels = [
        long_img.getpixel((x, y))
        for x in range(78, 145)
        for y in range(230, 560)
    ]

    soft_red = (254, 242, 242)
    soft_green = (236, 253, 245)
    assert soft_red in short_pixels
    assert soft_green not in short_pixels
    assert soft_green in long_pixels


def test_telegram_menu_and_shadow_and_paper_ru_labels() -> None:
    menu = dict(BOT_MENU_COMMANDS)
    assert "кэри" in menu["curve"]
    assert "carry" not in menu["curve"].lower()
    assert f"{len(MOEX_QUIZ_BANK)} вопросов" in menu["quiz"]
    assert "80 вопросов" in menu["quiz"]

    shadow_html = format_shadow_command_html(
        [
            {
                "signal_type": "TEST_SIG",
                "n": 12,
                "positive_rate_pct": 75.0,
                "avg_return_bps": 42.5,
                "gate_status": "SHADOW",
            }
        ]
    )
    assert "в плюс 75%" in shadow_html
    assert "ср. +42.5 б.п." in shadow_html
    assert "win=" not in shadow_html
    assert "avg=" not in shadow_html

    acct = PaperAccount(
        user_id="42",
        user_name="Тест",
        cash_rub=1_015_000.0,
        realized_pnl_rub=15_000.0,
        trades_closed=3,
        wins=2,
    )
    paper_html = format_paper_portfolio_html(acct, moex_prices={})
    assert "(в плюс: 2)" in paper_html
    assert "(win " not in paper_html
