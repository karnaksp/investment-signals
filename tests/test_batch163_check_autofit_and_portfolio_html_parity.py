"""Batch 163 regression tests: /check Gate #6 auto-fit & /portfolio HTML↔PNG parity."""

from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_pretrade_checklist_png
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.portfolio_radar import format_portfolio_radar_html
from tinvest_signal_engine.domain.pretrade_checklist import evaluate_pretrade_checklist
from tinvest_signal_engine.domain.trade_journal import ClosedTrade
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile


def test_portfolio_radar_html_parity_and_ru_label() -> None:
    now = datetime(2026, 12, 20, 9, 0, tzinfo=timezone.utc)
    profile = TraderProfile(
        risk_rub=10_000.0,
        watchlist=("SBER",),
        positions=(
            ManualPosition(ticker="BMF7", side="long", entry_price=90.0, opened_at=now.isoformat()),
            ManualPosition(ticker="SIH7", side="short", entry_price=85000.0, opened_at=now.isoformat()),
        ),
    )
    trade = ClosedTrade(
        ticker="SBER",
        side="long",
        entry_price=270.0,
        exit_price=275.4,
        pnl_pct=2.0,
        opened_at=now.isoformat(),
        closed_at=now.isoformat(),
    )
    html_out = format_portfolio_radar_html(
        profile=profile,
        alerts=(),
        journal=(trade,),
        moex_prices={"BMF7_SPBFUT": {"last": 90.52}, "SIH7_SPBFUT": {"last": 85032.5}},
        now=now,
    )
    assert "Фьючерсы" in html_out
    assert "Фьючерсы/Прочее" not in html_out
    assert "в плюс <code>100%</code>" in html_out
    assert "win <code>" not in html_out


def test_check_gate_detail_autofit_smlt_headline() -> None:
    root = Path(__file__).resolve().parents[1]
    src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "_fit_font(d, g_detail, 824, bold=False, start_size=16, min_size=13)" in src

    headline = "ЦБ считает важным учесть интересы владельцев облигаций при добанкротной санации «Самолета»"
    clock = compute_moex_session_clock(datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc))
    res = evaluate_pretrade_checklist(
        ticker="SMLT",
        side="long",
        last_price=215.35,
        pdh=222.6,
        pdl=213.1,
        clock=clock,
        risk_rub=10_000.0,
        open_positions=(),
        sector="Энергетика и пром.",
        anti_tilt_warning=None,
        recent_news=(("NEGATIVE", headline),),
    )
    png = render_pretrade_checklist_png(res, last_price=215.35, updated_label="03:55 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 5000
    img = Image.open(BytesIO(png)).convert("RGB")
    amber_px = sum(
        1
        for x in range(184, 1008)
        for y in range(565, 595)
        if (px := img.getpixel((x, y)))[0] > 160 and px[0] - px[2] > 100
    )
    assert amber_px > 50
