"""Batch 170 (Stages 687-690): /journal, /paper, and /stress empty-state and edge-case visual polish."""

from __future__ import annotations

from datetime import datetime, timezone
import inspect
from io import BytesIO
from types import SimpleNamespace

from PIL import Image, ImageDraw

from tinvest_signal_engine.adapters.visual_cards import (
    _fit_font,
    render_paper_portfolio_png,
    render_portfolio_stress_png,
    render_trade_journal_png,
)
from tinvest_signal_engine.domain.paper_trading import PaperAccount, PaperPosition
from tinvest_signal_engine.domain.trade_journal import ClosedTrade


def _open_rgb(png: bytes, expected_size: tuple[int, int]) -> Image.Image:
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == expected_size
    return img


def test_journal_empty_shows_dashes_and_losing_pf_uses_red_and_antitilt_fits() -> None:
    empty_png = render_trade_journal_png([], days=30, updated_label="01:15 МСК")
    _open_rgb(empty_png, (1080, 706))
    j_src = inspect.getsource(render_trade_journal_png)
    assert "Ожидание сделок" in j_src
    assert "Закрытых сделок нет" in j_src

    now_iso = datetime.now(timezone.utc).isoformat()
    trades = [
        ClosedTrade(ticker="SBER", side="long", entry_price=270.0, exit_price=263.25, pnl_pct=-2.5, opened_at=now_iso, closed_at=now_iso),
        ClosedTrade(ticker="GAZP", side="long", entry_price=150.0, exit_price=147.75, pnl_pct=-1.5, opened_at=now_iso, closed_at=now_iso),
        ClosedTrade(ticker="LKOH", side="long", entry_price=6800.0, exit_price=6834.0, pnl_pct=0.5, opened_at=now_iso, closed_at=now_iso),
    ]
    warn = "Антитильт: 2 стопа подряд — сделайте паузу 30 минут, снизьте объём и не пытайтесь отыграться."
    loss_img = _open_rgb(render_trade_journal_png(trades, days=30, anti_tilt_warning=warn), (1080, 804))

    # Card index 2 ("Профит-фактор") value area uses red ink when PF < 1.0
    pf_crop = loss_img.crop((556, 155, 770, 195))
    red_pixels = [p for p in pf_crop.getdata() if p[0] > p[1] + 40 and p[0] > p[2] + 40]
    assert red_pixels

    canvas = Image.new("RGBA", (1080, 100))
    draw = ImageDraw.Draw(canvas)
    fw = _fit_font(draw, warn, 940.0, bold=True, start_size=17, min_size=13)
    assert draw.textlength(warn, font=fw) <= 940.0


def test_paper_long_username_and_missing_quote_pill() -> None:
    pos = PaperPosition(
        ticker="SBER",
        side="long",
        entry_price=270.50000000000006,
        notional_rub=100_000.0,
        opened_at="2026-12-20T01:00:00+00:00",
    )
    acc = PaperAccount(
        user_id="u1",
        user_name="ОченьДлинноеИмяТрейдераMOEX",
        cash_rub=900_000.0,
        positions=(pos,),
    )
    img = _open_rgb(render_paper_portfolio_png(acc, moex_prices={}), (1080, 418))
    # Missing-quote pill background at right side of row 0 matches _PILL_BG (226, 232, 240)
    assert img.getpixel((1000, 325)) == (226, 232, 240)


def test_stress_empty_exposure_uses_muted_kpis_and_proper_times_sign() -> None:
    rep = SimpleNamespace(
        source_label="ДлиннаяМеткаПортфеля",
        total_exposure_rub=0.0,
        long_exposure_rub=0.0,
        short_exposure_rub=0.0,
        top_risk_ticker="—",
        top_risk_share_pct=0.0,
        scenarios=(),
    )
    img = _open_rgb(render_portfolio_stress_png(rep, updated_label="01:15 МСК"), (1080, 760))
    # Right KPI ("Главный риск") has no warm-amber ink when top_share == 0
    kpi_crop = img.crop((730, 158, 980, 198))
    amber_pixels = [p for p in kpi_crop.getdata() if p[0] > 165 and 70 <= p[1] <= 110 and p[2] < 35]
    assert not amber_pixels
    assert "0.95×–1.30×" in inspect.getsource(render_portfolio_stress_png)
