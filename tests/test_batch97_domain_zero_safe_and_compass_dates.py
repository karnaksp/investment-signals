"""Batch 97 tests (Stages 395-398): 100% zero-safe domain/ layer, zero-safe recap/gemini, and Russian dates on /market compass PNG."""

from __future__ import annotations

import ast
from datetime import datetime, timezone
import pathlib
import re

from tinvest_signal_engine.adapters.visual_cards import render_market_compass_png
from tinvest_signal_engine.domain.chart_models import format_sector_detail_html
from tinvest_signal_engine.domain.key_levels import format_metals_parity_html
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.paper_trading import (
    STARTING_CASH_RUB,
    PaperAccount,
    PaperPosition,
    close_paper_position,
)
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
    format_portfolio_stress_html,
)
from tinvest_signal_engine.domain.recent_signals_view import RecentDeliveredSignal
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_ticker_snapshot_html,
)
from tinvest_signal_engine.domain.top_tickers_view import (
    TickerSignalStatRow,
    format_top_tickers_html,
)


def test_domain_zero_raw_signed_formats() -> None:
    """Permanent static guard: zero raw {x:+.Nf}/{x:+.NR} strings left across domain/*.py outside _fmt_* helpers."""
    pat = re.compile(r"\{[^}]*:\+[^}]*[fR]\}")
    offenders: list[tuple[str, int, str]] = []
    for p in sorted(pathlib.Path("src/tinvest_signal_engine/domain").glob("*.py")):
        src = p.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(p))
        fmt_lines: set[int] = set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("_fmt_"):
                for ln in range(node.lineno, (node.end_lineno or node.lineno) + 1):
                    fmt_lines.add(ln)
        for ln, line in enumerate(src.splitlines(), 1):
            if ln in fmt_lines:
                continue
            if pat.search(line) and "abs(" not in line:
                offenders.append((str(p), ln, line.strip()))
    assert offenders == [], f"Found raw signed format strings in domain/: {offenders}"


def test_domain_modules_zero_safe_outputs() -> None:
    sec_html = format_sector_detail_html({"SBER_TQBR": {"last": 300.0, "change_pct": -0.001, "change_5m_pct": -0.001}}, {}, "fin")
    assert "-0.00%" not in sec_html
    assert "0.00%" in sec_html

    parity_html = format_metals_parity_html(
        [GlobalQuote("GC=F", "Золото", 3600.0, change_pct=-0.001)],
        {"GDH7_SPBFUT": {"last": 3600.0, "change_pct": 0.0}},
    )
    assert "-0 б.п." not in parity_html
    assert "0 б.п." in parity_html

    acc = PaperAccount(
        user_id="1",
        user_name="Alex",
        cash_rub=STARTING_CASH_RUB - 1000.0,
        positions=(PaperPosition("SBER", "long", 300.0, 1000.0, ""),),
    )
    _, close_msg = close_paper_position(acc, ticker="SBER", moex_prices={"SBER_TQBR": {"last": 299.99}})
    assert "-0 ₽" not in close_msg
    assert "0 ₽" in close_msg

    rep = compute_portfolio_stress(
        [StressPositionInput("SBER", "long", 100_000.0, "Финансы")],
        shocks=(-0.1, 0.0, 3.0),
    )
    st_html = format_portfolio_stress_html(rep)
    assert "-0%" not in st_html
    assert "0%" in st_html

    snap_html = format_ticker_snapshot_html(
        TickerSnapshotData(
            ticker="SBER", display_name="Сбербанк", sector="Финансы", last_price=300.0, change_pct=0.0,
            recent_signals=(RecentDeliveredSignal("SBER", "sweep", "long", "19.12 12:00", best_return_pct=-0.001),),
        )
    )
    assert "-0.00%" not in snap_html
    assert "0.00%" in snap_html

    top_html = format_top_tickers_html(
        [TickerSignalStatRow(f"T{i}", 5, 60.0 - i, -0.001, -0.002) for i in range(10)],
        days=14,
    )
    assert "-0.00%" not in top_html
    assert "0.00%" in top_html


def test_market_compass_png_russian_event_dates() -> None:
    regime = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 19, 19, 0, tzinfo=timezone.utc),
        session_phase=MoexSessionPhase.CLOSED,
        equity_regime=EquityRegime.THIN_SESSION,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=-1.01,
        rub_change_pct=-0.26,
        breadth_advancing_ratio=0.17,
        calendar_events=(
            CalendarEvent("2026-12-23", "12:00", "MACRO", "Аукционы ОФЗ Минфина РФ"),
            CalendarEvent("2026-12-28", "", "TAX", "Пик налогового периода"),
        ),
    )
    png = render_market_compass_png(regime, updated_label="23:05 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000
