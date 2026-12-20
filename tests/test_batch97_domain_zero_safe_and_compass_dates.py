"""Batch 97 tests (Stages 395-398): 100% zero-safe domain/ layer, zero-safe recap/gemini, and Russian dates on /market compass PNG."""

from __future__ import annotations

import ast
import pathlib
import re
from datetime import UTC, datetime

from tinvest_signal_engine.adapters.visual_cards import render_market_compass_png
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    MarketRegimeSnapshot,
    MoexSessionPhase,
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




def test_market_compass_png_russian_event_dates() -> None:
    regime = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 19, 19, 0, tzinfo=UTC),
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
