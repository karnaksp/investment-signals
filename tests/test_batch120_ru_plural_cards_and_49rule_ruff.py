"""Batch 120 tests: Russian pluralization across visual cards, /fee & /riskcalc polish, & 49-rule ruff guard."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _ru_plural,
    render_breadth_card_png,
    render_breakout_radar_png,
    render_signal_types_png,
    render_system_health_png,
)
from tinvest_signal_engine.domain.breakout_radar import BreakoutRadarScan
from tinvest_signal_engine.domain.chart_models import (
    SignalTypeBarItem,
    build_breadth_summary_data,
    build_signal_types_chart_data,
)
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.risk_calculator import format_riskcalc_usage_html

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_RUFF_49_RULES = (
    "F401,F402,F541,F601,F602,F632,F633,F811,F821,F822,F823,F841,"
    "B006,B007,B009,B010,B015,B018,B023,B026,B029,B030,B033,"
    "E711,E712,E713,E714,E721,E722,"
    "PLE,PIE,"
    "RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C401,C402,C403,C404,C405,C406,C416,C417,"
    "SIM101,SIM118,UP032,UP034"
)


@pytest.mark.parametrize(
    ("n", "expected"),
    [
        (0, "оценок"),
        (1, "оценка"),
        (2, "оценки"),
        (4, "оценки"),
        (5, "оценок"),
        (11, "оценок"),
        (14, "оценок"),
        (21, "оценка"),
        (22, "оценки"),
        (25, "оценок"),
        (101, "оценка"),
        (111, "оценок"),
        (-1, "оценка"),
        (-2, "оценки"),
    ],
)
def test_ru_plural_forms(n: int, expected: str) -> None:
    assert _ru_plural(n, "оценка", "оценки", "оценок") == expected


def test_visual_cards_smoke_singular_and_few_plural_paths() -> None:
    types_data = build_signal_types_chart_data(
        [SignalTypeBarItem("price_jump", "Импульс цены", 1, 100.0, 0.42)],
        days=7,
        session_label="MAIN_SESSION",
        updated_label="12:00 МСК",
    )
    assert types_data is not None
    png_types = render_signal_types_png(types_data)
    assert png_types.startswith(_PNG_MAGIC)
    assert len(png_types) > 5000

    breadth = build_breadth_summary_data(
        {"SBER_TQBR": {"last": 270.0, "change_pct": 1.2}},
        {"SBER_TQBR": {"pdh": 269.0, "pdl": 265.0, "last": 270.0}},
        session_label="MAIN_SESSION",
        updated_label="12:00 МСК",
    )
    assert breadth is not None
    png_breadth = render_breadth_card_png(breadth)
    assert png_breadth.startswith(_PNG_MAGIC)
    assert len(png_breadth) > 5000

    png_health = render_system_health_png(
        {
            "session_phase": "WEEKEND_SESSION",
            "llm_used": 1000,
            "llm_limit": 150000,
            "feed_health": {"Prime": "ok:1"},
            "news_count": 1,
            "prices_count": 10,
            "levels_count": 10,
            "alerts_count": 1,
            "notes_count": 0,
            "positions_count": 1,
            "shadow_candidates": 0,
            "shadow_detectors": 2,
        },
        updated_label="12:00 МСК",
    )
    assert png_health.startswith(_PNG_MAGIC)
    assert len(png_health) > 5000

    png_breakout = render_breakout_radar_png(
        BreakoutRadarScan(above_pdh=(), below_pdl=(), near_levels=(), scanned_count=2),
        session_label="MAIN_SESSION",
        updated_label="12:00 МСК",
    )
    assert png_breakout.startswith(_PNG_MAGIC)
    assert len(png_breakout) > 3000


def test_fee_short_alias_prodat() -> None:
    fb = compute_moex_fee_breakdown(label="SBER", entry_price=300.0, qty=100, side="продать")
    assert fb is not None
    assert fb.side == "short"


def test_riskcalc_usage_updated_gold_price() -> None:
    usage = format_riskcalc_usage_html()
    assert "GDH7 3700 5000" in usage
    assert "GDH7 2800" not in usage


def test_clickhouse_context_imports_cleanly() -> None:
    import tinvest_signal_engine.clickhouse_context as ch_ctx

    assert callable(ch_ctx.fetch_instrument_insights)


def test_no_hardcoded_unpluralized_strings_in_visual_cards() -> None:
    src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    forbidden = (
        "} оценок",
        "} активных типов",
        "} инструментов ·",
        "} инструментов MOEX",
        '} бумаг"',
        '} бумагам"',
        '} кластеров"',
        '} алертов"',
    )
    for snippet in forbidden:
        assert snippet not in src, f"Unpluralized phrase left in visual_cards.py: {snippet}"


def test_zero_ruff_49_rule_guard_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_49_RULES, "src/tinvest_signal_engine"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 49-rule check failed:\n{res.stdout}\n{res.stderr}"
