"""Batch 121 tests: 100% Russian MOEX session phases, /news genitive plural, SIM114, & 66-rule ruff guard."""

from __future__ import annotations

import re
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_signal_types_png,
    render_system_health_png,
)
from tinvest_signal_engine.domain.chart_models import (
    SignalTypeBarItem,
    build_signal_types_chart_data,
    format_session_phase_ru,
)
from tinvest_signal_engine.domain.market_regime import MoexSessionPhase
from tinvest_signal_engine.domain.signal_llm import (
    LlmAnalysisResult,
    format_llm_analysis_plain,
)
from tinvest_signal_engine.domain.telegram_commands import format_news_command_html

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_CYRILLIC_RE = re.compile(r"[А-Яа-яЁё]")
_RUFF_66_RULES = (
    "F401,F402,F541,F601,F602,F632,F633,F811,F821,F822,F823,F841,"
    "B006,B007,B009,B010,B015,B018,B023,B026,B029,B030,B033,"
    "E711,E712,E713,E714,E721,E722,"
    "PLE,PIE,"
    "RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM110,SIM114,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039"
)

_LEGACY_PHASE_ALIASES = (
    "WEEKEND_SESSION",
    "MAIN_SESSION",
    "MORNING_SESSION",
    "EVENING_SESSION",
    "CLEARING",
    "PREMARKET",
    "PRE_MARKET",
    "OFF_HOURS",
    "HOLIDAY",
    "MOEX_HOLIDAY_DAY",
    "CLOSING_AUCTION",
)


def test_all_moex_session_phases_and_aliases_render_in_russian() -> None:
    tokens = list(_LEGACY_PHASE_ALIASES)
    for phase in MoexSessionPhase:
        tokens.append(phase.value)
        tokens.append(phase.name)

    for token in tokens:
        label = format_session_phase_ru(token)
        assert _CYRILLIC_RE.search(label), f"Missing Cyrillic in format_session_phase_ru({token!r}) -> {label!r}"
        assert "_" not in label, f"Raw underscore leaked in format_session_phase_ru({token!r}) -> {label!r}"
        assert label != token, f"Unmapped token returned verbatim: {token!r}"


@pytest.mark.parametrize(
    ("count", "expected"),
    [
        (1, "(из 1 кластера)"),
        (2, "(из 2 кластеров)"),
        (5, "(из 5 кластеров)"),
        (11, "(из 11 кластеров)"),
        (21, "(из 21 кластера)"),
    ],
)
def test_news_command_genitive_pluralization(count: int, expected: str) -> None:
    clusters = [
        SimpleNamespace(
            title=f"Новость {i}",
            sentiment="NEUTRAL",
            impact_score=5,
            sources=("Prime",),
            tickers=("SBER",),
            url="",
            published_at_msk="12:00",
        )
        for i in range(count)
    ]
    out = format_news_command_html(clusters)
    assert expected in out


def test_visual_cards_smoke_with_raw_english_session_tokens() -> None:
    for phase in ("WEEKEND_SESSION", "MAIN_ACTIVE"):
        png = render_system_health_png(
            {
                "session_phase": phase,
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
        assert png.startswith(_PNG_MAGIC)
        assert len(png) > 5000

    types_data = build_signal_types_chart_data(
        [SignalTypeBarItem("price_jump", "Импульс цены", 1, 100.0, 0.42)],
        days=7,
        session_label="EVENING_SESSION_19_2350",
        updated_label="12:00 МСК",
    )
    assert types_data is not None
    png_types = render_signal_types_png(types_data)
    assert png_types.startswith(_PNG_MAGIC)
    assert len(png_types) > 5000


def test_format_llm_analysis_plain_catalyst_branch() -> None:
    base = {
        "reaction_type": "impulsive",
        "trade_bias": "BULLISH",
        "suggested_action": "BUY",
        "risk_factor": "Волатильность",
    }
    with_flag = LlmAnalysisResult(has_catalyst=True, catalyst_summary="Отчёт Сбера", **base)
    without_flag = LlmAnalysisResult(has_catalyst=False, catalyst_summary="Дивиденды Лукойла", **base)
    empty_cat = LlmAnalysisResult(has_catalyst=True, catalyst_summary="", **base)

    assert "Катализатор: Отчёт Сбера" in format_llm_analysis_plain(with_flag)
    assert "Катализатор: Дивиденды Лукойла" in format_llm_analysis_plain(without_flag)
    assert "Катализатор:" not in format_llm_analysis_plain(empty_cat)


def test_zero_ruff_66_rule_guard_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_66_RULES, "src/tinvest_signal_engine"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 66-rule check failed:\n{res.stdout}\n{res.stderr}"
