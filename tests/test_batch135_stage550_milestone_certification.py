"""Batch 135 (Stage 550) — Platform Milestone Certification & Permanent 365-Rule Ruff Guard."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import tinvest_signal_engine.services.visual_card_service as vcs
from tinvest_signal_engine.adapters.visual_cards import _calendar_cat_style
from tinvest_signal_engine.domain.chart_models import format_session_phase_ru
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.market_regime import MoexSessionPhase
from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    classify_news_item,
    match_tickers,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)

_RUFF_365_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "PLW0120,PLW0127,PLW0129,PLW0602,PLW0642,PLW1508,PLW2901,PLW3301,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM115,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039,"
    "PERF101,PERF102,PERF402,"
    "TRY201,TRY203,TRY401,"
    "RET501,RET502,RET503,RET504,"
    "DTZ001,DTZ002,DTZ003,DTZ004,DTZ005,DTZ006,DTZ007,DTZ011,DTZ012,"
    "FURB110,FURB129,FURB132,FURB136,FURB157,FURB161,FURB163,FURB166,FURB167,FURB168,FURB169,FURB171,FURB177,FURB181,FURB187,FURB188,"
    "FLY002,RSE102,T100,"
    "YTT101,YTT102,YTT103,YTT201,YTT202,YTT203,YTT204,YTT301,YTT302,YTT303,"
    "PGH004,PGH005,"
    "SLOT000,SLOT001,SLOT002,"
    "ISC001,ISC002,ISC003,"
    "LOG001,LOG002,LOG007,LOG009,LOG014,LOG015,"
    "B904,"
    "RUF006,RUF008,RUF009,RUF013,RUF017,RUF018,RUF022,RUF023,RUF024,RUF026,RUF028,RUF030,RUF032,RUF033,RUF034,"
    "SIM107,SIM109,SIM112,SIM113,SIM116,SIM201,SIM202,SIM208,SIM210,SIM211,SIM212,SIM220,SIM221,SIM222,SIM223,SIM300,SIM401,SIM905,SIM910,SIM911,"
    "PERF403,TRY002,"
    "PLW0108,PLW0131,PLW0133,PLW0177,PLW0211,PLW0245,PLW0406,PLW0604,PLW0711,PLW1501,PLW1509,PLW1510,PLW1641,PLW2101,"
    "SIM102,SIM108,UP041,"
    "UP004,UP006,UP007,UP008,UP010,UP011,UP014,UP019,UP020,UP021,UP023,UP025,UP026,UP029,UP030,UP033,UP036,UP040,UP043,UP044,UP045,UP046,UP047,"
    "G001,G002,G003,G004,G010,G101,G201,G202,"
    "EXE002,EXE003,EXE004,EXE005,"
    "TID251,TID253,"
    "INT001,INT002,INT003,"
    "ICN001,ICN002,ICN003,"
    "ASYNC100,ASYNC105,ASYNC109,ASYNC110,ASYNC115,ASYNC116,ASYNC210,ASYNC220,ASYNC221,ASYNC222,ASYNC230,ASYNC251,"
    "UP012,UP022,E702,"
    "PYI001,PYI002,PYI003,PYI004,PYI005,PYI006,PYI007,PYI008,PYI009,PYI010,PYI011,PYI012,PYI013,PYI014,PYI015,PYI016,PYI017,PYI018,PYI019,PYI020,PYI021,PYI024,PYI025,PYI026,PYI029,PYI030,PYI032,PYI033,PYI035,PYI036,PYI041,PYI042,PYI043,PYI044,PYI045,PYI046,PYI047,PYI048,PYI049,PYI050,PYI051,PYI052,PYI053,PYI054,PYI055,PYI056,PYI058,PYI061,PYI062,PYI063,PYI064,PYI066,"
    "NPY001,NPY002,NPY003,NPY201,"
    "Q001,Q002,"
    "E401,E703,E902,"
    "F403,F404,F406,F407,F501,F502,F503,F504,F505,F506,F507,F508,F509,F521,F522,F523,F524,F525"
)


def test_stage550_ruff_365_rule_guard_src_and_scripts() -> None:
    rules = _RUFF_365_RULES.split(",")
    assert len(rules) == 365
    assert len(set(rules)) == 365
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_365_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 365-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"


def test_stage550_platform_invariants_and_lazy_pil() -> None:
    res = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"check_architecture.py failed:\n{res.stdout}\n{res.stderr}"
    assert len(BOT_MENU_COMMANDS) == 75
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80

    for rel in (
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "src/tinvest_signal_engine/adapters/channel_performance_card.py",
    ):
        tree = ast.parse(Path(rel).read_text(encoding="utf-8"), filename=rel)
        for node in tree.body:
            if isinstance(node, ast.Import):
                assert all(a.name != "PIL" and not a.name.startswith("PIL.") for a in node.names)
            elif isinstance(node, ast.ImportFrom):
                assert not (node.module or "").startswith("PIL")

    zero_arg = [
        name
        for name, fn in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and not [
            p
            for p in inspect.signature(fn).parameters.values()
            if p.default is inspect._empty
            and p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        ]
    ]
    assert len(zero_arg) >= 40


def test_stage550_product_quality_regressions_locked() -> None:
    for phase in MoexSessionPhase:
        assert format_session_phase_ru(phase.value) != phase.value
        assert format_session_phase_ru(phase.name) != phase.name

    cats = ("HOLIDAY", "CBR", "ROSSTAT", "MACRO", "TAX", "EXPIRATION", "DIVIDEND", "OTHER")
    styles = [_calendar_cat_style(c) for c in cats]
    assert len({s[0] for s in styles}) == 8

    assert "AKRN" not in match_tickers("Макрон опубликовал декларацию о доходах")
    assert "AKRN" in match_tickers("Акрон увеличил выпуск минеральных удобрений")
    assert classify_news_item(title="Макрон опубликовал декларацию о доходах").category == NewsEventCategory.NOISE
    assert (
        classify_news_item(title="Иран предложил снять санкции с судов через Ормузский пролив").sentiment
        == "POSITIVE"
    )
