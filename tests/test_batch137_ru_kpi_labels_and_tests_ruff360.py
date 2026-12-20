"""Batch 137 tests: complete Russian KPI labels on visual cards & permanent 360-rule tests/ ruff guard."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_signal_stats_png,
    render_top_tickers_png,
)
from tinvest_signal_engine.domain.signal_stats_view import SignalTypeStatRow
from tinvest_signal_engine.domain.top_tickers_view import TickerSignalStatRow

_RUFF_360_TESTS_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "PLW0108,PLW0120,PLW0127,PLW0129,PLW0602,PLW0642,PLW1508,PLW2901,PLW3301,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM115,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039,"
    "PERF101,PERF102,PERF402,"
    "TRY201,TRY203,TRY401,"
    "RET501,RET502,RET503,RET504,"
    "DTZ002,DTZ003,DTZ004,DTZ005,DTZ006,DTZ007,DTZ011,DTZ012,"
    "FURB110,FURB129,FURB132,FURB136,FURB161,FURB163,FURB166,FURB167,FURB168,FURB169,FURB171,FURB177,FURB181,FURB187,FURB188,"
    "RSE102,T100,"
    "YTT101,YTT102,YTT103,YTT201,YTT202,YTT203,YTT204,YTT301,YTT302,YTT303,"
    "PGH004,PGH005,"
    "SLOT000,SLOT001,SLOT002,"
    "ISC001,ISC002,ISC003,"
    "LOG001,LOG002,LOG007,LOG009,LOG014,LOG015,"
    "B904,"
    "RUF006,RUF008,RUF009,RUF013,RUF017,RUF018,RUF022,RUF023,RUF024,RUF026,RUF028,RUF030,RUF032,RUF033,RUF034,"
    "SIM107,SIM109,SIM112,SIM113,SIM116,SIM201,SIM202,SIM208,SIM210,SIM211,SIM212,SIM220,SIM221,SIM222,SIM223,SIM401,SIM905,SIM910,SIM911,"
    "PERF403,TRY002,"
    "PLW0131,PLW0133,PLW0177,PLW0211,PLW0245,PLW0406,PLW0604,PLW0711,PLW1501,PLW1509,PLW1510,PLW1641,PLW2101,"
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


def test_visual_cards_no_mixed_english_kpi_labels() -> None:
    src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert " · win " not in src
    assert '"Win Rate"' not in src
    assert '"Profit Factor"' not in src


def test_top_tickers_and_signal_stats_png_smoke() -> None:
    top_png = render_top_tickers_png(
        [TickerSignalStatRow(ticker="SMLT", count=3, win_rate_pct=100.0, avg_return_pct=4.73, best_return_pct=6.74)],
        days=14,
        updated_label="02:15 МСК",
    )
    assert top_png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(top_png) > 5000

    stats_png = render_signal_stats_png(
        [
            SignalTypeStatRow(
                signal_type="Снятие стопов сверху",
                count=12,
                positive_count=10,
                win_rate_pct=83.3,
                avg_return_pct=1.25,
                best_return_pct=6.04,
                best_ticker="NGZ6",
            )
        ],
        days=7,
        updated_label="02:15 МСК",
    )
    assert stats_png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(stats_png) > 5000


def test_tests_ruff_360_rule_guard_zero_warnings() -> None:
    rules = _RUFF_360_TESTS_RULES.split(",")
    assert len(rules) == 360
    assert len(set(rules)) == 360
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_360_TESTS_RULES, "tests"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 360-rule check failed in tests:\n{res.stdout}\n{res.stderr}"
