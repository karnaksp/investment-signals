"""Batch 129 tests: /parity outer-loop sym bug fix, caption pluralization, & 110-rule ruff guard."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import pytest

import tinvest_signal_engine.domain.chart_models as cm

_RUFF_110_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "PLW0120,PLW0127,PLW0129,PLW0602,PLW0642,PLW1508,PLW2901,PLW3301,"
    "RUF005,RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039"
)


def test_build_parity_chart_data_preserves_global_symbol_in_fallback_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cm, "lookup_moex_record", lambda _cand, _prices: None)
    quotes = [SimpleNamespace(symbol="NG=F", change_pct=-1.0)]
    prices = {"NGF7_SPBFUT": {"last": 3.5, "change_pct": -6.7}}
    data = cm.build_parity_chart_data(quotes, prices)
    assert data is not None
    assert len(data.items) == 1
    assert data.items[0].global_symbol == "NG=F"
    assert data.items[0].moex_ticker == "NGF7"


def test_visual_card_service_captions_have_no_unpluralized_fragments() -> None:
    src = Path("src/tinvest_signal_engine/services/visual_card_service.py").read_text(encoding="utf-8")
    for snippet in (
        "} сигналов,",
        '} оценок"',
        "} инструментов ·",
        "} пар · ",
    ):
        assert snippet not in src, f"Hardcoded plural left in visual_card_service.py: {snippet}"


def test_ruff_110_rule_selector_count_and_zero_warnings() -> None:
    rules = _RUFF_110_RULES.split(",")
    assert len(rules) == 110
    assert len(set(rules)) == 110
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_110_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 110-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"
