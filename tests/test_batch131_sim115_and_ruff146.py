"""Batch 131 tests: context-managed secret reads (SIM115), Decimal constants, & permanent 146-rule ruff guard."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.bond_convergence import PAR_PRICE, ROUND_TRIP_COST_BPS

_RUFF_146_RULES = (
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
    "FURB110,FURB129,FURB132,FURB136,FURB157,FURB161,FURB163,FURB166,FURB167,FURB168,FURB169,FURB171,FURB177,FURB181,FURB187,FURB188"
)


def test_secret_reads_use_context_managers() -> None:
    for rel in (
        "src/tinvest_signal_engine/adapters/market_data_provider.py",
        "src/tinvest_signal_engine/services/trader_copilot_service.py",
    ):
        for line in Path(rel).read_text(encoding="utf-8").splitlines():
            if "open(" in line:
                assert line.strip().startswith("with open("), f"Bare open() in {rel}: {line.strip()}"


def test_bond_convergence_decimal_constants() -> None:
    assert PAR_PRICE == Decimal(100)
    assert ROUND_TRIP_COST_BPS == Decimal(20)


def test_ruff_146_rule_selector_count_and_zero_warnings() -> None:
    rules = _RUFF_146_RULES.split(",")
    assert len(rules) == 146
    assert len(set(rules)) == 146
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [ruff_bin, "check", "--select", _RUFF_146_RULES, target],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 146-rule check failed in {target}:\n{res.stdout}\n{res.stderr}"
