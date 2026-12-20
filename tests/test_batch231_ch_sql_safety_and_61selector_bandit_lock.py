"""Batch 231 checks: ClickHouse SQL identifier safety, 61-selector Ruff lock, full Bandit S suite."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.services import phase6_audit
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter

_REPO_ROOT = Path(__file__).resolve().parents[1]
_MASTER_61_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,AIR,"
    "DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY400,TRY401,PT,RUF,UP,"
    "PLE,PLW,PLR0206,PLR0402,PLR1704,PLR1711,PLR1714,PLR1722,PLR1730,"
    "PLR1733,PLR1736,PLR5501,PTH"
)
_MASTER_IGNORE = "N818,PT018,RUF001,RUF002,RUF003,RUF100"


def test_clickhouse_identifier_and_instrument_guards_reject_injection() -> None:
    with pytest.raises(ValueError, match="Invalid ClickHouse database identifier"):
        ClickHouseMoexStatsAdapter(
            base_url="http://clickhouse:8123",
            database="signal_engine; DROP TABLE x",
        )

    adapter = ClickHouseMoexStatsAdapter(
        base_url="http://clickhouse:8123",
        database="signal_engine",
    )
    try:
        assert adapter._database == "signal_engine"
    finally:
        adapter.close()

    assert phase6_audit._safe_ch_db("signal_engine") == "signal_engine"
    with pytest.raises(ValueError, match="Invalid ClickHouse database identifier"):
        phase6_audit._safe_ch_db("db; DROP")
    assert phase6_audit._safe_instrument_literal("SBER_TQBR' OR 1=1--") == "SBER_TQBROR11--"


def test_repo_61_selector_master_ruff_lock() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_MASTER_61_SELECT}",
            f"--ignore={_MASTER_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"61-selector ruff failed:\n{result.stdout}\n{result.stderr}"


def test_src_passes_full_bandit_s_suite_excl_documented_four() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S",
            "--ignore=S104,S105,S311,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"Bandit S suite failed:\n{result.stdout}\n{result.stderr}"
