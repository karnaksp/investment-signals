"""Batch 219 tests (Stages 883-886): UP042 StrEnum migration & 100% pyupgrade (UP) family lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.domain.market_regime import EquityRegime, MoexSessionPhase
from tinvest_signal_engine.domain.news_intelligence import NewsEventCategory
from tinvest_signal_engine.domain.trading_phases import TradingPhase

_ROOT = Path(__file__).resolve().parents[1]
_TIGHT_SELECT = (
    "PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_TIGHT_IGNORE = "PT018,RUF001,RUF002,RUF003,RUF100"


def test_str_enums_preserve_string_equality_and_values() -> None:
    for enum_cls in (MoexSessionPhase, EquityRegime, NewsEventCategory, TradingPhase):
        member = next(iter(enum_cls))
        assert isinstance(member, str)
        assert member == member.value
        assert str(member) == member.value


def test_full_pyupgrade_up_family_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=UP",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff UP check failed:\n{proc.stdout}\n{proc.stderr}"


def test_tightened_ruff_gate_with_100pct_up_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_TIGHT_SELECT}",
            f"--ignore={_TIGHT_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Tightened Ruff gate failed:\n{proc.stdout}\n{proc.stderr}"
