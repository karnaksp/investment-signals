"""Batch 218 tests (Stages 879-882): zero PT009 unittest asserts & UP017 datetime.UTC lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_TIGHT_SELECT = (
    "PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_TIGHT_IGNORE = "PT018,RUF001,RUF002,RUF003,RUF100,UP042"


def test_pt009_and_up017_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=PT009,UP017",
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
    assert proc.returncode == 0, f"Ruff PT009/UP017 check failed:\n{proc.stdout}\n{proc.stderr}"


def test_tightened_ruff_gate_without_pt009_and_up017_ignores() -> None:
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
