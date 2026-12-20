"""Batch 217 tests (Stages 875-878): repo-wide UP035 (collections.abc) modernization lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_EXPANDED_SELECT = (
    "PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_EXPANDED_IGNORE = "PT009,PT018,RUF001,RUF002,RUF003,RUF100,UP017,UP042"


def test_up035_deprecated_typing_imports_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=UP035",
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
    assert proc.returncode == 0, f"Ruff UP035 check failed:\n{proc.stdout}\n{proc.stderr}"


def test_expanded_ruff_gate_without_up035_ignore_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_EXPANDED_SELECT}",
            f"--ignore={_EXPANDED_IGNORE}",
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
    assert proc.returncode == 0, f"Expanded Ruff gate failed:\n{proc.stdout}\n{proc.stderr}"
