"""Batch 248 checks: full Bandit S lock on src/ + scripts/ and D100/D104/COM818/COM819."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_src_and_scripts_have_zero_bandit_s_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=S",
            "--ignore=S104,S105,S311,S608",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"Bandit S findings:\n{result.stdout}\n{result.stderr}"


def test_repo_has_zero_d104_and_com818_com819_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=D104,COM818,COM819",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"D104/COM findings:\n{result.stdout}\n{result.stderr}"


def test_src_and_scripts_have_zero_d100_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=D100",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"D100 findings:\n{result.stdout}\n{result.stderr}"
