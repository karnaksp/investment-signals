"""Batch 274 tests: permanent zero S608 SQL-safety lock across tests/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]


def _ruff_bin() -> str:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    return ruff_bin


def test_ruff_tests_zero_s608_lock() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select=S608",
            "tests",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_ruff_tests_tightened_bandit_s_without_s608_lock() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select=S",
            "--ignore=S101,S104,S105,S106,S603",
            "tests",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
