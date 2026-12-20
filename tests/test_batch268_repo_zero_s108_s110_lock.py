"""Batch 268 tests: permanent 100% repo-wide S108=0, S110=0 and tightened Bandit S locks."""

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


def test_ruff_repo_wide_zero_s108_s110_lock() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select=S108,S110",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_ruff_repo_wide_tightened_bandit_s_lock() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select=S",
            "--ignore=S101,S104,S105,S106,S311,S603,S607,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
