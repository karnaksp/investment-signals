"""Batch 263 tests: lock FBT=0 across inner domain/ and application/ layers."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]


def test_ruff_zero_fbt_in_domain_and_application() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=FBT",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
