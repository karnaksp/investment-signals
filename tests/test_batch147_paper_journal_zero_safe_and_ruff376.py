"""Batch 147 regression tests: /paper & /journal zero-safe KPI polish and 376-rule src+scripts ruff guard."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

_RUFF_NEW_6_RULES = "PTH101,PTH113,PTH123,Q000,Q004,PT018"




def test_src_and_scripts_ruff_376_rule_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_RUFF_NEW_6_RULES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stdout + res.stderr
