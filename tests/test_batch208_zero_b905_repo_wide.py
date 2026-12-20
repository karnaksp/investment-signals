"""Batch 208 (Stages 841-844): lock B905 (explicit zip strict=) to 0 across entire own repo."""

from __future__ import annotations

import ast
from pathlib import Path
import shutil
import subprocess

import pytest

_MODIFIED_SCRIPTS = (
    "scripts/research_mine_directional_states.py",
    "scripts/research_mine_false_positive_guards.py",
    "scripts/research_mine_honest_market_states.py",
    "scripts/research_mine_price_patterns.py",
    "scripts/research_mine_selective_rules.py",
    "scripts/research_morning_retracement.py",
    "scripts/research_morning_retracement_competing.py",
    "scripts/research_price_prediction_lib.py",
    "scripts/research_share_pair_reversion.py",
    "scripts/research_train_price_models.py",
)


def _run_ruff(rules: str) -> subprocess.CompletedProcess[str]:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    return subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={rules}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def test_100pct_own_repo_has_zero_ruff_b905_warnings() -> None:
    """Permanent guard locking B905 to 0 across src/tinvest_signal_engine, scripts/, and tests/."""
    proc = _run_ruff("B905")
    assert proc.returncode == 0, f"Ruff B905 warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_combined_five_family_modern_ruff_lock_repo_wide() -> None:
    """Combined guard enforcing PERF, RUF007, C4, FURB, and B905 = 0 across own codebase."""
    proc = _run_ruff("PERF,RUF007,C4,FURB,B905")
    assert proc.returncode == 0, f"Five-family modern Ruff lock failed:\n{proc.stdout}\n{proc.stderr}"


def test_refactored_b905_scripts_parse_cleanly() -> None:
    """All 10 refactored scripts parse cleanly with no duplicate top-level symbols."""
    repo_root = Path(__file__).resolve().parent.parent
    for rel in _MODIFIED_SCRIPTS:
        tree = ast.parse((repo_root / rel).read_text(encoding="utf-8"), filename=rel)
        seen: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                assert node.name not in seen, f"Duplicate top-level symbol {node.name} in {rel}"
                seen.add(node.name)
