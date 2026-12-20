"""Batch 243 checks: isort lock on tests/ & scripts/ plus INP/T201 hygiene locks on src/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_tests_and_scripts_have_zero_isort_findings() -> None:
    result = subprocess.run(
        [shutil.which("ruff") or "/opt/homebrew/bin/ruff", "check", "--select=I", "tests", "scripts"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"I001 findings:\n{result.stdout}\n{result.stderr}"


def test_src_has_zero_implicit_namespace_packages() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=INP",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"INP findings:\n{result.stdout}\n{result.stderr}"


def test_src_inner_and_adapter_layers_have_zero_print_calls() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=T201",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "src/tinvest_signal_engine/adapters",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"T201 findings:\n{result.stdout}\n{result.stderr}"
