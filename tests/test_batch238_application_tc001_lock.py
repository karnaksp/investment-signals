"""Batch 238 checks: zero TC001 type-only imports across domain/ and application/."""

from __future__ import annotations

import importlib
import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_domain_and_application_have_zero_tc001_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=TC001",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC001 findings:\n{result.stdout}\n{result.stderr}"


def test_application_modules_import_cleanly_at_runtime() -> None:
    for mod_name in (
        "tinvest_signal_engine.application.reliable_processing",
        "tinvest_signal_engine.application.delivery",
        "tinvest_signal_engine.application.delivery_recovery",
        "tinvest_signal_engine.application.scientific_candle_models",
        "tinvest_signal_engine.application.hypothesis_portfolio_runner",
        "tinvest_signal_engine.application.signal_outcomes",
        "tinvest_signal_engine.application.breaking_news_alerts",
    ):
        mod = importlib.import_module(mod_name)
        assert mod is not None
