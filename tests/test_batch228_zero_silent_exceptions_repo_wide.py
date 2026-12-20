"""Batch 228 checks: zero silent S110/S112 exceptions across all of src/."""

from __future__ import annotations

import logging
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.trade_journal import (
    ClosedTrade,
    detect_anti_tilt_warning,
)

if TYPE_CHECKING:
    import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_src_has_zero_six_security_rules() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S101,S108,S110,S112,S310,S314",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff 6-security-rule findings:\n{result.stdout}\n{result.stderr}"


def test_trade_journal_anti_tilt_logs_debug_on_invalid_timestamp(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bad = ClosedTrade(
        ticker="SBER",
        side="long",
        entry_price=270.0,
        exit_price=268.0,
        pnl_pct=-0.74,
        opened_at="not-a-date",
        closed_at="not-a-date",
    )
    with caplog.at_level(logging.DEBUG, logger="tinvest_signal_engine.domain.trade_journal"):
        warning = detect_anti_tilt_warning((bad,))
    assert warning is None
    assert any(
        rec.levelno == logging.DEBUG and "unparseable closed_at" in rec.getMessage()
        for rec in caplog.records
    )
