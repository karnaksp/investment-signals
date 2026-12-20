"""Batch 267 tests: zero BLE001 in domain and 63-selector Era-1050+ Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tinvest_signal_engine.domain.trade_journal import (
    ClosedTrade,
    compute_journal_stats,
    detect_anti_tilt_warning,
)

_ROOT = Path(__file__).resolve().parents[1]

_ERA1050_SELECTORS = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY301,TRY400,TRY401,"
    "PT,RUF,UP,PL,PTH,TC,I,D104,D2,D3,D4,COM818,COM819,ARG,FBT,FAST,D106"
)
_ERA1050_IGNORES = (
    "N818,RUF001,RUF002,RUF003,RUF100,PLC0415,"
    "PLR0911,PLR0912,PLR0913,PLR0915,PLR2004,D203,D213"
)


def _ruff_bin() -> str:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    return ruff_bin


def test_domain_layer_zero_ble001() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select=BLE001",
            "src/tinvest_signal_engine/domain",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_trade_journal_handles_malformed_closed_at_safely() -> None:
    now = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
    recent_iso = (now - timedelta(hours=1)).isoformat()
    trades = [
        ClosedTrade("SBER", "long", 270.0, 267.0, -1.1, "", "not-a-date"),
        ClosedTrade("GAZP", "long", 130.0, 128.0, -1.5, "", ""),
        ClosedTrade("LKOH", "long", 7000.0, 6900.0, -1.4, "", recent_iso),
        ClosedTrade("GMKN", "long", 120.0, 118.0, -1.6, "", recent_iso),
        ClosedTrade("PLZL", "long", 1400.0, 1380.0, -1.4, "", recent_iso),
    ]

    warning = detect_anti_tilt_warning(trades, now=now, streak_threshold=3)
    assert warning is not None
    assert "3 убыточных закрытия подряд" in warning

    stats = compute_journal_stats(trades, days=30, now=now)
    assert stats["count"] == 5


def test_repo_63_selector_era1050_master_ruff_lock() -> None:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            f"--select={_ERA1050_SELECTORS}",
            f"--ignore={_ERA1050_IGNORES}",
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
