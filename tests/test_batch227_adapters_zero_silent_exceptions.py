"""Batch 227 checks: zero silent S110/S112 exceptions across all adapters."""

from __future__ import annotations

import logging
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore

if TYPE_CHECKING:
    import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]


class _CorruptRedis:
    def get(self, _key: str) -> bytes:
        return b"{bad"

    def set(self, _key: str, _value: str) -> None:
        return None


def test_adapters_have_zero_s110_and_s112_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S110,S112",
            "src/tinvest_signal_engine/adapters",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff S110/S112 findings:\n{result.stdout}\n{result.stderr}"


def test_redis_stores_log_debug_on_corrupt_payload(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = RedisPriceAlertStore(
        _CorruptRedis(),
        mirror_path=str(tmp_path / "alerts.json"),
    )
    with caplog.at_level(logging.DEBUG, logger="tinvest_signal_engine.adapters.redis_price_alerts"):
        alerts = store.load()
    assert alerts == ()
    assert any(
        rec.levelno == logging.DEBUG and "price alerts" in rec.getMessage()
        for rec in caplog.records
    )
