"""Batch 226 checks: /snap ATR precision parity and zero S108 /tmp defaults in src/."""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING

from tinvest_signal_engine.adapters.visual_cards import (
    _fmt_price_delta,
    render_ticker_snapshot_png,
)
from tinvest_signal_engine.config import RuntimeSettings

if TYPE_CHECKING:
    import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_fmt_price_delta_matches_reference_price_scale() -> None:
    assert _fmt_price_delta((271.13 - 269.32) * 1.5, ref_price=270.82) == "2.72"
    assert _fmt_price_delta(1250.5, ref_price=5200.0) == "1 250.50"
    assert _fmt_price_delta(0.0042, ref_price=0.05) == "0.0042"
    assert _fmt_price_delta(2.0, ref_price=5.5) == "2.00"

    for ticker, price, pdl, pdh in (
        ("SBER", 270.82, 269.32, 271.13),
        ("VTBR", 0.0215, 0.0210, 0.0220),
    ):
        snap = SimpleNamespace(
            ticker=ticker,
            display_name=ticker,
            sector="Финансы",
            session_label="MOEX",
            last_price=price,
            change_pct=0.06,
            change_5m_pct=0.0,
            pdh=pdh,
            pdl=pdl,
            prev_close=(pdh + pdl) / 2.0,
            in_watchlist=False,
            recent_signals=(),
            alerts=(),
            position=None,
            note=None,
        )
        png = render_ticker_snapshot_png(snap, updated_label="07:21 МСК")
        assert png.startswith(b"\x89PNG\r\n\x1a\n")


def test_config_ingestor_health_path_uses_tempdir_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("INGESTOR_HEALTH_SNAPSHOT_PATH", raising=False)
    expected = Path(tempfile.gettempdir()) / "investment-signals" / "ingestor-health.json"
    assert RuntimeSettings.from_env().ingestor_health_snapshot_path == expected

    custom = str(Path(tempfile.gettempdir()) / "custom-ingestor-health.json")
    monkeypatch.setenv("INGESTOR_HEALTH_SNAPSHOT_PATH", custom)
    assert RuntimeSettings.from_env().ingestor_health_snapshot_path == Path(custom)


def test_src_has_zero_s101_s108_s310_s314_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S101,S108,S310,S314",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff S101/S108/S310/S314 findings:\n{result.stdout}\n{result.stderr}"
