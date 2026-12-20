"""Batch 229 checks: /vol breakout overflow & 2-decimal KPI and zero S603/S607 in src/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

from tinvest_signal_engine import runtime_info
from tinvest_signal_engine.adapters.visual_cards import render_volatility_card_png
from tinvest_signal_engine.domain.volatility_scanner import (
    BreakoutItem,
    RangeItem,
    VolatilityScanSnapshot,
)

if TYPE_CHECKING:
    import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_volatility_card_reconciles_overflow_count_and_two_decimal_precision() -> None:
    snap = VolatilityScanSnapshot(
        breakouts_up=(
            BreakoutItem("NAH7", 28181.5, "up", "PDH", 27996.5, 0.66),
            BreakoutItem("PHOR", 4776.0, "up", "PDH", 4774.0, 0.04),
            BreakoutItem("PDH7", 945.88, "up", "PDH", 945.57, 0.03),
            BreakoutItem("IRAO", 2.2738, "up", "PDH", 2.2735, 0.01),
        ),
        breakouts_down=(
            BreakoutItem("RIH7", 82810.0, "down", "PDL", 82840.0, -0.04),
            BreakoutItem("AKRN", 15447.5, "down", "PDL", 15452.5, -0.03),
        ),
        widest_range=(RangeItem("DIAS", 4200.0, 4.47, -0.10),),
        tightest_coil=(RangeItem("GDH7", 3747.1, 0.20, 0.0),),
        total_scanned=69,
        total_breakouts_up=4,
        total_breakouts_down=2,
    )
    png = render_volatility_card_png(snap, updated_label="07:28 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")

    vc_src = (_REPO_ROOT / "src" / "tinvest_signal_engine" / "adapters" / "visual_cards.py").read_text(
        encoding="utf-8"
    )
    assert 'f" (+{hidden_br})"' in vc_src
    assert "widest[0].range_pct:.2f}%" in vc_src


def test_runtime_info_git_sha_handles_missing_git_binary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runtime_info.shutil, "which", lambda _name: None)
    assert runtime_info._git_sha() == "unknown"


def test_src_has_zero_eight_security_rules() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=S101,S108,S110,S112,S310,S314,S603,S607",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ruff 8-security-rule findings:\n{result.stdout}\n{result.stderr}"
