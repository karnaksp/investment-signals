"""Batch 233 checks: exact +/-0.05 and +/-0.005 boundary parity and 75-selector Ruff lock."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import _fmt_pct_1, _tile_color

_REPO_ROOT = Path(__file__).resolve().parents[1]
_MASTER_75_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,AIR,"
    "DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY400,TRY401,PT,RUF,UP,"
    "PLE,PLW,PLR0206,PLR0402,PLR1704,PLR1711,PLR1714,PLR1722,PLR1730,"
    "PLR1733,PLR1736,PLR5501,PTH,"
    "T203,PLC0206,PLC0208,PLC0414,PLC1901,PLC2801,"
    "PLR0124,PLR0133,PLR0202,PLR0203,PLR1702,PLR1716,PLR2044,PLR6201"
)
_MASTER_IGNORE = "N818,PT018,RUF001,RUF002,RUF003,RUF100"


def test_tile_color_matches_fmt_pct_1_at_exact_boundaries() -> None:
    assert _fmt_pct_1(-0.05) == "-0.1%"
    assert _tile_color(-0.05) == (248, 113, 113, 255)
    assert _fmt_pct_1(0.05) == "+0.1%"
    assert _tile_color(0.05) == (52, 211, 153, 255)
    assert _fmt_pct_1(0.049) == "0.0%"
    assert _tile_color(0.049) == (226, 232, 240, 255)
    assert _fmt_pct_1(-0.049) == "0.0%"
    assert _tile_color(-0.049) == (226, 232, 240, 255)


def test_visual_cards_has_zero_strict_negative_eps_mismatches() -> None:
    vc_text = (
        _REPO_ROOT / "src" / "tinvest_signal_engine" / "adapters" / "visual_cards.py"
    ).read_text(encoding="utf-8")
    pattern = re.compile(r"<\s*-0\.00?5[: ]|>\s*0\.00?5:")
    matches = pattern.findall(vc_text)
    assert not matches, f"Strict eps boundary mismatches found: {matches}"


def test_repo_75_selector_master_ruff_lock() -> None:
    for cmd in (
        [
            "ruff",
            "check",
            f"--select={_MASTER_75_SELECT}",
            f"--ignore={_MASTER_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            "ruff",
            "check",
            "--select=SLF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
    ):
        result = subprocess.run(
            cmd,
            cwd=_REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, f"Ruff failed ({cmd}):\n{result.stdout}\n{result.stderr}"
