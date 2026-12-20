"""Batch 259 tests: /basis second-positive KPI emerald green and 60-selector Era-1000+ Ruff lock."""

from __future__ import annotations

import io
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_basis_card_png

_ROOT = Path(__file__).resolve().parents[1]
_ERA1000_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY301,TRY400,TRY401,"
    "PT,RUF,UP,PL,PTH,TC,I,D104,D2,D3,D4,COM818,COM819,ARG"
)
_ERA1000_IGNORE = (
    "N818,RUF001,RUF002,RUF003,RUF100,"
    "PLC0415,PLR0911,PLR0912,PLR0913,PLR0915,PLR2004,D203,D213"
)


def test_render_basis_card_second_positive_kpi_uses_emerald_green() -> None:
    rows = [
        SimpleNamespace(label="Газпром", front_ticker="GZH7", ref_ticker="GAZP", basis_bps=350.0, note="контанго"),
        SimpleNamespace(label="Сбер", front_ticker="SRH7", ref_ticker="SBER", basis_bps=341.0, note="контанго"),
        SimpleNamespace(label="USD/RUB", front_ticker="SIM7", ref_ticker="SIH7", basis_bps=169.0, note="кэри"),
    ]
    png = render_basis_card_png(rows, session_label="CLOSED", updated_label="09:05 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000

    with Image.open(io.BytesIO(png)) as img:
        rgb = img.convert("RGB")
        h = rgb.height
        crop = rgb.crop((560, h - 104, 800, h - 58))
        pixels = list(crop.getdata())

    emerald_hits = sum(1 for r, g, b in pixels if g > r + 40 and g > b + 15)
    blue_hits = sum(1 for r, g, b in pixels if abs(r - 29) < 12 and abs(g - 78) < 12 and abs(b - 216) < 12)
    assert emerald_hits >= 50
    assert blue_hits == 0


def test_era1000_expanded_60selector_master_ruff_lock() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_ERA1000_SELECT}",
            f"--ignore={_ERA1000_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
