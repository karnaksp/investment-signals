"""Batch 149 regression tests: /stress hedged-zero neutral polish and 377-src / 374-tests ruff locks."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import shutil
import subprocess

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_DARK,
    _RED_DARK,
    render_portfolio_stress_png,
)
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
    format_portfolio_stress_html,
)


def test_stress_hedged_zero_html_and_png_render_neutral() -> None:
    hedged = compute_portfolio_stress(
        (
            StressPositionInput(ticker="SBER", side="long", notional_rub=200_000.0, sector="Финансы"),
            StressPositionInput(ticker="VTBR", side="short", notional_rub=200_000.0, sector="Финансы"),
        ),
        source_label="Хедж 50/50",
    )
    assert hedged is not None
    html_out = format_portfolio_stress_html(hedged)
    assert "⚪" in html_out
    assert "<b>0 ₽</b>" in html_out
    assert "+0 ₽" not in html_out
    assert "-0 ₽" not in html_out
    assert "🟢" not in html_out

    png_h = render_portfolio_stress_png(hedged, updated_label="03:00 МСК")
    assert png_h.startswith(b"\x89PNG")
    assert len(png_h) > 5000
    ih = Image.open(BytesIO(png_h)).convert("RGB")
    bottom_pixels = [ih.getpixel((x, y)) for x in range(70, 1000) for y in range(655, 705)]
    assert _GREEN_DARK not in bottom_pixels
    assert _RED_DARK not in bottom_pixels

    directional = compute_portfolio_stress(
        (StressPositionInput(ticker="SBER", side="long", notional_rub=200_000.0, sector="Финансы"),),
        source_label="Лонг SBER",
    )
    assert directional is not None
    png_d = render_portfolio_stress_png(directional, updated_label="03:00 МСК")
    assert png_d.startswith(b"\x89PNG")
    assert len(png_d) > 5000
    id_img = Image.open(BytesIO(png_d)).convert("RGB")
    left_takeaway = [id_img.getpixel((x, y)) for x in range(70, 500) for y in range(655, 705)]
    right_takeaway = [id_img.getpixel((x, y)) for x in range(570, 1000) for y in range(655, 705)]
    assert _RED_DARK in left_takeaway
    assert _GREEN_DARK in right_takeaway


def test_ruff_377_src_and_374_tests_guards() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    res_src = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=UP037",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_src.returncode == 0, res_src.stdout + res_src.stderr

    res_tests = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=PTH101,PTH105,PTH113,PTH123,Q004",
            "tests",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_tests.returncode == 0, res_tests.stdout + res_tests.stderr
