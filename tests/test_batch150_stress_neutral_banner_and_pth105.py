"""Batch 150 regression tests: /stress market-neutral banner polish and PTH105 Path.replace 378-rule ruff guard."""

from __future__ import annotations

import inspect
from io import BytesIO
from pathlib import Path
import shutil
import subprocess

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import render_portfolio_stress_png
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
)


def test_stress_hedged_zero_shows_centered_neutral_banner() -> None:
    hedged = compute_portfolio_stress(
        (
            StressPositionInput(ticker="SBER", side="long", notional_rub=200_000.0, sector="Финансы"),
            StressPositionInput(ticker="VTBR", side="short", notional_rub=200_000.0, sector="Финансы"),
        ),
        source_label="Хедж 50/50",
    )
    assert hedged is not None
    png = render_portfolio_stress_png(hedged, updated_label="03:02 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 5000

    img = Image.open(BytesIO(png)).convert("RGB")
    banner_strip = [img.getpixel((x, y)) for x in range(200, 880) for y in range(660, 686)]
    muted_pixels = sum(1 for r, g, b in banner_strip if r < 140 and g < 150 and b < 170)
    assert muted_pixels > 150

    # No dangling vertical divider above the centered message.
    divider_top = [img.getpixel((540, y)) for y in range(638, 654)]
    assert all(px == (255, 255, 255) for px in divider_top)

    assert "Рыночно-нейтральный портфель" in inspect.getsource(render_portfolio_stress_png)


def test_src_and_scripts_ruff_378_pth105_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=PTH105",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stdout + res.stderr
