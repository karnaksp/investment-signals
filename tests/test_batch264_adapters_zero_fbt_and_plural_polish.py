"""Batch 264 tests: lock FBT=0 across domain/application/adapters and verify pluralized copy."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
)
from tinvest_signal_engine.adapters.visual_cards import (
    render_portfolio_radar_png,
    render_watchlist_board_png,
)

_ROOT = Path(__file__).resolve().parents[1]


def test_ruff_zero_fbt_in_domain_application_adapters() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=FBT",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "src/tinvest_signal_engine/adapters",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_font_helpers_require_keyword_booleans() -> None:
    assert channel_performance_card._font(24, bold=True, mono=False) is not None
    assert asset_position_cards._font(24, bold=True) is not None
    bad_args = (24, True)
    with pytest.raises(TypeError, match="positional"):
        channel_performance_card._font(*bad_args)  # type: ignore[misc]
    with pytest.raises(TypeError, match="positional"):
        asset_position_cards._font(*bad_args)  # type: ignore[misc]


def test_watchlist_and_portfolio_pluralized_png_smoke() -> None:
    from types import SimpleNamespace

    prices = {"SBER_TQBR": {"last": 270.5, "change_pct": 0.45, "change_5m_pct": 0.05}}
    levels = {"SBER_TQBR": {"pdh": 272.0, "pdl": 268.0}}
    wl_png = render_watchlist_board_png(
        ["SBER"],
        moex_prices=prices,
        moex_levels=levels,
        updated_label="09:20 МСК",
    )
    assert wl_png.startswith(b"\x89PNG")
    assert len(wl_png) > 10_000

    pf_png = render_portfolio_radar_png(
        profile=SimpleNamespace(positions=(), watchlist=("SBER",), risk_rub=None),
        alerts=(),
        journal=(),
        moex_prices=prices,
        updated_label="09:20 МСК",
    )
    assert pf_png.startswith(b"\x89PNG")
    assert len(pf_png) > 10_000
