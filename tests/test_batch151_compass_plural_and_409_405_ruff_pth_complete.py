"""Batch 151 regression tests: /market pluralization and 100% PTH cleanliness (409-src / 405-tests ruff milestone)."""

from __future__ import annotations

from datetime import datetime, timezone
import inspect
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.visual_cards import render_market_compass_png
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    MoexSessionPhase,
)

_PTH_31_RULES = (
    "PTH100,PTH102,PTH103,PTH104,PTH106,PTH107,PTH108,PTH109,PTH110,PTH111,PTH112,"
    "PTH114,PTH115,PTH116,PTH117,PTH118,PTH119,PTH120,PTH121,PTH122,PTH124,"
    "PTH201,PTH202,PTH203,PTH204,PTH205,PTH206,PTH207,PTH208,PTH210,PTH211"
)


def test_market_compass_pluralizes_quote_count_cleanly() -> None:
    snap = SimpleNamespace(
        session_phase=MoexSessionPhase.CLOSED,
        equity_regime=EquityRegime.THIN_SESSION,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=-1.0,
        rub_change_pct=0.0,
        breadth_advancing_ratio=0.17,
        trading_guidance_ru="Спокойная сессия",
        calendar_events=(),
        captured_at=datetime(2026, 12, 20, 0, 5, tzinfo=timezone.utc),
    )
    quotes = tuple(
        SimpleNamespace(symbol=f"Q{i}", label_ru=f"Индикатор {i}", price=100.0 + i, change_pct=0.25)
        for i in range(5)
    )
    for n in (1, 2, 5):
        png = render_market_compass_png(snap, global_quotes=quotes[:n], updated_label="03:05 МСК")
        assert png.startswith(b"\x89PNG")
        assert len(png) > 5000

    src = inspect.getsource(render_market_compass_png)
    assert "_ru_plural(len(quotes), 'ориентир', 'ориентира', 'ориентиров')" in src
    assert 'f"{len(quotes)} ориентиров"' not in src


def test_ruff_409_src_and_405_tests_pth_complete_guard() -> None:
    rules = _PTH_31_RULES.split(",")
    assert len(rules) == 31
    assert len(set(rules)) == 31

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_PTH_31_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"PTH failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_PTH_31_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"PTH failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
