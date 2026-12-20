"""Batch 273 tests: inner-layer TRY004=0 lock and /check PDH/PDL & position formatting."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.domain.futures_curve import CurveSettings
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import (
    _fmt_level_price,
    _ru_positions_word,
    evaluate_pretrade_checklist,
)

_ROOT = Path(__file__).resolve().parents[1]


def test_inner_layers_zero_try004_lock() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=TRY004",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_futures_curve_config_non_int_raises_type_error() -> None:
    with pytest.raises(TypeError, match="must be an integer"):
        CurveSettings(baseline_points=2.5)  # type: ignore[arg-type]


def test_fmt_level_price_and_positions_pluralization() -> None:
    assert _fmt_level_price(3748.9) == "3 748.90"
    assert _fmt_level_price(271.13) == "271.13"
    assert _fmt_level_price(85040.0) == "85 040.00"
    assert _fmt_level_price(0.0625) == "0.0625"

    assert _ru_positions_word(1) == "позиция"
    assert _ru_positions_word(2) == "позиции"
    assert _ru_positions_word(5) == "позиций"
    assert _ru_positions_word(11) == "позиций"
    assert _ru_positions_word(21) == "позиция"
    assert _ru_positions_word(22) == "позиции"


def test_pretrade_checklist_formats_pdh_and_sector_positions() -> None:
    clock = compute_moex_session_clock(datetime(2026, 12, 20, 8, 0, tzinfo=UTC))
    res = evaluate_pretrade_checklist(
        ticker="GDH7",
        side="long",
        last_price=3747.10,
        pdh=3748.9,
        pdl=3690.0,
        clock=clock,
        risk_rub=10000.0,
        open_positions=(
            SimpleNamespace(ticker="SIH7", side="long"),
            SimpleNamespace(ticker="CRH7", side="long"),
        ),
        sector="Фьючерсы",
        anti_tilt_warning=None,
        recent_news=(),
    )
    assert res.gates[3].detail == "Уже 2 позиции в секторе «Фьючерсы»"
    assert "3 748.90" in res.gates[4].detail
