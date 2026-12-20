"""Batch 255 tests: /curves symlog bar scaling and ARG=0 lock for src/ and scripts/."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.news_provider import NullNewsProvider
from tinvest_signal_engine.adapters.visual_cards import (
    _curve_overview_bar_frac,
    render_futures_curves_overview_png,
)
from tinvest_signal_engine.services.market_pulse import NullMoexStatsAdapter


def test_curve_overview_bar_frac_zero_and_tiny() -> None:
    assert _curve_overview_bar_frac(0.0, 45.0) == 0.0
    assert _curve_overview_bar_frac(0.04, 45.0) == 0.0
    assert _curve_overview_bar_frac(-0.04, 45.0) == 0.0


def test_curve_overview_bar_frac_monotonic_and_sign_symmetric() -> None:
    sample = (1.0, 6.8, 8.0, 16.0, 30.0, 45.0)
    fracs = [_curve_overview_bar_frac(v, 197.2) for v in sample]
    assert fracs == sorted(fracs)
    assert len(set(fracs)) == len(fracs)
    for v in sample:
        assert _curve_overview_bar_frac(-v, 197.2) == pytest.approx(
            _curve_overview_bar_frac(v, 197.2)
        )


def test_curve_overview_bar_frac_outlier_preserves_visibility() -> None:
    assert _curve_overview_bar_frac(6.8, 197.2) >= 0.28
    assert _curve_overview_bar_frac(8.0, 197.2) >= 0.32
    assert _curve_overview_bar_frac(45.0, 197.2) == pytest.approx(1.0)
    assert _curve_overview_bar_frac(-197.2, 197.2) == pytest.approx(1.0)
    assert _curve_overview_bar_frac(10.0, 10.0) == pytest.approx(1.0)


def test_render_futures_curves_overview_png_with_seasonal_outlier() -> None:
    curves = [
        SimpleNamespace(
            root="SI",
            title_ru="Доллар / рубль",
            points=(SimpleNamespace(contract="SiH7"), SimpleNamespace(contract="SiM7")),
            structure_label_ru="Контанго",
            implied_annual_carry_pct=6.8,
            total_curve_pct=1.7,
        ),
        SimpleNamespace(
            root="GD",
            title_ru="Золото",
            points=(SimpleNamespace(contract="GDH7"), SimpleNamespace(contract="GDM7")),
            structure_label_ru="Контанго",
            implied_annual_carry_pct=8.0,
            total_curve_pct=2.0,
        ),
        SimpleNamespace(
            root="NG",
            title_ru="Природный газ",
            points=(SimpleNamespace(contract="NGF7"), SimpleNamespace(contract="NGG7")),
            structure_label_ru="Бэквордация",
            implied_annual_carry_pct=-197.2,
            total_curve_pct=-16.4,
        ),
    ]
    png = render_futures_curves_overview_png(curves, updated_label="09:00 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000


def test_protocol_keyword_compatibility_after_arg002_cleanup() -> None:
    assert (
        NullNewsProvider().get_recent_news(
            "SBER", max_age_hours=4, limit=5, payload={}
        )
        == ()
    )
    assert NullMoexStatsAdapter().fetch_stats(at=datetime.now(UTC)) == {}


def test_ruff_zero_arg_in_src_and_scripts() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=ARG",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
