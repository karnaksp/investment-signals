"""Batch 116 tests: holiday-accurate /pulse weekday suffix & 28-rule ruff zero-warning guard."""

from __future__ import annotations

import shutil
import subprocess

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _pulse_basis_short_sfx,
    render_market_pulse_png,
)
from tinvest_signal_engine.domain.chart_models import MarketPulseCardData

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _make_pulse(*, is_weekend: bool, note: str = "") -> MarketPulseCardData:
    return MarketPulseCardData(
        score=38,
        mood_label="Осторожность",
        persona_title="Рынок закрыт",
        session_label="Биржа закрыта",
        updated_label="12:00 МСК",
        imoex_change_pct=-0.45,
        rub_change_pct=0.10,
        breadth_pct=41.0,
        brent_change_pct=0.80,
        gold_change_pct=-0.20,
        news_positive=4,
        news_negative=5,
        top_headline="Заголовок",
        discipline_tip="Дисциплина",
        is_weekend_basis=is_weekend,
        data_basis_note=note,
    )


@pytest.mark.parametrize(
    ("is_weekend", "note", "expected"),
    [
        (False, "", ""),
        (False, "По итогам четверга, 31 дек", ""),
        (True, "По итогам пятницы, 18 дек · мировые рынки и FORTS закрыты", " (пт)"),
        (True, "По итогам четверга, 31 дек · мировые рынки и FORTS закрыты", " (чт)"),
        (True, "По итогам среды, 6 янв · мировые рынки и FORTS закрыты", " (ср)"),
        (True, "", " (пт)"),
    ],
)
def test_pulse_basis_short_sfx(*, is_weekend: bool, note: str, expected: str) -> None:
    assert _pulse_basis_short_sfx(_make_pulse(is_weekend=is_weekend, note=note)) == expected


def test_render_market_pulse_png_holiday_basis_valid() -> None:
    pulse = _make_pulse(
        is_weekend=True,
        note="По итогам четверга, 31 дек · мировые рынки и FORTS закрыты",
    )
    assert render_market_pulse_png(pulse).startswith(_PNG_MAGIC)


def test_zero_ruff_28_rule_guard_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select",
            "F401,F402,F541,F601,F602,F632,F633,F811,F821,F822,F823,F841,B006,B007,B009,B010,B015,B018,B023,B026,B029,B030,B033,E711,E712,E721,E722,PLE",
            "src/tinvest_signal_engine",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 28-rule check failed:\n{res.stdout}\n{res.stderr}"
