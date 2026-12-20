"""Batch 241 checks: commodity curve carry/title polish and TC=0 lock on domain/ + application/."""

from __future__ import annotations

import shutil
import subprocess
from datetime import date
from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import render_futures_curve_png
from tinvest_signal_engine.domain.futures_curve_view import (
    FuturesCurveData,
    FuturesCurvePoint,
    format_curve_carry_kpi_ru,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_format_curve_carry_kpi_ru_cbr_vs_commodity() -> None:
    for root in ("SI", "CR", "MX", "GL"):
        label, sub = format_curve_carry_kpi_ru(root, 6.8, key_rate_pct=14.0)
        assert label == "Вменённая ставка кэри"
        assert "к КС ЦБ 14.0%" in sub

    for root in ("NG", "BM", "GD", "NA"):
        label, sub = format_curve_carry_kpi_ru(
            root,
            -142.3,
            interpretation_ru="Ближний контракт дороже (дефицит/сезон)",
            key_rate_pct=14.0,
        )
        assert label == "Годовой наклон кривой"
        assert sub == "Ближний контракт дороже (дефицит/сезон)"
        assert "КС ЦБ" not in sub

        fallback_label, fallback_sub = format_curve_carry_kpi_ru(root, 12.0, interpretation_ru="")
        assert fallback_label == "Годовой наклон кривой"
        assert fallback_sub == "Товарная / валютная кривая"


def test_render_futures_curve_png_commodity_and_fx() -> None:
    ng_curve = FuturesCurveData(
        root="NG",
        title_ru="Природный газ (NG)",
        points=(
            FuturesCurvePoint("NGZ6", date(2026, 12, 28), "дек 26", 3.571, 8, None),
            FuturesCurvePoint("NGF7", date(2027, 1, 28), "янв 27", 3.139, 39, -12.08),
            FuturesCurvePoint("NGG7", date(2027, 2, 28), "фев 27", 2.376, 70, -24.34),
        ),
        front_to_next_pct=-12.08,
        total_curve_pct=-33.48,
        implied_annual_carry_pct=-142.3,
        structure_label_ru="Бэквордация",
        interpretation_ru="Ближний контракт дороже (дефицит/сезон)",
        session_label="WEEKEND_CLOSED",
        updated_label="08:08 МСК",
    )
    si_curve = FuturesCurveData(
        root="SI",
        title_ru="USD/RUB (Si)",
        points=(
            FuturesCurvePoint("SIH7", date(2027, 3, 18), "мар 27", 85032.0, 88, None),
            FuturesCurvePoint("SIM7", date(2027, 6, 17), "июн 27", 86478.0, 179, 1.70),
            FuturesCurvePoint("SIU7", date(2027, 9, 16), "сен 27", 88032.0, 270, 1.80),
        ),
        front_to_next_pct=1.70,
        total_curve_pct=3.53,
        implied_annual_carry_pct=6.8,
        structure_label_ru="Контанго",
        interpretation_ru="В дальние сроки заложена ставка кэри",
        session_label="WEEKEND_CLOSED",
        updated_label="08:08 МСК",
    )
    assert render_futures_curve_png(ng_curve).startswith(b"\x89PNG")
    assert render_futures_curve_png(si_curve).startswith(b"\x89PNG")


def test_domain_application_tests_scripts_have_zero_tc_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=TC",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "tests",
            "scripts",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC findings:\n{result.stdout}\n{result.stderr}"
