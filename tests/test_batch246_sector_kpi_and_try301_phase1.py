"""Batch 246 checks: /sectors KPI semantics and TRY301 Phase 1 zero lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import (
    _sector_kpi_label,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain.chart_models import (
    SectorBarItem,
    SectorPerformanceData,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_sector_kpi_label_all_regimes() -> None:
    assert _sector_kpi_label(0.5, is_best=True) == "Сектор-лидер"
    assert _sector_kpi_label(0.0, is_best=True) == "Без движения"
    assert _sector_kpi_label(-0.001, is_best=True) == "Без движения"
    assert _sector_kpi_label(-0.5, is_best=True) == "Устойчивее всех"

    assert _sector_kpi_label(0.5, is_best=False) == "Сдержанный рост"
    assert _sector_kpi_label(0.0, is_best=False) == "Без снижения"
    assert _sector_kpi_label(-0.001, is_best=False) == "Без снижения"
    assert _sector_kpi_label(-0.5, is_best=False) == "Под давлением"


def test_render_sector_bars_png_flat_and_green_markets() -> None:
    flat_market = SectorPerformanceData(
        bars=(
            SectorBarItem("IT и ритейл", 0.11, 7, 6, 15, "DATA", 0.69),
            SectorBarItem("Фьючерсы", 0.0, 0, 0, 5, "GDH7", 0.0),
        ),
        total_instruments=20,
        session_label="WEEKEND_CLOSED",
        updated_label="08:25 МСК",
    )
    green_market = SectorPerformanceData(
        bars=(
            SectorBarItem("Финансы", 1.25, 5, 0, 6, "SBER", 1.80),
            SectorBarItem("Нефтегаз", 0.42, 4, 1, 10, "LKOH", 0.90),
        ),
        total_instruments=16,
        session_label="MAIN",
        updated_label="12:00 МСК",
    )
    assert render_sector_bars_png(flat_market).startswith(b"\x89PNG")
    assert render_sector_bars_png(green_market).startswith(b"\x89PNG")


def test_try301_phase1_scope_has_zero_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=TRY301",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "src/tinvest_signal_engine/delivery_policy.py",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TRY301 findings:\n{result.stdout}\n{result.stderr}"
