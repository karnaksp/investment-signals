"""Batch 203 (Stages 821-824): /sectors visual polish and 100% own-repo zero PERF warnings."""

from __future__ import annotations

import ast
import shutil
import subprocess
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_sector_bars_png
from tinvest_signal_engine.domain.chart_models import (
    SectorBarItem,
    SectorPerformanceData,
)
from tinvest_signal_engine.services import visual_card_service as vcs

_MODIFIED_SCRIPTS = (
    "scripts/research_audit_90_feature_coverage.py",
    "scripts/research_cache_tinvest_candles.py",
    "scripts/research_confidence_band_audit.py",
    "scripts/research_holdout_readiness.py",
    "scripts/research_liquidity_collection_live_status.py",
    "scripts/research_mine_directional_states.py",
    "scripts/research_mine_honest_market_states.py",
    "scripts/research_mine_price_patterns.py",
    "scripts/research_mine_selective_rules.py",
    "scripts/research_morning_retracement.py",
    "scripts/research_orderbook_signal_coverage.py",
    "scripts/research_price_prediction_lib.py",
    "scripts/research_train_price_models.py",
    "scripts/study_tinvest_directional_hypothesis.py",
    "scripts/validate_scientific_hypothesis_replay_contract.py",
)


def test_100pct_own_repo_has_zero_ruff_perf_warnings() -> None:
    """Permanent guard locking src/tinvest_signal_engine, scripts/, and tests/ to 0 PERF warnings."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=PERF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff PERF warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_render_sector_bars_png_expanded_680_canvas_and_clean_row_spacing() -> None:
    """6-row /sectors card renders at 1080x680 with clean white horizontal breathing bands."""
    data = SectorPerformanceData(
        bars=(
            SectorBarItem("Фьючерсы", -0.37, 7, 9, 16, "NGZ6", -8.49),
            SectorBarItem("Нефтегаз", -1.09, 4, 6, 10, "NVTK", -6.18),
            SectorBarItem("IT и ритейл", -3.11, 3, 12, 15, "WUSH", -14.72),
            SectorBarItem("Финансы", -3.34, 0, 6, 6, "VTBR", -5.31),
            SectorBarItem("Металлы", -5.58, 0, 10, 10, "ALRS", -8.55),
            SectorBarItem("Энергетика и пром.", -6.25, 0, 12, 12, "EUTR", -21.21),
        ),
        total_instruments=69,
        session_label="Биржа закрыта",
        updated_label="06:03 МСК",
    )
    png = render_sector_bars_png(data)
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 680)

    # Between each pair of adjacent rows inside the left label column (x in 68..250),
    # there must be at least 1 pure-white horizontal breathing row.
    cy0, cy1 = 128, 516
    row_h = (cy1 - cy0 - 52) / 6
    for i in range(5):
        mid_y = int(cy0 + 26 + (i + 1) * row_h)
        found_white = any(
            all(img.getpixel((x, y)) == (255, 255, 255) for x in range(68, 250))
            for y in range(mid_y - 6, mid_y + 7)
        )
        assert found_white, f"No white breathing row found near y={mid_y} between sector rows {i} and {i + 1}"


def test_build_sector_bars_card_caption_uses_resilient_label_when_all_red(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All-red market uses 'Устойчивее:' caption prefix; mixed/green market keeps 'Лидер:'."""
    all_red = {
        "SBER_TQBR": {"last": 250.0, "change_pct": -1.5},
        "LKOH_TQBR": {"last": 5300.0, "change_pct": -0.4},
    }
    mixed = {
        "SBER_TQBR": {"last": 250.0, "change_pct": 1.2},
        "LKOH_TQBR": {"last": 5300.0, "change_pct": -0.4},
    }

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return None

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "RedisMarketRegimeStore", _FakeRegimeStore)

    monkeypatch.setattr(vcs, "_load_dict", lambda _rc, _k: all_red)
    res_red = vcs.build_sector_bars_card()
    assert res_red is not None
    assert "Устойчивее:" in res_red[1]
    assert "Лидер:" not in res_red[1]

    monkeypatch.setattr(vcs, "_load_dict", lambda _rc, _k: mixed)
    res_mix = vcs.build_sector_bars_card()
    assert res_mix is not None
    assert "Лидер:" in res_mix[1]


def test_refactored_scripts_syntax_and_no_duplicate_defs() -> None:
    """All 15 refactored scripts parse cleanly and define no duplicate top-level symbols."""
    repo_root = Path(__file__).resolve().parent.parent
    for rel in _MODIFIED_SCRIPTS:
        tree = ast.parse((repo_root / rel).read_text(encoding="utf-8"), filename=rel)
        seen: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                assert node.name not in seen, f"Duplicate top-level symbol {node.name} in {rel}"
                seen.add(node.name)
