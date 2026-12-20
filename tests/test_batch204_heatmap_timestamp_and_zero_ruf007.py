"""Batch 204 (Stages 825-828): /heatmap HH:MM MSK timestamp parity and zero RUF007 repo-wide."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_moex_heatmap_png
from tinvest_signal_engine.domain.chart_models import HeatmapTile, SectorHeatmapData
from tinvest_signal_engine.domain.trading_phases import (
    TradingPhase,
    TradingPhaseSchedule,
    TradingPhaseWindow,
)
from tinvest_signal_engine.services import visual_card_service as vcs


def test_100pct_own_repo_has_zero_ruff_ruf007_warnings() -> None:
    """Permanent guard locking src/tinvest_signal_engine, scripts/, and tests/ to 0 RUF007 warnings."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=RUF007",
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
    assert proc.returncode == 0, f"Ruff RUF007 warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_heatmap_updated_label_renders_on_png_and_defaults_safely() -> None:
    """SectorHeatmapData defaults updated_label to '' and renders HH:MM MSK in subtitle strip."""
    tile = HeatmapTile("SBER", "Финансы", 250.0, 1.25)
    base = SectorHeatmapData(
        sectors=(("Финансы", (tile,)),),
        total_instruments=1,
        advancing=1,
        declining=0,
        top_gainers=(tile,),
        top_losers=(tile,),
        session_label="MOEX",
    )
    assert base.updated_label == ""
    with_ts = SectorHeatmapData(
        sectors=(("Финансы", (tile,)),),
        total_instruments=1,
        advancing=1,
        declining=0,
        top_gainers=(tile,),
        top_losers=(tile,),
        session_label="MOEX",
        updated_label="06:06 МСК",
    )
    img_a = Image.open(BytesIO(render_moex_heatmap_png(base))).convert("RGB")
    img_b = Image.open(BytesIO(render_moex_heatmap_png(with_ts))).convert("RGB")
    assert img_a.size == img_b.size
    diff = sum(
        1
        for y in range(84, 113)
        for x in range(40, 1040)
        if img_a.getpixel((x, y)) != img_b.getpixel((x, y))
    )
    assert diff > 100, f"Expected subtitle strip pixels to change with updated_label, diff={diff}"


def test_build_heatmap_card_attaches_msk_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """build_heatmap_card forwards an HH:MM MSK updated_label to build_sector_heatmap."""
    captured: dict[str, object] = {}

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return None

    def _fake_hm(_prices, *, session_label="MOEX", updated_label=""):
        captured["updated_label"] = updated_label
        tile = HeatmapTile("SBER", "Финансы", 250.0, 0.5)
        return SectorHeatmapData(
            sectors=(("Финансы", (tile,)),),
            total_instruments=1,
            advancing=1,
            declining=0,
            top_gainers=(tile,),
            top_losers=(tile,),
            session_label=session_label,
            updated_label=updated_label,
        )

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "RedisMarketRegimeStore", _FakeRegimeStore)
    monkeypatch.setattr(vcs, "_load_dict", lambda _rc, _k: {"SBER_TQBR": {"last": 250.0, "change_pct": 0.5}})
    monkeypatch.setattr(vcs, "build_sector_heatmap", _fake_hm)

    res = vcs.build_heatmap_card()
    assert res is not None
    assert str(captured["updated_label"]).endswith("МСК")


def test_pairwise_refactored_trading_phases_smoke() -> None:
    """TradingPhaseSchedule overlap guard preserves exact behavior after itertools.pairwise."""
    ok = TradingPhaseSchedule(
        version="test-v1",
        timezone_name="Europe/Moscow",
        windows=(
            TradingPhaseWindow(TradingPhase.MAIN_OPENING, 600, 629, signal_eligible=True),
            TradingPhaseWindow(TradingPhase.MAIN_CONTINUOUS, 630, 1100, signal_eligible=True),
        ),
    )
    assert len(ok.windows) == 2

    with pytest.raises(ValueError, match="must not overlap"):
        TradingPhaseSchedule(
            version="test-bad",
            timezone_name="Europe/Moscow",
            windows=(
                TradingPhaseWindow(TradingPhase.MAIN_OPENING, 600, 630, signal_eligible=True),
                TradingPhaseWindow(TradingPhase.MAIN_CONTINUOUS, 630, 1100, signal_eligible=True),
            ),
        )
