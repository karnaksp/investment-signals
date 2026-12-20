"""Batch 210 (Stage 850 Grand Milestone) — 6-family Ruff lock, headline & visual parity, platform invariants."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

import tinvest_signal_engine.services.visual_card_service as vcs
from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.domain.chart_models import (
    HeatmapTile,
    SectorBarItem,
    SectorHeatmapData,
    SectorPerformanceData,
)
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)


def _has_top_level_pil_import(path: Path) -> bool:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.Import) and any(
            alias.name == "PIL" or alias.name.startswith("PIL.") for alias in node.names
        ):
            return True
        if isinstance(node, ast.ImportFrom) and node.module and (
            node.module == "PIL" or node.module.startswith("PIL.")
        ):
            return True
    return False


def test_stage850_modern_six_family_ruff_and_bare_repo_lock() -> None:
    """Lock bare repo-wide Ruff, 6 modern families, and ISC/LOG/DTZ/ASYNC in src/ to 0."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent

    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            "--select=PERF,RUF007,C4,FURB,B905,SIM",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=ISC,LOG,DTZ,ASYNC",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
    )
    for cmd in checks:
        proc = subprocess.run(cmd, cwd=repo_root, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Ruff check failed ({cmd}):\n{proc.stdout}\n{proc.stderr}"


def test_stage850_visual_and_headline_upgrades_locked() -> None:
    """Lock agency-tail guard, /heatmap updated_label default, and /sectors 1080x680 geometry."""
    assert clean_news_headline("ЦБ сохранил ставку // Интерфакс") == "ЦБ сохранил ставку"
    assert (
        clean_news_headline("Срочно // ЦБ РФ сохранил ключевую ставку")
        == "ЦБ РФ сохранил ключевую ставку"
    )

    tile = HeatmapTile("SBER", "Финансы", 250.0, 1.0)
    hm = SectorHeatmapData(
        sectors=(("Финансы", (tile,)),),
        total_instruments=1,
        advancing=1,
        declining=0,
        top_gainers=(tile,),
        top_losers=(tile,),
        session_label="MOEX",
    )
    assert hm.updated_label == ""
    hm_img = Image.open(BytesIO(visual_cards.render_moex_heatmap_png(hm))).convert("RGB")
    assert hm_img.width == 1080

    sec = SectorPerformanceData(
        bars=(SectorBarItem("Финансы", -1.0, 0, 1, 1, "SBER", -1.0),),
        total_instruments=1,
        session_label="MOEX",
        updated_label="06:00 МСК",
    )
    sec_img = Image.open(BytesIO(visual_cards.render_sector_bars_png(sec))).convert("RGB")
    assert sec_img.size == (1080, 680)


def test_stage850_platform_invariants_and_clean_architecture() -> None:
    """Verify Telegram limits, font caches, lazy PIL, builder count & Clean Architecture gate."""
    assert len(BOT_MENU_COMMANDS) == 75
    assert len(MOEX_QUIZ_BANK) == 80
    assert len(format_help_command_html("ost_ap_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850

    assert callable(getattr(visual_cards._load_font, "cache_info", None))
    assert callable(getattr(channel_performance_card._font, "cache_info", None))
    assert callable(getattr(asset_position_cards._font, "cache_info", None))

    root = Path(__file__).resolve().parents[1]
    for rel in (
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "src/tinvest_signal_engine/adapters/channel_performance_card.py",
        "src/tinvest_signal_engine/adapters/asset_position_cards.py",
    ):
        assert not _has_top_level_pil_import(root / rel), f"Top-level PIL import in {rel}"

    vc_src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11

    zero_arg_builders = [
        name
        for name, fn in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and all(p.default is not inspect.Parameter.empty for p in inspect.signature(fn).parameters.values())
    ]
    assert len(zero_arg_builders) >= 40

    arch = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, f"Architecture gate failed:\n{arch.stdout}\n{arch.stderr}"


def test_stage850_no_top_level_duplicate_defs_in_core_modules() -> None:
    """AST guard ensuring zero duplicate top-level symbols in core modules."""
    root = Path(__file__).resolve().parents[1]
    for rel in (
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "src/tinvest_signal_engine/services/visual_card_service.py",
        "src/tinvest_signal_engine/domain/news_intelligence.py",
        "src/tinvest_signal_engine/domain/chart_models.py",
        "src/tinvest_signal_engine/services/api.py",
        "src/tinvest_signal_engine/detector_core.py",
    ):
        tree = ast.parse((root / rel).read_text(encoding="utf-8"), filename=rel)
        seen: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                assert node.name not in seen, f"Duplicate top-level symbol {node.name} in {rel}"
                seen.add(node.name)
