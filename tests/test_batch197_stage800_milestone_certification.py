"""Batch 197 (Stage 800 Grand Milestone) — Wave-3/4 visual polish, NewsHub diversity, font caches & zero bare ruff."""

from __future__ import annotations

import ast
from datetime import datetime, timezone
import inspect
from io import BytesIO
from pathlib import Path
import shutil
import subprocess
import sys

from PIL import Image
import pytest

from tests.test_batch185_stage750_milestone_certification import _STAGE650_TO_700_RULES
from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    classify_news_item,
    reclassify_stored_cluster,
    select_diverse_top_news,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
import tinvest_signal_engine.services.visual_card_service as vcs


def _has_top_level_pil_import(path: Path) -> bool:
    """Return True if a module imports PIL at top level."""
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


def _count_bright_accent_pixels(img: Image.Image) -> int:
    """Count saturated green, red, blue, or amber accent pixels across an image."""
    px = img.load()
    count = 0
    for y in range(img.height):
        for x in range(img.width):
            r, g, b, _ = px[x, y]
            if max(r, g, b) - min(r, g, b) >= 45:
                count += 1
    return count


def test_stage800_wave3_and_wave4_visual_and_font_cache_upgrades_locked() -> None:
    """Lock @lru_cache font caching, lazy PIL imports & Wave-3 neutral empty renders."""
    assert callable(getattr(visual_cards._load_font, "cache_info", None))
    assert callable(getattr(channel_performance_card._font, "cache_info", None))
    assert callable(getattr(asset_position_cards._font, "cache_info", None))

    root = Path(__file__).resolve().parents[1]
    for rel in (
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "src/tinvest_signal_engine/adapters/channel_performance_card.py",
        "src/tinvest_signal_engine/adapters/asset_position_cards.py",
    ):
        assert not _has_top_level_pil_import(root / rel), f"Unexpected top-level PIL import in {rel}"

    vc_src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11

    for rendered in (
        visual_cards.render_metals_board_png([]),
        visual_cards.render_rating_leaderboard_png({}),
        visual_cards.render_futures_curves_overview_png([]),
        visual_cards.render_alerts_board_png([], moex_prices={}, moex_levels={}),
        visual_cards.render_notes_board_png([]),
        visual_cards.render_news_board_png([], pos_count=0, neu_count=0, neg_count=0),
    ):
        assert rendered.startswith(b"\x89PNG")
        img = Image.open(BytesIO(rendered)).convert("RGBA")
        assert img.width == 1080
        assert _count_bright_accent_pixels(img) == 0


def test_stage800_newshub_diversity_ceo_guards_and_reclassify_locked() -> None:
    """Lock NewsHub diversity, 4-CEO macro guards, official bonus reclassify & store API."""
    now = datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc)
    clusters = [
        NewsCluster("c1", "Набиуллина рассказала о ставке ЦБ", "", now, NewsEventCategory.CBR_RATE_FX, "POSITIVE", 94, (), ("Kommersant",)),
        NewsCluster("c2", "Набиуллина назвала условие снижения ключевой ставки", "", now, NewsEventCategory.CBR_RATE_FX, "POSITIVE", 94, (), ("VedomostiEco",)),
        NewsCluster("c3", "Фикс Прайс выплатит дивиденды", "", now, NewsEventCategory.DIVIDENDS, "POSITIVE", 80, ("FIXR",), ("Finam",)),
    ]
    ordered = select_diverse_top_news(clusters, limit=2, max_per_lead=1, max_per_category=1)
    assert len(ordered) == 3
    assert [c.cluster_id for c in ordered[:2]] == ["c1", "c3"]  # type: ignore[attr-defined]

    for macro_title, tkr in (
        ("Костин оценил инфляцию и ключевую ставку", "VTBR"),
        ("Греф прокомментировал рост ВВП России", "SBER"),
        ("Миллер заявил о стабильной ситуации в энергетике", "GAZP"),
        ("Сечин оценил риски мировых ставок ФРС", "ROSN"),
    ):
        assert tkr not in classify_news_item(title=macro_title, source="VedomostiEco").tickers

    for corp_title, tkr in (
        ("ВТБ увеличил чистую прибыль по МСФО", "VTBR"),
        ("Сбер выплатит дивиденды акционерам", "SBER"),
        ("Газпром опубликовал отчётность по МСФО", "GAZP"),
        ("Роснефть нарастила добычу нефти", "ROSN"),
    ):
        assert tkr in classify_news_item(title=corp_title, source="Interfax").tickers

    stale = NewsCluster(
        "st1",
        "Костин назвал факторы, помогающие российской экономике выдерживать санкции",
        "",
        now,
        NewsEventCategory.SANCTIONS_GEO,
        "POSITIVE",
        90,
        ("VTBR",),
        ("Kommersant", "VedomostiEco"),
    )
    rebuilt = reclassify_stored_cluster(stale)
    assert "VTBR" not in rebuilt.tickers
    base = classify_news_item(title=stale.title, source="Kommersant VedomostiEco", published_at=now)
    assert rebuilt.impact_score == min(100, base.impact_score + 10)
    assert callable(getattr(RedisNewsHubStore, "reclassify_buffer", None))


def test_stage800_platform_invariants_and_architecture() -> None:
    """Verify Telegram limits, card builder count, architecture gate & zero duplicate defs."""
    assert len(BOT_MENU_COMMANDS) == 75
    assert len(MOEX_QUIZ_BANK) == 80
    assert len(format_help_command_html("ost_ap_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850

    zero_arg_builders = [
        name
        for name, fn in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and all(p.default is not inspect.Parameter.empty for p in inspect.signature(fn).parameters.values())
    ]
    assert len(zero_arg_builders) >= 40

    root = Path(__file__).resolve().parents[1]
    arch = subprocess.run(
        [sys.executable, str(root / "scripts/check_architecture.py")],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, f"{arch.stdout}\n{arch.stderr}"

    dups: list[tuple[str, str, int, int]] = []
    for base in ("src/tinvest_signal_engine", "scripts"):
        for p in sorted((root / base).rglob("*.py")):
            if "proto_gen" in p.parts:
                continue
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            seen: dict[str, int] = {}
            for node in tree.body:
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    if node.name in seen:
                        dups.append((str(p), node.name, seen[node.name], node.lineno))
                    seen[node.name] = node.lineno
    assert not dups, f"Duplicate top-level definitions found: {dups}"


def test_stage800_bare_repo_wide_ruff_and_consolidated_rules_clean() -> None:
    """Confirm bare repo-wide ruff check and 65 consolidated rules both exit 0."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    bare_res = subprocess.run(
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bare_res.returncode == 0, bare_res.stdout + bare_res.stderr

    selected_res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_STAGE650_TO_700_RULES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert selected_res.returncode == 0, selected_res.stdout + selected_res.stderr
