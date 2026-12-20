"""Batch 173 (Stage 700 Grand Milestone) — Visual/domain upgrades, platform invariants & 723/711 Ruff guard."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from tinvest_signal_engine.adapters.visual_cards import render_kelly_card_png
from tinvest_signal_engine.domain.chart_models import resolve_ticker_industry_ru
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.news_intelligence import classify_news_item
from tinvest_signal_engine.domain.personal_digest import AlertDistanceItem
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
import tinvest_signal_engine.services.visual_card_service as vcs

from tests.test_batch171_newshub_v9_and_ruff720_milestone import _NEW_62_RULES
from tests.test_batch172_pulse_clamp_nkhp_and_ruff723 import _NEW_3_RULES

_STAGE650_TO_700_RULES = f"{_NEW_62_RULES},{_NEW_3_RULES}"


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


def test_stage700_visual_and_domain_upgrades_locked() -> None:
    root = Path(__file__).resolve().parents[1]
    vc_src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 10
    assert "Payoff ratio" not in inspect.getsource(render_kelly_card_png)

    be = compute_kelly(win_rate_pct=50.0, avg_win_pct=1.0, avg_loss_pct=1.0)
    assert be is not None
    assert "безубыток" in be.verdict_ru

    assert resolve_ticker_industry_ru("NKHP") == "Агро и логистика"
    assert resolve_ticker_industry_ru("SMLT") == "Девелопмент"

    slip = classify_news_item(title="Рынок в субботу не удержался в плюсе", summary="MOEX")
    assert slip.sentiment == "NEGATIVE"
    nkhp = classify_news_item(title="СД НКХП удовлетворил требование акционера Деметра-Холдинг")
    assert "NKHP" in nkhp.tickers

    field = AlertDistanceItem.__dataclass_fields__["triggered"]
    assert field.default is False


def test_stage700_platform_invariants_and_architecture() -> None:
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
    assert not _has_top_level_pil_import(root / "src/tinvest_signal_engine/adapters/visual_cards.py")
    assert not _has_top_level_pil_import(root / "src/tinvest_signal_engine/adapters/channel_performance_card.py")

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


def test_stage700_ruff_723_src_and_711_tests_consolidation() -> None:
    rules = _STAGE650_TO_700_RULES.split(",")
    assert len(rules) == 65
    assert len(set(rules)) == 65

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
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
    assert res.returncode == 0, res.stdout + res.stderr
