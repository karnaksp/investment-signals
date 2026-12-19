"""Batch 148 (Stage 600 Milestone) — Platform Certification, /paper & /journal empty-state polish, and 376/369 Ruff Guards."""

from __future__ import annotations

import ast
import inspect
from io import BytesIO
from pathlib import Path
import shutil
import subprocess
import sys

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_BG,
    _GREEN_DARK,
    _RED_BG,
    render_paper_portfolio_png,
    render_trade_journal_png,
)
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.paper_trading import PaperAccount
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
import tinvest_signal_engine.services.visual_card_service as vcs

from tests.test_batch135_stage550_milestone_certification import _RUFF_365_RULES
from tests.test_batch137_ru_kpi_labels_and_tests_ruff360 import _RUFF_360_TESTS_RULES

_SRC_RUFF_376_RULES = (
    f"{_RUFF_365_RULES},RUF059,RET507,C420,Q003,RUF046,PTH101,PTH113,PTH123,Q000,Q004,PT018"
)
_TESTS_RUFF_369_RULES = (
    f"{_RUFF_360_TESTS_RULES},RUF059,RET507,C420,Q003,RUF046,SIM105,RUF007,UP037,FURB162"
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


def test_stage600_paper_top_pill_and_journal_empty_state_visuals() -> None:
    paper_png = render_paper_portfolio_png(
        PaperAccount(user_id="1", user_name="Демо"),
        moex_prices={},
        updated_label="03:00 МСК",
    )
    assert paper_png.startswith(b"\x89PNG")
    assert len(paper_png) > 5000
    p_img = Image.open(BytesIO(paper_png)).convert("RGB")
    top_pill = [p_img.getpixel((x, y)) for x in range(930, 1038) for y in range(34, 64)]
    assert _GREEN_BG[:3] not in top_pill
    assert _GREEN_DARK not in top_pill
    assert _RED_BG[:3] not in top_pill

    journal_png = render_trade_journal_png([], days=30, updated_label="03:00 МСК")
    assert journal_png.startswith(b"\x89PNG")
    assert len(journal_png) > 5000
    j_img = Image.open(BytesIO(journal_png)).convert("RGB")
    empty_strip = [j_img.getpixel((x, y)) for x in range(140, 940) for y in range(605, 632)]
    text_pixels = sum(1 for r, g, b in empty_strip if r < 140 and g < 150 and b < 170)
    assert text_pixels > 150


def test_stage600_platform_invariants() -> None:
    menu = dict(BOT_MENU_COMMANDS)
    assert len(BOT_MENU_COMMANDS) == 75
    assert "кэри" in menu["curve"]
    assert "80 вопросов" in menu["quiz"]
    assert len(MOEX_QUIZ_BANK) == 80
    assert len(format_help_command_html("ost_ap_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850

    zero_arg_builders = [
        name
        for name, fn in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and all(
            p.default is not inspect.Parameter.empty
            for p in inspect.signature(fn).parameters.values()
        )
    ]
    assert len(zero_arg_builders) >= 40

    root = Path(__file__).resolve().parents[1]
    assert not _has_top_level_pil_import(
        root / "src/tinvest_signal_engine/adapters/visual_cards.py"
    )
    assert not _has_top_level_pil_import(
        root / "src/tinvest_signal_engine/adapters/channel_performance_card.py"
    )

    arch = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, arch.stdout + arch.stderr

    dups: list[tuple[str, str, int, int]] = []
    for p in sorted((root / "src").rglob("*.py")):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        seen: dict[str, int] = {}
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name in seen:
                    dups.append((str(p), node.name, seen[node.name], node.lineno))
                seen[node.name] = node.lineno
    assert not dups, f"Duplicate top-level defs: {dups}"


def test_stage600_unified_ruff_376_src_and_369_tests() -> None:
    src_rules = _SRC_RUFF_376_RULES.split(",")
    tests_rules = _TESTS_RUFF_369_RULES.split(",")
    assert len(src_rules) == 376
    assert len(set(src_rules)) == 376
    assert len(tests_rules) == 369
    assert len(set(tests_rules)) == 369

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_SRC_RUFF_376_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff 376 failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_TESTS_RUFF_369_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"ruff 369 failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
