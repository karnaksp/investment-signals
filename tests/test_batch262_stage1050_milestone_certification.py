"""Batch 262 (Stage 1,050 Grand Milestone) — 60-selector Ruff, security, parity & platform certification."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.domain.chart_models import build_breadth_summary_data
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
from tinvest_signal_engine.services import shadow_evaluator as se
from tinvest_signal_engine.services import visual_card_service as vcs

_ROOT = Path(__file__).resolve().parents[1]
_ERA1000_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY301,TRY400,TRY401,"
    "PT,RUF,UP,PL,PTH,TC,I,D104,D2,D3,D4,COM818,COM819,ARG"
)
_ERA1000_IGNORE = (
    "N818,RUF001,RUF002,RUF003,RUF100,"
    "PLC0415,PLR0911,PLR0912,PLR0913,PLR0915,PLR2004,D203,D213"
)


def _has_top_level_pil_import(path: Path) -> bool:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.Import) and any(
            alias.name == "PIL" or alias.name.startswith("PIL.") for alias in node.names
        ):
            return True
        if (
            isinstance(node, ast.ImportFrom)
            and node.module
            and (node.module == "PIL" or node.module.startswith("PIL."))
        ):
            return True
    return False


def test_stage1050_master_60selector_security_and_hygiene_locks() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            f"--select={_ERA1000_SELECT}",
            f"--ignore={_ERA1000_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=S",
            "--ignore=S104,S105,S311,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
        [
            ruff_bin,
            "check",
            "--select=S310",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=S",
            "--ignore=S101,S104,S105,S106,S108,S110,S311,S603,S607,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=SLF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
        [
            ruff_bin,
            "check",
            "--select=D100",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
        [
            ruff_bin,
            "check",
            "--select=INP",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        [
            ruff_bin,
            "check",
            "--select=T201",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "src/tinvest_signal_engine/adapters",
        ],
    )
    for cmd in checks:
        proc = subprocess.run(cmd, cwd=_ROOT, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Ruff check failed ({cmd}):\n{proc.stdout}\n{proc.stderr}"


def test_stage1050_stage1001_to_1048_product_and_visual_upgrades_locked() -> None:
    assert visual_cards._split_session_status_card("Закрыта до понедельника") == (
        "Закрыта",
        "до понедельника",
    )
    assert visual_cards._curve_overview_bar_frac(6.8, 197.2) >= 0.28
    assert visual_cards._curve_overview_bar_frac(-197.2, 197.2) == pytest.approx(1.0)

    fx_rows = visual_cards._fx_contour_anchor_rows(
        SimpleNamespace(
            si_contract="SIH7",
            si_usdrub=85.0,
            cross_usdrub_via_cny=None,
            global_usdcny=None,
            spread_si_vs_cny_pct=None,
            gl_contract="GLH7",
            gold_implied_usdrub=None,
            spread_gold_vs_si_pct=None,
        )
    )
    assert len(fx_rows) == 3
    assert fx_rows[0][2] == 85.0
    assert fx_rows[1][2] is None
    assert fx_rows[2][2] is None

    merged = se._backfill_missing_prices_from_levels(
        {"SIH7_SPBFUT": {"last": 85040.0, "change_pct": 0.2, "change_5m_pct": 0.05}},
        {
            "CRH7_SPBFUT": {"last": 12.65, "prev_close": 12.6, "pdh": 12.7, "pdl": 12.5},
            "CRZ5_SPBFUT": {"last": 13.0, "prev_close": 12.9, "pdh": 13.1, "pdl": 12.8},
        },
        today=date(2026, 12, 20),
    )
    assert "CRH7_SPBFUT" in merged
    assert merged["CRH7_SPBFUT"]["change_5m_pct"] == 0.0
    assert "CRZ5_SPBFUT" not in merged

    breadth = build_breadth_summary_data(
        {"SBER_TQBR": {"last": 270.0, "change_pct": 0.5}, "FLAT_TQBR": {"last": 101.0, "change_pct": 0.0}},
        {"SBER_TQBR": {"last": 270.0, "pdh": 272.0, "pdl": 268.0}, "FLAT_TQBR": {"last": 101.0, "pdh": 100.0, "pdl": 100.0}},
    )
    assert breadth is not None
    assert breadth.levels_total == 1


def test_stage1050_platform_invariants_and_architecture_locked() -> None:
    arch = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, f"check_architecture.py failed:\n{arch.stdout}\n{arch.stderr}"

    for path in (_ROOT / "src/tinvest_signal_engine").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "from src.tinvest_signal_engine" not in text, path
        assert "import src.tinvest_signal_engine" not in text, path

    for mod, font_fn_name in (
        (visual_cards, "_load_font"),
        (channel_performance_card, "_font"),
        (asset_position_cards, "_font"),
    ):
        assert not _has_top_level_pil_import(Path(mod.__file__ or "")), mod.__name__
        assert hasattr(getattr(mod, font_fn_name), "cache_info"), f"{mod.__name__}.{font_fn_name}"

    vc_text = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_text.count("_session_phase_pill(") >= 11

    zero_arg_builders = [
        name
        for name, fn in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and all(
            p.default is not inspect.Parameter.empty
            or p.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
            for p in inspect.signature(fn).parameters.values()
        )
    ]
    assert len(zero_arg_builders) >= 40
    assert len(BOT_MENU_COMMANDS) == 76
    assert len(MOEX_QUIZ_BANK) == 80
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
