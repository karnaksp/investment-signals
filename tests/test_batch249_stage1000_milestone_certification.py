"""Batch 249 (Stage 1,000 Grand Milestone) — Master lint, security, UX & lazy-PIL certification."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.domain.futures_curve_view import format_curve_carry_kpi_ru
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
from tinvest_signal_engine.services import visual_card_service as vcs

_ROOT = Path(__file__).resolve().parents[1]
_MASTER_STAGE1000_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY301,TRY400,TRY401,"
    "PT,RUF,UP,PL,PTH,TC,I,D104,COM818,COM819"
)
_MASTER_STAGE1000_IGNORE = (
    "N818,PT018,RUF001,RUF002,RUF003,RUF100,"
    "PLC0415,PLR0911,PLR0912,PLR0913,PLR0915,PLR2004"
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


def test_stage1000_master_lint_security_and_hygiene_locks() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            f"--select={_MASTER_STAGE1000_SELECT}",
            f"--ignore={_MASTER_STAGE1000_IGNORE}",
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
            "--select=SLF",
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
            "--select=D100",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
        [
            ruff_bin,
            "check",
            "--select=T201",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
            "src/tinvest_signal_engine/adapters",
        ],
        [
            ruff_bin,
            "check",
            "--select=ARG001",
            "src/tinvest_signal_engine/adapters",
            "src/tinvest_signal_engine/kafka_proto.py",
        ],
    )
    for cmd in checks:
        proc = subprocess.run(cmd, cwd=_ROOT, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Ruff check failed ({cmd}):\n{proc.stdout}\n{proc.stderr}"


def test_stage1000_stage951_to_998_product_and_visual_upgrades_locked() -> None:
    assert clean_news_headline("в повестке— одобрение") == "в повестке — одобрение"
    assert visual_cards._fmt_curve_price(12.87, decimals=3) == "12.870"
    assert format_curve_carry_kpi_ru("SI", 6.8)[0] == "Вменённая ставка кэри"
    assert format_curve_carry_kpi_ru(
        "NG",
        -142.3,
        interpretation_ru="Ближний контракт дороже (дефицит/сезон)",
    ) == ("Годовой наклон кривой", "Ближний контракт дороже (дефицит/сезон)")
    assert visual_cards._format_movers_breadth_subtitle(22, 27, 69) == "▲ 22 / = 20 / ▼ 27 из 69 инстр."
    assert visual_cards._format_sector_breadth_meta(6, 6, 15) == "▲6 / =3 / ▼6 (15)"
    assert visual_cards._sector_kpi_label(0.0, is_best=False) == "Без снижения"
    assert visual_cards._sector_kpi_label(-0.2, is_best=False) == "Под давлением"
    assert visual_cards._with_updated_label("База", "08:30 МСК") == "База · 08:30 МСК"


def test_stage1000_platform_invariants_architecture_and_lazy_pil_locked() -> None:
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
    assert len(zero_arg_builders) >= 40, f"Only {len(zero_arg_builders)} zero-arg builders"

    assert len(BOT_MENU_COMMANDS) == 75
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80
