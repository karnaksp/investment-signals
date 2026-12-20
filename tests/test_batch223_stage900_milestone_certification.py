"""Batch 223 (Stage 900 Grand Milestone) — 43-selector Ruff lock, runtime hygiene, StrEnum & platform invariants."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from enum import StrEnum
from pathlib import Path
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.market_regime import EquityRegime, MoexSessionPhase
from tinvest_signal_engine.domain.news_intelligence import NewsEventCategory
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
    rank_diverse_news,
)
from tinvest_signal_engine.domain.trading_phases import TradingPhase
from tinvest_signal_engine.domain.worker_health import WorkerState
from tinvest_signal_engine.services import visual_card_service as vcs

_ROOT = Path(__file__).resolve().parents[1]
_MASTER_43_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,"
    "ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_MASTER_IGNORE = "N818,PT018,RUF001,RUF002,RUF003,RUF100"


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


def test_stage900_43_selector_master_ruff_and_bare_repo_lock() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            f"--select={_MASTER_43_SELECT}",
            f"--ignore={_MASTER_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
    )
    for cmd in checks:
        proc = subprocess.run(cmd, cwd=_ROOT, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Ruff check failed ({cmd}):\n{proc.stdout}\n{proc.stderr}"


def test_stage900_runtime_hygiene_and_visual_upgrades_locked() -> None:
    clusters = [
        SimpleNamespace(
            title="Сбербанк сообщил о росте прибыли",
            impact_score=70,
            sources=("Finam",),
            sentiment="POSITIVE",
            tickers=("SBER",),
            category="FINANCE",
            published_at=None,
        ),
        SimpleNamespace(
            title="Банк России подтвердил прогноз по инфляции",
            impact_score=65,
            sources=("CBR",),
            sentiment="NEUTRAL",
            tickers=(),
            category="MACRO",
        ),
    ]
    ranked = rank_diverse_news(clusters, limit=2, max_per_lead=1, max_per_category=1)
    assert len(ranked) == 2

    for rel in (
        "src/tinvest_signal_engine/services/visual_card_service.py",
        "src/tinvest_signal_engine/services/api.py",
        "src/tinvest_signal_engine/services/premarket_briefing_worker.py",
        "src/tinvest_signal_engine/services/evening_recap_worker.py",
    ):
        src = (_ROOT / rel).read_text(encoding="utf-8")
        assert "c.published_at.timestamp()" not in src, rel

    sender_src = (_ROOT / "src/tinvest_signal_engine/adapters/delivery_senders.py").read_text(encoding="utf-8")
    assert "is_session_signal" in sender_src

    week_src = inspect.getsource(vcs.build_weekly_scorecard_card)
    assert "get_or_create" not in week_src

    for path in (_ROOT / "src/tinvest_signal_engine").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "from src.tinvest_signal_engine" not in text, path
        assert "import src.tinvest_signal_engine" not in text, path

    vc_src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "− Чистый дивиденд" not in vc_src
    assert "_fmt_pts" in vc_src
    assert "(204, 251, 241, 255)" in vc_src
    assert "(254, 226, 226, 255)" in vc_src


def test_stage900_str_enum_modernization_locked() -> None:
    for enum_cls in (MoexSessionPhase, EquityRegime, NewsEventCategory, TradingPhase, WorkerState):
        assert issubclass(enum_cls, StrEnum)
        member = next(iter(enum_cls))
        assert str(member) == member.value


def test_stage900_platform_invariants_and_clean_architecture() -> None:
    assert len(BOT_MENU_COMMANDS) == 78
    assert len(MOEX_QUIZ_BANK) == 80
    assert len(format_help_command_html("ost_ap_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850

    for mod, font_fn_name in (
        (visual_cards, "_load_font"),
        (channel_performance_card, "_font"),
        (asset_position_cards, "_font"),
    ):
        mod_path = Path(mod.__file__ or "")
        assert not _has_top_level_pil_import(mod_path), mod_path
        assert callable(getattr(mod, font_fn_name).cache_info)

    vc_src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11

    zero_arg_builders = [
        name
        for name, obj in inspect.getmembers(vcs, inspect.isfunction)
        if name.startswith("build_")
        and name.endswith("_card")
        and all(
            p.default is not inspect.Parameter.empty
            for p in inspect.signature(obj).parameters.values()
        )
    ]
    assert len(zero_arg_builders) >= 40, len(zero_arg_builders)

    arch = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, f"Architecture gate failed:\n{arch.stdout}\n{arch.stderr}"
