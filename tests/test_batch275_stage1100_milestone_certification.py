"""Batch 275 (Stage 1,100 Grand Milestone) — 64-token Ruff, Bandit S, TQBR/FORTS & platform certification."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.adapters.visual_cards import (
    _PILL_BG,
    _corr_tile_style,
    _format_checklist_verdict_counts,
    _pivot_zone_pill_style,
)
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import evaluate_pretrade_checklist
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
from tinvest_signal_engine.services import visual_card_service as vcs

_ROOT = Path(__file__).resolve().parents[1]
_ERA1100_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY301,TRY400,TRY401,"
    "PT,RUF,UP,PL,PTH,TC,I,D104,D2,D3,D4,COM818,COM819,ARG,FBT,FAST,D106"
)
_ERA1100_IGNORE = (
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


def test_stage1100_master_ruff_security_architecture_locks() -> None:
    arch = subprocess.run(
        [sys.executable, str(_ROOT / "scripts" / "check_architecture.py")],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, arch.stdout + arch.stderr

    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")

    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            f"--select={_ERA1100_SELECT}",
            f"--ignore={_ERA1100_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=BLE001",
            "src/tinvest_signal_engine/domain",
        ],
        [
            ruff_bin,
            "check",
            "--select=TRY004",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/application",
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
            "--select=S",
            "--ignore=S101,S104,S105,S106,S311,S603,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        [
            ruff_bin,
            "check",
            "--select=S",
            "--ignore=S101,S104,S105,S106,S603",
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
        assert proc.returncode == 0, f"Lock failed: {cmd}\n{proc.stdout}{proc.stderr}"


def test_stage1100_platform_and_era1050_to_1100_product_invariants() -> None:
    assert len(BOT_MENU_COMMANDS) == 78
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80

    adapters_dir = _ROOT / "src" / "tinvest_signal_engine" / "adapters"
    for filename in (
        "visual_cards.py",
        "channel_performance_card.py",
        "asset_position_cards.py",
    ):
        assert not _has_top_level_pil_import(adapters_dir / filename)

    assert hasattr(visual_cards._load_font, "cache_info")
    assert hasattr(channel_performance_card._font, "cache_info")
    assert hasattr(asset_position_cards._font, "cache_info")

    vc_src = (adapters_dir / "visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11
    assert " OK ·" not in vc_src

    zero_arg_builders = [
        name
        for name in dir(vcs)
        if name.startswith("build_")
        and name.endswith("_card")
        and callable(getattr(vcs, name))
        and all(
            p.default is not inspect.Parameter.empty
            for p in inspect.signature(getattr(vcs, name)).parameters.values()
        )
    ]
    assert len(zero_arg_builders) >= 40

    # Era 1050-1100 visual & domain invariants
    assert _corr_tile_style(0.42, is_diag=False)[0] != _corr_tile_style(0.66, is_diag=False)[0]
    assert _format_checklist_verdict_counts(4, 2, 0) == "4 ОК · 2 риска · 0 стопов"
    assert _pivot_zone_pill_style(
        270.33,
        s1=269.53,
        pivot=270.33,
        r1=271.34,
        dist_p=0.0,
    ) == (_PILL_BG, (51, 65, 85, 255))

    sunday_clock = compute_moex_session_clock(datetime(2026, 12, 20, 8, 0, tzinfo=UTC))
    sber = evaluate_pretrade_checklist(
        ticker="SBER",
        side="long",
        last_price=271.32,
        pdh=271.13,
        pdl=269.32,
        clock=sunday_clock,
        risk_rub=None,
        open_positions=(),
        sector="Финансы",
        anti_tilt_warning=None,
        recent_news=(),
    )
    assert sber.gates[0].status == "warn"
    assert sber.gates[0].title == "Сессия MOEX"

    gdh7 = evaluate_pretrade_checklist(
        ticker="GDH7",
        side="long",
        last_price=3747.10,
        pdh=3748.9,
        pdl=3690.0,
        clock=sunday_clock,
        risk_rub=None,
        open_positions=(),
        sector="Фьючерсы",
        anti_tilt_warning=None,
        recent_news=(),
    )
    assert gdh7.gates[0].status == "fail"
    assert gdh7.gates[0].title == "Сессия FORTS"
    assert "3 748.90" in gdh7.gates[4].detail
