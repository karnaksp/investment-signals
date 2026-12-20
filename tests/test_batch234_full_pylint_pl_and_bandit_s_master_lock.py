"""Batch 234 master locks: full Pylint PL, Bandit S, SLF, and Telegram command invariants."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]
_MASTER_PL_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY400,TRY401,PT,RUF,UP,PL,PTH"
)
_MASTER_PL_IGNORE = (
    "N818,PT018,RUF001,RUF002,RUF003,RUF100,"
    "PLC0415,PLR0911,PLR0912,PLR0913,PLR0915,PLR2004"
)


def test_repo_full_pylint_pl_and_modern_ruff_master_lock() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_MASTER_PL_SELECT}",
            f"--ignore={_MASTER_PL_IGNORE}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"Full PL+modern ruff failed:\n{result.stdout}\n{result.stderr}"


def test_src_full_bandit_s_and_slf_encapsulation_lock() -> None:
    for cmd in (
        [
            "ruff",
            "check",
            "--select=S",
            "--ignore=S104,S105,S311,S608",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
        ],
        [
            "ruff",
            "check",
            "--select=SLF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
    ):
        result = subprocess.run(
            cmd,
            cwd=_REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, f"Security/SLF check failed ({cmd}):\n{result.stdout}\n{result.stderr}"


def test_telegram_command_surface_invariants() -> None:
    assert len(BOT_MENU_COMMANDS) == 76
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80
