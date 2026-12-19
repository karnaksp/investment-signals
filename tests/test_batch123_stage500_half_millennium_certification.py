"""Batch 123 (Stage 500) — Half-Millennium Grand Milestone Permanent Certification Guard."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
import tinvest_signal_engine.services.visual_card_service as vcs

_CMD_SLUG_RE = re.compile(r"^[a-z0-9_]{1,32}$")
_RUFF_97_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E742,E743,W605,"
    "PLE,PIE,"
    "RUF010,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039"
)


def test_stage500_75_telegram_commands_routing_and_slug_parity() -> None:
    assert len(BOT_MENU_COMMANDS) == 75
    seen: set[str] = set()
    tcs_src = Path("src/tinvest_signal_engine/services/trader_copilot_service.py").read_text(encoding="utf-8")
    for cmd, desc in BOT_MENU_COMMANDS:
        assert cmd not in seen, f"Duplicate command slug: {cmd}"
        seen.add(cmd)
        assert _CMD_SLUG_RE.match(cmd), f"Invalid Telegram command slug: {cmd!r}"
        assert 1 <= len(desc.strip()) <= 256, f"Bad description length for /{cmd}: {len(desc)}"
        assert any(
            tok in tcs_src for tok in (f'"{cmd}"', f"'/{cmd}'", f'"/{cmd}"', f"'{cmd}'")
        ), f"Orphan command /{cmd} not referenced in trader_copilot_service.py"


def test_stage500_telegram_content_guardrails() -> None:
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80


def test_stage500_clean_architecture_gate() -> None:
    res = subprocess.run(
        [sys.executable, "scripts/check_architecture.py"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"check_architecture.py failed:\n{res.stdout}\n{res.stderr}"


def test_stage500_visual_cards_lazy_pil_and_zero_arg_builders() -> None:
    vc_path = Path("src/tinvest_signal_engine/adapters/visual_cards.py")
    tree = ast.parse(vc_path.read_text(encoding="utf-8"), filename=str(vc_path))
    for node in tree.body:
        if isinstance(node, ast.Import):
            assert all(alias.name != "PIL" and not alias.name.startswith("PIL.") for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert not (node.module or "").startswith("PIL")

    zero_arg = []
    for name, fn in inspect.getmembers(vcs, inspect.isfunction):
        if not name.startswith("build_") or not name.endswith("_card"):
            continue
        req = [
            p
            for p in inspect.signature(fn).parameters.values()
            if p.default is inspect._empty
            and p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        ]
        if not req:
            zero_arg.append(name)
    assert len(zero_arg) >= 40, f"Expected >=40 zero-arg visual card builders, found {len(zero_arg)}"


def test_stage500_zero_ruff_97_rule_guard_in_tests() -> None:
    rules = _RUFF_97_RULES.split(",")
    assert len(rules) == 97
    assert len(set(rules)) == 97
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_97_RULES, "tests"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 97-rule check failed in tests:\n{res.stdout}\n{res.stderr}"
