"""Batch 160 (Stage 650 Grand Milestone) — Full-ring /snap+/check news parity, platform invariants & 658/646 ruff guard."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK

if TYPE_CHECKING:
    import pytest
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
import tinvest_signal_engine.services.visual_card_service as vcs

from tests.test_batch155_empty_pill_contrast_notes_and_ruff537 import _NEW_16_RULES
from tests.test_batch156_zero_state_board_cards_and_ruff577 import _NEW_40_RULES
from tests.test_batch157_empty_kpi_copy_and_ruff650_milestone import _NEW_73_RULES
from tests.test_batch158_newshub_v8_and_ruff656 import (
    _NEW_4_TESTS_RULES,
    _NEW_6_SRC_RULES,
)
from tests.test_batch159_snap_industry_and_ruff658 import _NEW_2_RULES

_STAGE600_TO_650_SRC_RULES = ",".join(
    (_NEW_16_RULES, _NEW_40_RULES, _NEW_73_RULES, _NEW_6_SRC_RULES, _NEW_2_RULES)
)
_STAGE600_TO_650_TESTS_RULES = ",".join(
    (_NEW_16_RULES, _NEW_40_RULES, _NEW_73_RULES, _NEW_4_TESTS_RULES, _NEW_2_RULES)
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


def test_stage650_full_ring_news_parity_on_snap_and_check(monkeypatch: pytest.MonkeyPatch) -> None:
    root = Path(__file__).resolve().parents[1]
    vcs_src = (root / "src/tinvest_signal_engine/services/visual_card_service.py").read_text(encoding="utf-8")
    assert "recent_clusters(limit=25, min_impact=30)" not in vcs_src
    assert "recent_clusters(limit=25, min_impact=40)" not in vcs_src
    assert "recent_clusters(limit=100, min_impact=30)" in vcs_src
    assert "recent_clusters(limit=100, min_impact=40)" in vcs_src

    captured_limits: list[int] = []
    fake_clusters = [
        SimpleNamespace(tickers=("OTHER",), sentiment="NEUTRAL", title=f"Other #{i}")
        for i in range(39)
    ] + [
        SimpleNamespace(
            tickers=("FIXR",),
            sentiment="POSITIVE",
            title='"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию',
        )
    ]

    class _FakeNewsStore:
        def __init__(self, _rc: object) -> None:
            pass

        def recent_clusters(self, *, limit: int = 20, min_impact: int = 0) -> list[SimpleNamespace]:
            _ = min_impact
            captured_limits.append(limit)
            return fake_clusters[:limit]

    class _FakeRegimeStore:
        def __init__(self, _rc: object) -> None:
            pass

        def load_regime(self) -> None:
            return None

    class _FakeProfileStore:
        def __init__(self, _rc: object) -> None:
            pass

        def load(self) -> SimpleNamespace:
            return SimpleNamespace(positions=(), watchlist=(), risk_rub=10_000.0)

    class _FakeAlertStore:
        def __init__(self, _rc: object) -> None:
            pass

        def load(self) -> tuple[object, ...]:
            return ()

    import tinvest_signal_engine.adapters.redis_price_alerts as rpa

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(
        vcs,
        "_load_dict",
        lambda _rc, key: {"FIXR_TQBR": {"last": 0.619, "change_pct": 2.66, "change_5m_pct": 0.0}}
        if key == "market:moex:prices"
        else {"FIXR_TQBR": {"pdh": 0.6317, "pdl": 0.6027, "prev_close": 0.603}},
    )
    monkeypatch.setattr(vcs, "RedisNewsHubStore", _FakeNewsStore)
    monkeypatch.setattr(vcs, "RedisMarketRegimeStore", _FakeRegimeStore)
    monkeypatch.setattr(vcs, "RedisTraderProfileStore", _FakeProfileStore)
    monkeypatch.setattr(vcs, "fetch_recent_delivered_signals", lambda **_kw: ())
    monkeypatch.setattr(rpa, "RedisPriceAlertStore", _FakeAlertStore)

    snap, err = vcs._assemble_ticker_snapshot_data("FIXR")
    assert err is None or snap is not None
    assert snap is not None
    assert captured_limits == [100]
    assert snap.sector == "Ритейл"
    assert snap.recent_news == (
        ("POSITIVE", '"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию'),
    )


def test_stage650_platform_invariants_and_architecture() -> None:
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


def test_stage650_ruff_658_src_and_646_tests_consolidation() -> None:
    src_rules = _STAGE600_TO_650_SRC_RULES.split(",")
    tests_rules = _STAGE600_TO_650_TESTS_RULES.split(",")
    assert len(src_rules) == 137
    assert len(set(src_rules)) == 137
    assert len(tests_rules) == 135
    assert len(set(tests_rules)) == 135

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        return
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_STAGE600_TO_650_SRC_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_STAGE600_TO_650_TESTS_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"ruff failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
