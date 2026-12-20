"""Batch 236 (Stage 950 Grand Milestone) — Full Pylint PL, Bandit S, zero SLF001 & visual parity."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.adapters.http_url_safety import validate_http_url
from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root
from tinvest_signal_engine.config import DetectorSettings, RuntimeSettings
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.domain.market_games import (
    MOEX_QUIZ_BANK,
    pick_random_quiz_question,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
from tinvest_signal_engine.services import (
    phase6_audit,
)
from tinvest_signal_engine.services import (
    visual_card_service as vcs,
)
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter
from tinvest_signal_engine.sinks import TelegramAlertSink, WebhookAlertSink

_ROOT = Path(__file__).resolve().parents[1]
_MASTER_PL_SELECT = (
    "W,F,E4,E7,E9,TID,Q,FIX,TD,N,EXE,PERF,C4,FURB,B,SIM,PIE,RET,RSE,"
    "T10,T203,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,G,FA,A,PYI,INT,NPY,PD,"
    "AIR,DJ,ERA,PGH,TRY002,TRY201,TRY203,TRY300,TRY400,TRY401,PT,RUF,UP,PL,PTH,TC002"
)
_MASTER_PL_IGNORE = (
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


def test_stage950_full_pylint_bandit_slf_and_bare_repo_lock() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    checks = (
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        [
            ruff_bin,
            "check",
            f"--select={_MASTER_PL_SELECT}",
            f"--ignore={_MASTER_PL_IGNORE}",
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
        ],
        [
            ruff_bin,
            "check",
            "--select=SLF",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
        ],
    )
    for cmd in checks:
        proc = subprocess.run(cmd, cwd=_ROOT, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Ruff check failed ({cmd}):\n{proc.stdout}\n{proc.stderr}"


def test_stage950_security_and_encapsulation_upgrades_locked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = parse_safe_xml_root(b"<rss><channel><item><title>OK</title></item></channel></rss>")
    assert root.findtext(".//title") == "OK"
    with pytest.raises(ValueError, match="Forbidden XML construct"):
        parse_safe_xml_root(b"<!DOCTYPE x><rss/>")

    assert validate_http_url("http://clickhouse:8123/?database=default").startswith("http://")
    with pytest.raises(ValueError, match="Unsupported URL scheme"):
        validate_http_url("file:///etc/passwd")

    with pytest.raises(ValueError, match="Invalid ClickHouse database identifier"):
        ClickHouseMoexStatsAdapter(base_url="http://clickhouse:8123", database="db; DROP")

    assert phase6_audit._safe_ch_db("signal_engine") == "signal_engine"
    assert phase6_audit._safe_instrument_literal("SBER_TQBR' OR 1=1--") == "SBER_TQBROR11--"

    webhook = WebhookAlertSink("https://example.com/hook")
    telegram = TelegramAlertSink(bot_token="tok", chat_id="1", message_thread_id=7)
    try:
        assert webhook.webhook_url == "https://example.com/hook"
        assert telegram.chat_id == "1"
    finally:
        webhook.close()
        telegram.close()

    detector = SignalDetector(DetectorSettings())
    assert detector.instrument_states == {}
    assert detector.mid_track == {}

    monkeypatch.delenv("INGESTOR_HEALTH_SNAPSHOT_PATH", raising=False)
    expected_path = Path(tempfile.gettempdir()) / "investment-signals" / "ingestor-health.json"
    assert RuntimeSettings.from_env().ingestor_health_snapshot_path == expected_path

    assert pick_random_quiz_question().qid.startswith("q")


def test_stage950_visual_precision_and_boundary_parity_locked() -> None:
    assert visual_cards._fmt_price_delta((271.13 - 269.32) * 1.5, ref_price=270.82) == "2.72"
    assert visual_cards._tile_color(-0.05) == (248, 113, 113, 255)
    assert visual_cards._tile_color(0.05) == (52, 211, 153, 255)
    assert visual_cards._weak_bucket_style(
        SimpleNamespace(win_rate_pct=68.0, avg_return_pct=0.52),
        default_label="Слабый день (осторожно)",
        mild_label="Сдержанный день",
    ) == ("Сдержанный день", (180, 83, 9, 255))

    vc_path = _ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py"
    comma_lines = [
        idx
        for idx, line in enumerate(vc_path.read_text(encoding="utf-8").splitlines(), start=1)
        if ":,." in line and '.replace(",", " ")' not in line
    ]
    assert not comma_lines, f"Comma thousands separators found at lines: {comma_lines}"


def test_stage950_platform_invariants_and_lazy_pil_locked() -> None:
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

    assert len(BOT_MENU_COMMANDS) == 78
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80
