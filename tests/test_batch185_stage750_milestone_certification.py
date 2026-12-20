"""Batch 185 (Stage 750 Grand Milestone) — Wave-1/Wave-2 card polish, invariants & 723/711 Ruff guard."""

from __future__ import annotations

import ast
import inspect
import shutil
import subprocess
import sys
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

import tinvest_signal_engine.services.visual_card_service as vcs
from tests.test_batch171_newshub_v9_and_ruff720_milestone import _NEW_62_RULES
from tests.test_batch172_pulse_clamp_nkhp_and_ruff723 import _NEW_3_RULES
from tinvest_signal_engine.adapters.visual_cards import (
    render_basis_card_png,
    render_breakout_radar_png,
    render_compound_growth_png,
    render_futures_expiration_png,
    render_pairs_card_png,
    render_shadow_lab_png,
    render_signal_stats_png,
    render_system_health_png,
    render_ticker_chart_png,
    render_top_tickers_png,
)
from tinvest_signal_engine.domain.breakout_radar import BreakoutRadarScan
from tinvest_signal_engine.domain.chart_models import IntradayChartSeries, IntradayPoint
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)

_STAGE650_TO_700_RULES = f"{_NEW_62_RULES},{_NEW_3_RULES}"


def _has_top_level_pil_import(path: Path) -> bool:
    """Return True if a module imports PIL at top level."""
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


def _count_bright_accent_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count saturated green, red, blue, or amber accent pixels in a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if max(r, g, b) - min(r, g, b) >= 45:
                count += 1
    return count


def test_stage750_wave1_and_wave2_visual_card_upgrades_locked() -> None:
    """Lock Stages 703–746 Wave-1 & Wave-2 visual card guards and empty fallbacks."""
    root = Path(__file__).resolve().parents[1]
    vc_src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert vc_src.count("_session_phase_pill(") >= 11

    zero_chart = IntradayChartSeries(
        ticker="SBER",
        instrument_id="BBG004730N88",
        points=(
            IntradayPoint(label="10:00", price=0.0),
            IntradayPoint(label="10:05", price=0.0),
        ),
        last_price=0.0,
        session_label="WEEKEND",
    )
    assert render_ticker_chart_png(zero_chart).startswith(b"\x89PNG")

    for rendered in (
        render_basis_card_png([]),
        render_pairs_card_png([]),
        render_shadow_lab_png({"detectors": [], "window_days": 14, "instruments_scanned": 0}),
        render_system_health_png({}),
        render_futures_expiration_png([]),
        render_signal_stats_png([]),
        render_top_tickers_png([]),
    ):
        assert rendered.startswith(b"\x89PNG")

    empty_br = BreakoutRadarScan(
        above_pdh=(),
        below_pdl=(),
        near_levels=(),
        scanned_count=0,
    )
    br_png = render_breakout_radar_png(empty_br)
    assert br_png.startswith(b"\x89PNG")
    br_img = Image.open(BytesIO(br_png)).convert("RGBA")
    assert _count_bright_accent_pixels(br_img, 0, 0, br_img.width, br_img.height) == 0

    zero_compound = SimpleNamespace(
        start_rub=100_000.0,
        monthly_pct=0.0,
        months=12,
        final_rub=100_000.0,
        total_profit_rub=0.0,
        total_return_pct=0.0,
        net_after_ndfl_rub=100_000.0,
        milestones=(),
    )
    cmp_png = render_compound_growth_png(zero_compound)
    assert cmp_png.startswith(b"\x89PNG")
    cmp_img = Image.open(BytesIO(cmp_png)).convert("RGBA")
    assert cmp_img.size == (1080, 760)
    assert _count_bright_accent_pixels(cmp_img, 880, 38, 1040, 74) == 0


def test_stage750_platform_invariants_and_architecture() -> None:
    """Verify Telegram limits, lazy PIL imports, architecture gate, and zero duplicate defs."""
    assert len(BOT_MENU_COMMANDS) == 76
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


def test_stage750_full_ruff_723_src_and_711_tests_clean() -> None:
    """Confirm all 65 Stage 650->700 rules repo-wide plus bare Ruff on Batch 179-185 files."""
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    selected_res = subprocess.run(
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
    assert selected_res.returncode == 0, selected_res.stdout + selected_res.stderr

    batch_files = [
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "tests/test_batch179_curve_fx_basis_polish.py",
        "tests/test_batch180_pairs_vol_shadow_polish.py",
        "tests/test_batch181_health_divergence_breakouts_polish.py",
        "tests/test_batch182_toptickers_exp_session_polish.py",
        "tests/test_batch183_stats_cbr_pivot_polish.py",
        "tests/test_batch184_atr_rr_calc_headers_polish.py",
        "tests/test_batch185_stage750_milestone_certification.py",
    ]
    bare_res = subprocess.run(
        [ruff_bin, "check", *batch_files],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bare_res.returncode == 0, bare_res.stdout + bare_res.stderr
