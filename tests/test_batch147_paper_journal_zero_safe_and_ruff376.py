"""Batch 147 regression tests: /paper & /journal zero-safe KPI polish and 376-rule src+scripts ruff guard."""

from __future__ import annotations

import inspect
from io import BytesIO
from pathlib import Path
import shutil
import subprocess

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_DARK,
    _RED_DARK,
    render_paper_portfolio_png,
    render_trade_journal_png,
)
from tinvest_signal_engine.domain.paper_trading import PaperAccount

_RUFF_NEW_6_RULES = "PTH101,PTH113,PTH123,Q000,Q004,PT018"


def test_paper_and_journal_zero_state_cards_render_neutral_slate() -> None:
    paper_png = render_paper_portfolio_png(
        PaperAccount(user_id="1", user_name="Демо"),
        moex_prices={},
        updated_label="02:47 МСК",
    )
    assert paper_png.startswith(b"\x89PNG")
    assert len(paper_png) > 5000

    p_src = inspect.getsource(render_paper_portfolio_png)
    assert "if abs(val) < 0.5:" in p_src
    assert "_sign_fg(realized, eps=0.5)" in p_src

    p_img = Image.open(BytesIO(paper_png)).convert("RGB")
    realized_pixels = [p_img.getpixel((x, y)) for x in range(720, 920) for y in range(156, 196)]
    assert _GREEN_DARK not in realized_pixels
    assert _RED_DARK not in realized_pixels

    journal_png = render_trade_journal_png(
        [],
        days=30,
        updated_label="02:47 МСК",
    )
    assert journal_png.startswith(b"\x89PNG")
    assert len(journal_png) > 5000

    j_src = inspect.getsource(render_trade_journal_png)
    assert "Средний плюс" in j_src
    assert "_sign_fg(avg_win)" in j_src

    j_img = Image.open(BytesIO(journal_png)).convert("RGB")
    kpi4_pixels = [j_img.getpixel((x, y)) for x in range(780, 1010) for y in range(154, 194)]
    assert _GREEN_DARK not in kpi4_pixels
    assert _RED_DARK not in kpi4_pixels


def test_src_and_scripts_ruff_376_rule_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_RUFF_NEW_6_RULES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stdout + res.stderr
