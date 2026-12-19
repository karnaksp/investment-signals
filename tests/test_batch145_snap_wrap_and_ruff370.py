"""Batch 145 regression tests: /snap semantic 5m pill + 2-line context wrap and 370-rule src+scripts ruff guard."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import render_ticker_snapshot_png

_RUFF_NEW_5_RULES = "RUF059,RET507,C420,Q003,RUF046"


def _make_snap(
    *,
    change_pct: float,
    change_5m_pct: float,
    news: tuple[tuple[str, str], ...],
    signals: tuple[object, ...] = (),
) -> SimpleNamespace:
    return SimpleNamespace(
        ticker="MOEX",
        display_name="Мосбиржа",
        sector="Финансы",
        session_label="Основная сессия",
        last_price=156.66,
        change_pct=change_pct,
        change_5m_pct=change_5m_pct,
        pdh=158.80,
        pdl=155.30,
        prev_close=157.09,
        in_watchlist=False,
        position_side=None,
        position_entry=None,
        position_pnl_pct=None,
        alert_summaries=(),
        recent_news=news,
        recent_signals=signals,
    )


def test_snap_5m_pill_uses_semantic_colors_and_2line_wrap() -> None:
    long_h1 = "Рынок завершает неделю в унынии после жестких сигналов Банка России по ставке"
    long_h2 = "Московская биржа запустила собственный инструмент аналитики для участников торгов"
    snap_2 = _make_snap(
        change_pct=0.0,
        change_5m_pct=0.85,
        news=(("NEGATIVE", long_h1), ("POSITIVE", long_h2)),
    )
    png_2 = render_ticker_snapshot_png(snap_2, updated_label="02:34 МСК")
    assert png_2.startswith(b"\x89PNG")
    assert len(png_2) > 5000

    img = Image.open(BytesIO(png_2)).convert("RGB")
    # 5m pill region sits on the hero card row (y=170..204, right of price & neutral day pill).
    pill_pixels = [img.getpixel((x, y)) for x in range(340, 560) for y in range(172, 202)]
    assert (236, 253, 245) in pill_pixels

    # Second wrapped line of the first news item in right column (y=612..626, x=580..980).
    line2_pixels = [img.getpixel((x, y)) for x in range(580, 980) for y in range(612, 626)]
    ink_count = sum(1 for r, g, b in line2_pixels if r < 80 and g < 80 and b < 95)
    assert ink_count > 120

    # Compact 1-line mode with 3 items must also render cleanly.
    snap_3 = _make_snap(
        change_pct=-1.4,
        change_5m_pct=-0.25,
        news=(
            ("NEUTRAL", "Рынок в субботу не удержался в плюсе"),
            ("NEGATIVE", long_h1),
            ("POSITIVE", long_h2),
        ),
    )
    png_3 = render_ticker_snapshot_png(snap_3, updated_label="02:34 МСК")
    assert png_3.startswith(b"\x89PNG")
    assert len(png_3) > 5000


def test_src_and_scripts_ruff_370_rule_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_RUFF_NEW_5_RULES}",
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
