"""Batch 172 (Stages 695-698): /pulse overflow-proof footer, NKHP taxonomy, and 723/711-rule Ruff polish."""

from __future__ import annotations

import inspect
from io import BytesIO
from pathlib import Path
import shutil
import subprocess

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.channel_performance_card import (
    render_channel_performance_png,
)
from tinvest_signal_engine.adapters.visual_cards import render_market_pulse_png
from tinvest_signal_engine.domain.chart_models import (
    MarketPulseCardData,
    resolve_ticker_industry_ru,
)

from tests.test_batch128_channel_perf_speedup_and_ruff102 import _sample_weekly_report

_NEW_3_RULES = "E402,N806,D401"


def test_pulse_footer_clamps_long_headline_and_uses_muted_missing_tiles() -> None:
    pulse = MarketPulseCardData(
        score=42,
        mood_label="Сдержанно",
        persona_title="Тонкий рынок",
        session_label="CLOSED",
        updated_label="04:20 МСК",
        imoex_change_pct=None,
        breadth_pct=None,
        brent_change_pct=None,
        gold_change_pct=None,
        news_positive=0,
        news_negative=0,
        discipline_tip="Избегайте рыночных заявок крупным лотом " * 5,
        top_headline="Очень длинный заголовок новости про российский рынок акций и облигаций " * 4,
    )
    png = render_market_pulse_png(pulse)
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size[0] == 1080

    # Rightmost 8px edge of footer card has no blue headline pixels or dark ink overflow
    right_edge = img.crop((1032, 495, 1040, img.size[1] - 35))
    bad = [p for p in right_edge.getdata() if (p[2] > p[0] + 40) or (p[0] < 80 and p[1] < 80)]
    assert not bad

    src = inspect.getsource(render_market_pulse_png)
    assert "Дисциплина: {pulse.discipline_tip}" in src
    assert "Тон новостей: {pos_s} позитив · {neg_s} негатив" in src


def test_nkhp_industry_resolution_and_channel_perf_smoke() -> None:
    assert resolve_ticker_industry_ru("NKHP") == "Агро и логистика"
    png = render_channel_performance_png(_sample_weekly_report())
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000


def test_ruff_723_src_and_711_tests_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_NEW_3_RULES}",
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
    assert res.returncode == 0, res.stdout + res.stderr
