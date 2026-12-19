"""Batch 96 tests (Stages 391-394): 100% zero-safe visual_cards.py, zero 'вчера' in domain/, and 80-question quiz bank."""

from __future__ import annotations

import pathlib
import re

from tinvest_signal_engine.adapters.visual_cards import (
    _fmt_pct_0,
    _fmt_rub_s0,
    _fmt_rub_s2,
    render_portfolio_stress_png,
)
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
)


def test_visual_cards_zero_raw_signed_formats() -> None:
    """Permanent static guard: zero raw {x:+.Nf}/{x:+.NR} strings left in adapters/visual_cards.py."""
    path = pathlib.Path("src/tinvest_signal_engine/adapters/visual_cards.py")
    pat = re.compile(r"\{[^}]*:\+[^}]*[fR]\}")
    offenders: list[tuple[int, str]] = []
    for ln, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if pat.search(line) and "def _fmt_" not in line and "abs(" not in line:
            offenders.append((ln, line.strip()))
    assert offenders == [], f"Found raw signed format strings in visual_cards.py: {offenders}"


def test_domain_zero_vchera_references() -> None:
    """Permanent static guard: zero 'вчера'/'Вчера' left in src/tinvest_signal_engine/domain/*.py."""
    offenders: list[tuple[str, int, str]] = []
    for p in sorted(pathlib.Path("src/tinvest_signal_engine/domain").glob("*.py")):
        for ln, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            if "вчера" in line.lower():
                offenders.append((str(p), ln, line.strip()))
    assert offenders == [], f"Found 'вчера' references in domain/: {offenders}"


def test_quiz_bank_80_questions_valid() -> None:
    assert len(MOEX_QUIZ_BANK) == 80
    qids = [q.qid for q in MOEX_QUIZ_BANK]
    assert len(set(qids)) == 80
    assert qids[-4:] == ["q77", "q78", "q79", "q80"]
    for q in MOEX_QUIZ_BANK:
        assert len(q.options) == 4
        assert 0 <= q.correct_idx < 4
        assert q.explanation.strip()


def test_new_helpers_and_hedged_stress_png_smoke() -> None:
    assert _fmt_pct_0(-0.1) == "0%"
    assert _fmt_pct_0(0.0) == "0%"
    assert _fmt_pct_0(-3.0) == "-3%"
    assert _fmt_pct_0(3.0) == "+3%"

    assert _fmt_rub_s0(-0.2) == "0 ₽"
    assert _fmt_rub_s0(1250.0) == "+1 250 ₽"
    assert _fmt_rub_s0(-1250.0) == "-1 250 ₽"

    assert _fmt_rub_s2(-0.001) == "0.00 ₽"
    assert _fmt_rub_s2(10.5) == "+10.50 ₽"
    assert _fmt_rub_s2(-10.5) == "-10.50 ₽"

    rep = compute_portfolio_stress(
        [
            StressPositionInput("SBER", "long", 100_000.0, "Финансы"),
            StressPositionInput("SBERP", "short", 100_000.0, "Финансы"),
        ],
        source_label="Хедж",
    )
    assert rep is not None
    png = render_portfolio_stress_png(rep, updated_label="23:05 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000
