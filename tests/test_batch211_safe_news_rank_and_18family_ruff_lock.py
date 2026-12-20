"""Batch 211 tests (Stages 851-854): canonical None-safe news ranking & 18-family Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.domain.telegram_commands import (
    cluster_published_ts,
    rank_diverse_news,
)

_ROOT = Path(__file__).resolve().parents[1]
_RUFF_18_FAMILIES = (
    "PERF,RUF007,C4,FURB,B905,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC"
)
_SERVICE_FILES = (
    _ROOT / "src/tinvest_signal_engine/services/visual_card_service.py",
    _ROOT / "src/tinvest_signal_engine/services/api.py",
    _ROOT / "src/tinvest_signal_engine/services/premarket_briefing_worker.py",
    _ROOT / "src/tinvest_signal_engine/services/evening_recap_worker.py",
)


def test_cluster_published_ts_handles_missing_none_invalid_and_aware_dt() -> None:
    assert cluster_published_ts(SimpleNamespace(title="no ts")) == 0.0
    assert cluster_published_ts(SimpleNamespace(published_at=None)) == 0.0
    assert cluster_published_ts(SimpleNamespace(published_at="invalid")) == 0.0
    dt = datetime(2026, 12, 20, 3, 30, tzinfo=UTC)
    assert cluster_published_ts(SimpleNamespace(published_at=dt)) == dt.timestamp()


def test_rank_diverse_news_handles_missing_published_at_and_diversifies() -> None:
    t1 = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)
    clusters = [
        SimpleNamespace(
            title="Газпром увеличил поставки газа в Китай по трубе",
            impact_score=70,
            sources=("Interfax",),
            sentiment="POSITIVE",
            tickers=("GAZP",),
            category="CORPORATE",
            published_at=None,
        ),
        SimpleNamespace(
            title="Газпром нарастил суточный экспорт газа в Китай",
            impact_score=65,
            sources=("Prime",),
            sentiment="POSITIVE",
            tickers=("GAZP",),
            category="CORPORATE",
            published_at=t1,
        ),
        SimpleNamespace(
            title="Банк России подтвердил прогноз по инфляции на год",
            impact_score=60,
            sources=("CBR",),
            sentiment="NEUTRAL",
            tickers=(),
            category="MACRO",
            published_at=t2,
        ),
        SimpleNamespace(
            title="Сбербанк сообщил о росте корпоративного портфеля",
            impact_score=55,
            sources=("Finam",),
            sentiment="POSITIVE",
            tickers=("SBER",),
            category="FINANCE",
        ),
    ]
    ranked = rank_diverse_news(clusters, limit=2, max_per_lead=1, max_per_category=1)
    assert len(ranked) == 4
    top_titles = [getattr(c, "title", "") for c in ranked[:2]]
    assert "Газпром" in top_titles[0]
    assert "Газпром" not in top_titles[1]


def test_no_raw_published_at_timestamp_in_service_news_ranking() -> None:
    for path in _SERVICE_FILES:
        src = path.read_text(encoding="utf-8")
        assert "c.published_at.timestamp()" not in src, f"Raw c.published_at.timestamp() in {path}"
        assert "rank_diverse_news" in src, f"Missing rank_diverse_news in {path}"


def test_18_modern_ruff_families_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_RUFF_18_FAMILIES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff 18-family check failed:\n{proc.stdout}\n{proc.stderr}"
