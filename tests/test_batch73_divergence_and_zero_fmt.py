"""Unit tests for Batch 73 (Stages 299-302, Stage 300 Milestone): /divergence front-month FORTS & zero-safe %."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.adapters.visual_cards import (
    _fmt_pct_1,
    _fmt_pct_2,
    render_divergence_card_png,
)
from tinvest_signal_engine.domain.divergence_radar import scan_market_divergences
from tinvest_signal_engine.domain.market_regime import GlobalQuote


def test_divergence_radar_picks_front_month_ngz6_bmf7_sih7() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    quotes = [
        GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=-2.07, captured_at=now),
        GlobalQuote(symbol="NG=F", label_ru="Газ HH", price=3.55, change_pct=-1.00, captured_at=now),
    ]
    prices = {
        "BMF7_SPBFUT": {"last": 90.52, "change_pct": 0.15},
        "BMG7_SPBFUT": {"last": 89.0, "change_pct": 0.50},
        "NGF7_SPBFUT": {"last": 3.1395, "change_pct": -0.22},
        "NGZ6_SPBFUT": {"last": 3.571, "change_pct": -0.46},
        "SIH7_SPBFUT": {"last": 85032.5, "change_pct": 0.80},
        "SIU7_SPBFUT": {"last": 87900.0, "change_pct": -3.11},
        "LKOH_TQBR": {"last": 7000.0, "change_pct": -0.10},
    }
    snap = scan_market_divergences(quotes, prices)
    gm_labels = {it.pair_label: it for it in snap.global_moex}
    assert "Brent vs BMF7" in gm_labels
    assert "Газ NG vs NGZ6" in gm_labels
    assert "Газ NG vs NGF7" not in gm_labels
    assert round(gm_labels["Газ NG vs NGZ6"].gap_pct, 2) == -0.54

    fx_labels = {it.pair_label for it in snap.fx_exporters}
    assert "SIH7 vs LKOH" in fx_labels
    assert "SIU7 vs LKOH" not in fx_labels

    png = render_divergence_card_png(snap, session_label="CLOSED", updated_label="21:25 МСК")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 10_000


def test_divergence_radar_expired_mock_fallback() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    quotes = [GlobalQuote(symbol="GC=F", label_ru="Золото", price=2650.0, change_pct=1.2, captured_at=now)]
    prices = {"GDZ6_SPBFUT": {"last": 2640.0, "change_pct": 0.1}}
    snap = scan_market_divergences(quotes, prices)
    assert len(snap.global_moex) == 1
    assert snap.global_moex[0].pair_label == "Золото vs GDZ6"


def test_zero_safe_percent_formatters() -> None:
    assert _fmt_pct_1(0.0) == "0.0%"
    assert _fmt_pct_1(-0.0) == "0.0%"
    assert _fmt_pct_1(-0.02) == "0.0%"
    assert _fmt_pct_1(0.04) == "0.0%"
    assert _fmt_pct_1(0.12) == "+0.1%"
    assert _fmt_pct_1(-0.12) == "-0.1%"

    assert _fmt_pct_2(0.0) == "0.00%"
    assert _fmt_pct_2(-0.0) == "0.00%"
    assert _fmt_pct_2(-0.001) == "0.00%"
    assert _fmt_pct_2(0.004) == "0.00%"
    assert _fmt_pct_2(0.01) == "+0.01%"
    assert _fmt_pct_2(-0.01) == "-0.01%"
