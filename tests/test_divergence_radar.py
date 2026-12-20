"""Unit tests for Stage 32 /divergence cross-market divergence radar."""

from __future__ import annotations

from tinvest_signal_engine.domain.divergence_radar import (
    format_divergence_radar_html,
    scan_market_divergences,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote


def test_scan_market_divergences_all_three_categories() -> None:
    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=2800.0, change_pct=1.8),
        GlobalQuote(symbol="BZ=F", label_ru="Brent", price=75.0, change_pct=-0.2),
    )
    prices = {
        "GDH7_SPBFUT": {"last": 2780.0, "change_pct": 0.6},
        "SIH7_SPBFUT": {"last": 98500.0, "change_pct": 1.1},
        "LKOH_TQBR": {"last": 7000.0, "change_pct": 0.2},
        "SBER_TQBR": {"last": 300.0, "change_pct": 1.0},
        "SBERP_TQBR": {"last": 298.0, "change_pct": 0.4},
    }
    snap = scan_market_divergences(quotes, prices)
    assert len(snap.global_moex) == 1
    assert "Золото vs GDH7" in snap.global_moex[0].pair_label
    assert len(snap.fx_exporters) == 1
    assert "LKOH" in snap.fx_exporters[0].pair_label
    assert len(snap.ord_pref) == 1
    assert "SBER vs SBERP" in snap.ord_pref[0].pair_label

    out = format_divergence_radar_html(snap)
    assert "Global vs MOEX" in out
    assert "Валюта" in out
    assert "Обычка vs преф" in out


def test_scan_market_divergences_quiet_fallback() -> None:
    snap = scan_market_divergences((), {})
    assert not (snap.global_moex)
    assert not (snap.fx_exporters)
    assert not (snap.ord_pref)
    assert "нет" in format_divergence_radar_html(snap)
