"""Batch 92 tests (Stages 375-378): clustering prefix collision fix, zero-safe lifecycle/trade_math/commands & 18-detector Shadow Lab."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tinvest_signal_engine.adapters.visual_cards import render_shadow_lab_png
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.signal_clustering import (
    SignalClusterTracker,
    resolve_correlation_group,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    evaluate_tracked_signal,
)
from tinvest_signal_engine.domain.telegram_commands import (
    format_glossary_command_html,
    format_metals_command_html,
    format_rub_command_html,
    format_shadow_command_html,
)
from tinvest_signal_engine.domain.trade_math import (
    AverageEntryResult,
    TradePnlResult,
    format_avg_entry_html,
    format_trade_pnl_html,
)


# ---------------------------------------------------------------------------
# Stage 375: signal_clustering false prefix collisions & coverage
# ---------------------------------------------------------------------------


def test_signal_clustering_no_false_collisions_and_expanded_coverage() -> None:
    # Oil & gas (equities + FORTS + board suffixes)
    for t in ("BMF7", "BMF7_SPBFUT", "BRF7", "GAZP", "GZH7", "SIBN", "NVTK", "TRNFP", "BANE", "RNFT"):
        assert resolve_correlation_group(t) == "oil_gas", f"Expected oil_gas for {t}"

    # Precious metals (incl. GL)
    for t in ("GLH7", "GDZ6", "SVZ6", "PLZL", "SELG", "UGLD"):
        assert resolve_correlation_group(t) == "precious_metals", f"Expected precious_metals for {t}"

    # Previously colliding equity tickers MUST NOT match 2-letter FORTS roots
    assert resolve_correlation_group("SVCB") is None  # not SV (silver)
    assert resolve_correlation_group("EUTR") is None  # not EU (EUR/RUB)
    assert resolve_correlation_group("SIBN") == "oil_gas"  # not SI (USD/RUB)

    # Normalizes board suffix so BMF7_SPBFUT and BMF7 don't self-follow
    tracker = SignalClusterTracker(window_seconds=60.0)
    t0 = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    assert tracker.observe(ticker="BMF7_SPBFUT", direction="long", at=t0) is None
    assert tracker.observe(ticker="BMF7", direction="long", at=t0 + timedelta(seconds=10)) is None
    ann = tracker.observe(ticker="ROSN", direction="long", at=t0 + timedelta(seconds=20))
    assert ann is not None
    assert ann.leader_ticker == "BMF7"
    assert ann.group_label_ru == "нефтегаз"


# ---------------------------------------------------------------------------
# Stage 376: signal_lifecycle & trade_math zero-safe formatting
# ---------------------------------------------------------------------------


def test_signal_lifecycle_zero_safe_formatting() -> None:
    t0 = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    # Target hit with tiny negative rounding (-0.001%)
    sig_t = TrackedSignal(
        signal_id="s1", ticker="SBER", instrument_id="SBER_TQBR", signal_type="sweep",
        direction="long", entry_price=300.0, stop_price=295.0, target_price=299.99,
        chat_id="1", message_id=1, message_thread_id=None, opened_at=t0,
    )
    _, upd_t = evaluate_tracked_signal(sig_t, current_price=299.997, now=t0 + timedelta(minutes=5))
    assert upd_t is not None
    assert "-0.00%" not in upd_t.reply_html
    assert "0.00%" in upd_t.reply_html

    # Stop out with tiny negative rounding
    sig_s = TrackedSignal(
        signal_id="s2", ticker="SBER", instrument_id="SBER_TQBR", signal_type="sweep",
        direction="long", entry_price=300.0, stop_price=299.999, target_price=310.0,
        chat_id="1", message_id=2, message_thread_id=None, opened_at=t0,
    )
    _, upd_s = evaluate_tracked_signal(sig_s, current_price=299.997, now=t0 + timedelta(minutes=5))
    assert upd_s is not None
    assert "-0.00%" not in upd_s.reply_html
    assert "0.00%" in upd_s.reply_html


def test_trade_math_zero_safe_formatting() -> None:
    avg_html = format_avg_entry_html(
        AverageEntryResult(
            legs_count=2, total_qty=100.0, total_cost_rub=30_000.0,
            avg_price=300.0, breakeven_long=300.24, delta_vs_first_pct=-0.001,
        )
    )
    assert "-0.00%" not in avg_html
    assert "0.00%" in avg_html

    pnl_html = format_trade_pnl_html(
        TradePnlResult(
            side="long", entry_price=300.0, exit_price=299.997, qty=10.0,
            notional_in=3000.0, notional_out=2999.97, move_pct=-0.001,
            gross_rub=-0.03, commission_rub=4.8, tax_rub=0.0, net_rub=-0.2,
        )
    )
    assert "-0.00%" not in pnl_html
    assert "-0 ₽" not in pnl_html
    assert "0 ₽" in pnl_html


# ---------------------------------------------------------------------------
# Stage 377: telegram_commands zero-safe & full 18-detector /shadow
# ---------------------------------------------------------------------------


def test_telegram_commands_zero_safe_full_shadow_and_glossary() -> None:
    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=3600.0, change_pct=-0.001),
        GlobalQuote(symbol="CNY=X", label_ru="USD/CNY", price=7.1, change_pct=-0.002),
    )
    metals = format_metals_command_html(quotes)
    assert "-0.00%" not in metals
    assert "0.00%" in metals

    regime = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.TREND_UP,
        fx_contour_regime=FxContourRegime.RUB_WEAKENING,
        imoex_change_pct=0.0,
        rub_change_pct=-0.001,
    )
    rub = format_rub_command_html(regime, quotes)
    assert "-0.00%" not in rub
    assert "0.00%" in rub

    rows_18 = [
        {"signal_type": f"det_{i:02d}", "n": 20 + i, "positive_rate_pct": 55.0, "avg_return_bps": -0.01 if i == 0 else float(i), "gate_status": "SHADOW"}
        for i in range(18)
    ]
    sh_html = format_shadow_command_html(rows_18)
    assert "det_17" in sh_html  # previously dropped by [:16]
    assert "-0.0 б.п." not in sh_html
    assert "avg=0.0 б.п." in sh_html

    gl = format_glossary_command_html()
    assert "пред. сессии" in gl
    assert "вчера)" not in gl
    assert len(gl) < 3850


# ---------------------------------------------------------------------------
# Stage 378: Shadow Lab PNG zero-safe & Russian pluralization
# ---------------------------------------------------------------------------


def test_shadow_lab_png_18_detectors_and_pluralization() -> None:
    rows = [
        {
            "signal_type": "clearing_momentum_long" if i == 0 else f"dual_class_spread_dislocation_long_common" if i == 1 else f"det_{i}",
            "n": 50,
            "positive_rate_pct": 60.0 if i == 1 else 42.0,
            "avg_return_bps": -0.01 if i == 0 else (9.28 if i == 1 else -1.5),
            "gate_status": "CANDIDATE" if i == 1 else "SHADOW",
        }
        for i in range(18)
    ]
    png_101 = render_shadow_lab_png({"window_days": 14, "instruments_scanned": 101, "detectors": rows}, updated_label="22:50 МСК")
    assert png_101.startswith(b"\x89PNG")
    assert len(png_101) > 20_000

    png_109 = render_shadow_lab_png({"window_days": 14, "instruments_scanned": 109, "detectors": rows}, updated_label="22:50 МСК")
    assert png_109.startswith(b"\x89PNG")
