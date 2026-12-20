"""Batch 107 tests: canonical /note lookup, unified neutral-zero visual helpers & anti-tilt pluralization."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_BG,
    _GREEN_DARK,
    _MUTED,
    _PILL_BG,
    _RED_BG,
    _RED_DARK,
    _sign_fg,
    _sign_pill,
    render_paper_portfolio_png,
    render_portfolio_stress_png,
    render_ticker_snapshot_png,
    render_trade_journal_png,
)
from tinvest_signal_engine.domain.paper_trading import PaperAccount
from tinvest_signal_engine.domain.trade_journal import (
    ClosedTrade,
    detect_anti_tilt_warning,
)
from tinvest_signal_engine.domain.trader_notes import _lookup_note_quote

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_lookup_note_quote_canonical_only() -> None:
    prices_expired = {"SiZ5_SPBFUT": {"last": 90000.0, "change_pct": 0.5}}
    assert _lookup_note_quote("Si цель 92000", prices_expired) is None

    prices_curve = {
        "BMF7_SPBFUT": {"last": 64.5, "change_pct": 1.2},
        "BMG7_SPBFUT": {"last": 61.0, "change_pct": -0.4},
    }
    assert _lookup_note_quote("BR пробой 65", prices_curve) == (64.5, 1.2)
    assert _lookup_note_quote("IN progress", prices_curve) is None
    assert _lookup_note_quote("НА уровне 270", prices_curve) is None


def test_sign_fg_and_sign_pill_neutral_on_zero() -> None:
    assert _sign_fg(0.0) == _MUTED
    assert _sign_fg(-0.001) == _MUTED
    assert _sign_fg(0.001) == _MUTED
    assert _sign_fg(1.25) == (*_GREEN_DARK, 255)
    assert _sign_fg(-1.25) == (*_RED_DARK, 255)

    assert _sign_pill(0.0) == (_PILL_BG, _MUTED)
    assert _sign_pill(-0.001) == (_PILL_BG, _MUTED)
    assert _sign_pill(0.001) == (_PILL_BG, _MUTED)
    assert _sign_pill(1.25) == (_GREEN_BG, (*_GREEN_DARK, 255))
    assert _sign_pill(-1.25) == (_RED_BG, (*_RED_DARK, 255))


def test_neutral_zero_cards_render_cleanly() -> None:
    snap = SimpleNamespace(
        ticker="SBER",
        display_name="Сбербанк",
        sector="Финансы",
        session_label="Биржа закрыта",
        last_price=270.0,
        change_pct=0.0,
        change_5m_pct=0.0,
        pdh=274.0,
        pdl=268.0,
        prev_close=270.0,
        in_watchlist=False,
        alert_summaries=(),
        recent_news=(),
        recent_signals=(),
    )
    assert render_ticker_snapshot_png(snap, updated_label="23:55 МСК").startswith(_PNG_MAGIC)

    now = datetime.now(tz=UTC).isoformat()
    trades = [
        ClosedTrade("SBER", "long", 270.0, 270.0, 0.0, now, now),
    ]
    assert render_trade_journal_png(trades, days=30, updated_label="23:55 МСК").startswith(_PNG_MAGIC)

    acc = PaperAccount(user_id="u1", user_name="Trader")
    assert render_paper_portfolio_png(acc, moex_prices={}, all_accounts={"u1": acc}, updated_label="23:55 МСК").startswith(_PNG_MAGIC)

    stress_res = SimpleNamespace(
        total_notional_rub=100_000.0,
        weighted_beta=1.0,
        dominant_sector="Финансы",
        dominant_sector_pct=100.0,
        concentration_warning="",
        scenarios=(
            SimpleNamespace(shock_pct=0.0, pnl_rub=0.0, pnl_pct=0.0),
            SimpleNamespace(shock_pct=-5.0, pnl_rub=-5000.0, pnl_pct=-5.0),
        ),
    )
    assert render_portfolio_stress_png(stress_res, updated_label="23:55 МСК").startswith(_PNG_MAGIC)


def test_anti_tilt_russian_pluralization() -> None:
    now = datetime.now(tz=UTC)
    losses = [
        ClosedTrade("SBER", "long", 270.0, 265.0, -1.85, (now - timedelta(minutes=30)).isoformat(), (now - timedelta(minutes=i)).isoformat())
        for i in range(5, 0, -1)
    ]
    msg3 = detect_anti_tilt_warning(losses, now=now, streak_threshold=3)
    assert msg3 is not None
    assert "3 убыточных закрытия подряд" in msg3

    msg5 = detect_anti_tilt_warning(losses, now=now, streak_threshold=5)
    assert msg5 is not None
    assert "5 убыточных закрытий подряд" in msg5

    msg1 = detect_anti_tilt_warning(losses, now=now, streak_threshold=1)
    assert msg1 is not None
    assert "1 убыточное закрытие подряд" in msg1
