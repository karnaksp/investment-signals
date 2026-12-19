"""Batch 106 tests: /snap signal timestamps, holiday-aware /compass & natural Russian /pos + /paper verbs."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _compass_closed_basis_suffix_ru,
    render_market_compass_png,
    render_ticker_snapshot_png,
)
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.paper_trading import PaperAccount, apply_paper_command
from tinvest_signal_engine.domain.trader_profile import TraderProfile, apply_pos_command

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_compass_closed_basis_suffix_ru_holiday_and_weekend() -> None:
    assert _compass_closed_basis_suffix_ru(date(2026, 12, 16)) == ""
    assert _compass_closed_basis_suffix_ru(date(2026, 12, 19)) == "итоги пятницы"
    assert _compass_closed_basis_suffix_ru(date(2026, 12, 20)) == "итоги пятницы"
    assert _compass_closed_basis_suffix_ru(date(2027, 1, 1)) == "итоги четверга"
    assert _compass_closed_basis_suffix_ru(date(2027, 1, 2)) == "итоги четверга"


def test_render_market_compass_holiday_flat_and_snap_signal_timestamps() -> None:
    snap = MarketRegimeSnapshot(
        captured_at=datetime(2027, 1, 1, 11, 0, tzinfo=timezone.utc),
        session_phase=MoexSessionPhase.CLOSED,
        equity_regime=next(iter(EquityRegime)),
        fx_contour_regime=next(iter(FxContourRegime)),
        imoex_change_pct=0.0,
        rub_change_pct=0.0,
        breadth_advancing_ratio=0.5,
    )
    assert render_market_compass_png(snap, global_quotes=(), updated_label="14:00 МСК").startswith(_PNG_MAGIC)

    t_data = SimpleNamespace(
        ticker="SBER",
        display_name="Сбербанк",
        sector="Финансы",
        session_label="Биржа закрыта",
        last_price=270.54,
        change_pct=0.19,
        change_5m_pct=0.0,
        pdh=274.69,
        pdl=270.00,
        prev_close=270.02,
        in_watchlist=True,
        position_side="long",
        position_entry=270.54,
        position_pnl_pct=0.0,
        alert_summaries=(),
        recent_news=(),
        recent_signals=(
            SimpleNamespace(signal_type="trade_rate_spike", delivered_at_msk="14:10", best_return_pct=None),
            SimpleNamespace(signal_type="trade_rate_spike", delivered_at_msk="15:25", best_return_pct=0.42),
        ),
    )
    assert render_ticker_snapshot_png(t_data, updated_label="23:45 МСК").startswith(_PNG_MAGIC)

    vc_src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert 'prefix = f"{ts} · " if ts else "Сигнал: "' in vc_src


def test_pos_and_paper_natural_russian_and_english_verbs() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.0},
        "NGZ6_SPBFUT": {"last": 3.6},
        "GAZP_TQBR": {"last": 130.0},
        "LKOH_TQBR": {"last": 6500.0},
        "GDH7_SPBFUT": {"last": 3700.0},
    }
    prof = TraderProfile()
    prof, _ = apply_pos_command(prof, "купить SBER 270", moex_prices=prices)
    assert any(p.ticker == "SBER" and p.side == "long" for p in prof.positions)
    prof, _ = apply_pos_command(prof, "продать NGZ6 3.6", moex_prices=prices)
    assert any(p.ticker == "NGZ6" and p.side == "short" for p in prof.positions)
    prof, _ = apply_pos_command(prof, "buy GAZP 130", moex_prices=prices)
    assert any(p.ticker == "GAZP" and p.side == "long" for p in prof.positions)
    prof, _ = apply_pos_command(prof, "sell LKOH 6500", moex_prices=prices)
    assert any(p.ticker == "LKOH" and p.side == "short" for p in prof.positions)
    prof, _ = apply_pos_command(prof, "закрыть SBER", moex_prices=prices)
    assert not any(p.ticker == "SBER" for p in prof.positions)

    acc = PaperAccount(user_id="u1", user_name="Trader")
    acc, _ = apply_paper_command(acc, "купить SBER 100000", moex_prices=prices)
    assert any(p.ticker == "SBER" and p.side == "long" for p in acc.positions)
    acc, _ = apply_paper_command(acc, "продать GDH7 150000", moex_prices=prices)
    assert any(p.ticker == "GDH7" and p.side == "short" for p in acc.positions)
    acc, _ = apply_paper_command(acc, "закрыть SBER", moex_prices=prices)
    assert not any(p.ticker == "SBER" for p in acc.positions)
    acc, reset_msg = apply_paper_command(acc, "сброс", moex_prices=prices)
    assert "сброшен" in reset_msg and not acc.positions
