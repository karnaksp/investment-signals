"""Unit tests for Stage 4 price/level alerts, trade journal, and anti-tilt guard."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.price_alerts import (
    apply_alert_command,
    evaluate_alert_trigger,
    format_triggered_alert_html,
)
from tinvest_signal_engine.domain.trade_journal import (
    build_closed_trade,
    compute_journal_stats,
    detect_anti_tilt_warning,
    format_journal_html,
)


def test_price_and_level_alerts_lifecycle() -> None:
    alerts, msg = apply_alert_command((), "SBER > 305", chat_id="-1001", thread_id=42)
    assert len(alerts) == 1
    assert alerts[0].ticker == "SBER"
    assert alerts[0].condition == "gt"
    assert "305" in msg

    alerts, _ = apply_alert_command(alerts, "MXH7 pdh", chat_id="-1001", thread_id=42)
    assert len(alerts) == 2

    prices = {"SBER_TQBR": {"last": 306.0}, "MXH7_SPBFUT": {"last": 227000.0}}
    levels = {"MXH7_SPBFUT": {"pdh": 226800.0, "pdl": 222875.0}}
    hit1, px1, ref1 = evaluate_alert_trigger(alerts[0], moex_prices=prices, moex_levels=levels)
    assert hit1 is True
    assert px1 == 306.0
    assert ref1 == 305.0
    assert "SBER" in format_triggered_alert_html(alerts[0], current_price=px1, ref_level=ref1)

    hit2, _, _ = evaluate_alert_trigger(alerts[1], moex_prices=prices, moex_levels=levels)
    assert hit2 is True

    rem, del_msg = apply_alert_command(alerts, f"del {alerts[0].alert_id}", chat_id="-1001")
    assert len(rem) == 1
    assert "удалён" in del_msg

    cleared, _ = apply_alert_command(rem, "clear", chat_id="-1001")
    assert cleared == ()


def test_trade_journal_stats_and_anti_tilt_warning() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    t1 = build_closed_trade(ticker="SBER", side="long", entry_price=300, exit_price=309, opened_at=now.isoformat(), closed_at=now - timedelta(hours=3))
    t2 = build_closed_trade(ticker="GAZP", side="short", entry_price=140, exit_price=142.8, opened_at=now.isoformat(), closed_at=now - timedelta(hours=2))
    t3 = build_closed_trade(ticker="GDH7", side="long", entry_price=2800, exit_price=2772, opened_at=now.isoformat(), closed_at=now - timedelta(hours=1))
    t4 = build_closed_trade(ticker="NGZ6", side="long", entry_price=3.8, exit_price=3.724, opened_at=now.isoformat(), closed_at=now)

    stats = compute_journal_stats((t1, t2, t3, t4), days=30, now=now)
    assert stats["count"] == 4
    assert float(stats["win_rate"]) == 25.0  # type: ignore[arg-type]
    warn = detect_anti_tilt_warning((t1, t2, t3, t4), now=now)
    assert warn is not None
    assert "Анти-тильт" in warn
    html_out = format_journal_html((t1, t2, t3, t4), days=30, now=now)
    assert "Profit Factor" in html_out
    assert "Анти-тильт" in html_out
