"""Batch 103 tests: 100% collision-free visual card headers + premarket/evening recap polish."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from tinvest_signal_engine.adapters.visual_cards import (
    render_atr_plan_png,
    render_fee_breakdown_png,
    render_kelly_card_png,
    render_margin_carry_png,
    render_position_size_png,
    render_trade_journal_png,
    render_weekly_scorecard_png,
)
from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.risk_calculator import compute_position_size
from tinvest_signal_engine.domain.weekly_scorecard import WeeklyScorecardData
from tinvest_signal_engine.services import evening_recap_worker, premarket_briefing_worker

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_static_guard_all_render_png_headers_clamp_dynamic_titles() -> None:
    lines = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8").splitlines()
    fns: list[tuple[str, int, int]] = []
    cur_name = ""
    cur_start = 0
    for idx, line in enumerate(lines, 1):
        if line.startswith("def render_"):
            if cur_name:
                fns.append((cur_name, cur_start, idx - 1))
            cur_name = line.split("(")[0].replace("def ", "")
            cur_start = idx
    if cur_name:
        fns.append((cur_name, cur_start, len(lines)))

    violations: list[str] = []
    for name, s, e in fns:
        header = lines[s - 1 : min(e, s + 60)]
        has_right_pill = any("w - 40" in ln for ln in header)
        if not has_right_pill:
            continue
        for off, ln in enumerate(header):
            if (
                ("draw.text((40, 2" in ln or "draw.text((40, 3" in ln)
                and "{" in ln
                and "_clamp_text" not in ln
                and "headline_fit" not in ln
            ):
                violations.append(f"{name}:L{s + off}: {ln.strip()}")

    assert not violations, "Unclamped dynamic header(s) found:\n" + "\n".join(violations)


def test_seven_hardened_cards_render_cleanly_with_long_titles() -> None:
    sc = WeeklyScorecardData(
        user_name="VeryLongTelegramTraderHandle_MOEX26",
        period_label="13 дек – 19 дек 2026",
        journal_trades=5,
        journal_win_rate_pct=60.0,
        journal_total_pct=2.45,
        paper_equity_rub=1_018_000.0,
        paper_return_pct=1.80,
        paper_rank_label="Топ-20%",
        game_points=42,
        quiz_accuracy_pct=75.0,
        bet_streak=3,
        active_alerts=2,
        watchlist_count=8,
        verdict_line="Отличная дисциплина на этой неделе.",
    )
    assert render_weekly_scorecard_png(sc).startswith(_PNG_MAGIC)

    atr = compute_atr_stop_plan("SUPERLONGTICKER_TQBR", 298.5, [2.1, 2.4, 1.9, 2.8, 2.2])
    assert render_atr_plan_png(atr, updated_label="23:35 МСК").startswith(_PNG_MAGIC)

    mc = compute_margin_carry(notional_rub=500_000.0, leverage=3.5, annual_rate_pct=22.0)
    assert mc is not None
    assert render_margin_carry_png(mc, updated_label="23:35 МСК").startswith(_PNG_MAGIC)

    kel = compute_kelly(
        win_rate_pct=55.0,
        avg_win_pct=2.2,
        avg_loss_pct=1.1,
        source_label="ОченьДлинноеНазваниеСтратегииMOEX",
    )
    assert kel is not None
    assert render_kelly_card_png(kel, updated_label="23:35 МСК").startswith(_PNG_MAGIC)

    plan, _ = compute_position_size(
        ticker="SUPERLONGTICKER",
        entry_price=298.5,
        stop_token="292.0",
        risk_rub=5000.0,
    )
    assert plan is not None
    assert render_position_size_png(plan, updated_label="23:35 МСК").startswith(_PNG_MAGIC)

    fb = compute_moex_fee_breakdown(
        label="ОченьДлинныйТикерФьючерсаFORTS",
        entry_price=298.5,
        qty=100,
    )
    assert fb is not None
    assert render_fee_breakdown_png(fb, updated_label="23:35 МСК").startswith(_PNG_MAGIC)

    trades = [
        SimpleNamespace(
            ticker="SBER",
            side="long",
            pnl_pct=1.45,
            entry_price=295.0,
            exit_price=299.3,
            opened_at=datetime(2026, 12, 18, 8, 0, tzinfo=timezone.utc),
            closed_at=datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc),
        ),
    ]
    assert render_trade_journal_png(trades, days=365, updated_label="23:35 МСК").startswith(_PNG_MAGIC)


def test_evening_recap_weekend_levels_label_and_html_escape() -> None:
    prices = {"SBER_TQBR": {"last": 298.5, "change_pct": 0.6}}
    levels = {"SBER_TQBR": {"pdh": 302.0, "pdl": 296.0}}

    _, sat_cap = evening_recap_worker.build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=3,
        date_label="19.12.2026",
    )
    assert "Уровни пред. сессии:" in sat_cap
    assert "Уровни на вечерку:" not in sat_cap

    _, fri_cap = evening_recap_worker.build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=3,
        date_label="18.12.2026",
    )
    assert "Уровни на вечерку:" in fri_cap

    _, esc_cap = evening_recap_worker.build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=0,
        date_label="19.12 <test>",
    )
    assert "&lt;test&gt;" in esc_cap
    assert "<test>" not in esc_cap


def test_premarket_briefing_usd_prefix_and_4096_safe_truncation() -> None:
    fake_ctx = SimpleNamespace(
        trading_date="2026-12-21",
        brent_price=64.35,
        brent_change_pct=-1.2,
        gold_price=4359.70,
        gold_change_pct=0.45,
        asia_sentiment="Нейтрально",
        us_futures_sentiment="Смешанно",
        corporate_events=(),
        macro_events=(),
        overnight_news=(),
    )
    with (
        patch.object(premarket_briefing_worker, "build_premarket_context", return_value=fake_ctx),
        patch.object(premarket_briefing_worker, "get_global_llm_service", return_value=None),
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=None),
    ):
        out = premarket_briefing_worker.run_premarket_briefing(preview=False, send=False)
    assert out is not None
    assert "<b>Brent:</b> $64.35 (-1.20%)" in out
    assert "<b>Золото:</b> $4359.70 (+0.45%)" in out

    # Overflow truncation guard via _safe_truncate_html
    class _FakeRedis:
        def get(self, key: str) -> str | None:
            if key == "market:moex:levels":
                return '{"SBER_TQBR": {"pdh": 302.0, "pdl": 296.0}}'
            return None

    fake_llm_result = SimpleNamespace()
    with (
        patch.object(premarket_briefing_worker, "build_premarket_context", return_value=fake_ctx),
        patch.object(
            premarket_briefing_worker,
            "get_global_llm_service",
            return_value=SimpleNamespace(generate_premarket_briefing=lambda _: fake_llm_result),
        ),
        patch.object(
            premarket_briefing_worker,
            "format_premarket_briefing_html",
            return_value="<b>Обзор</b>\n" + ("<i>" + ("текст " * 800) + "</i>"),
        ),
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=_FakeRedis()),
        patch(
            "tinvest_signal_engine.adapters.redis_trader_profile.RedisTraderProfileStore",
            return_value=SimpleNamespace(load=lambda: SimpleNamespace(watchlist=())),
        ),
    ):
        long_out = premarket_briefing_worker.run_premarket_briefing(preview=False, send=False)
    assert long_out is not None
    assert len(long_out) <= 4096
    assert "</i>" in long_out
