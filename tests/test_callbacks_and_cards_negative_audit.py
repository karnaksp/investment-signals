"""Negative & regression audit for callbacks, privacy guards, calculators, and cards."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.channel_performance_card import (
    render_channel_performance_png,
)
from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
    BrokerPosition,
    diff_broker_portfolios,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    HorizonBucketSummary,
)
from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth
from tinvest_signal_engine.domain.price_alerts import apply_alert_command
from tinvest_signal_engine.domain.telegram_callbacks import parse_callback_data
from tinvest_signal_engine.domain.text_utils import format_display_ticker


def test_parse_callback_data_rejects_empty_and_invalid_ids() -> None:
    for bad in (
        "",
        "note:del:",
        "alert:del:",
        "note:del:../../etc",
        "alert:del:a" + "b" * 30,
        "chart:",
        "chart:BAD$TICKER",
    ):
        assert parse_callback_data(bad) is None


def test_group_privacy_guard_blocks_personal_nav_callbacks() -> None:
    from tinvest_signal_engine.services import trader_copilot_service as copilot

    for target in ("portfolio", "watch", "journal", "note", "stress"):
        client = MagicMock()
        cb = {
            "id": "cb1",
            "from": {"id": 42, "first_name": "Tester"},
            "data": f"nav:{target}",
            "message": {
                "message_id": 100,
                "chat": {"id": -100999, "type": "supergroup"},
            },
        }
        mock_answer = MagicMock()
        mock_edit_text = MagicMock()
        mock_send_reply = MagicMock()
        with patch(
            "tinvest_signal_engine.services.visual_card_service.build_portfolio_radar_card"
        ) as mock_pf_card:
            copilot._handle_callback_query(
                client=client,
                token="tok",
                cb_query=cb,
                use_case=None,
                answer_callback_query=mock_answer,
                edit_message_text=mock_edit_text,
                send_command_reply=mock_send_reply,
            )
        mock_answer.assert_called()
        assert mock_answer.call_args.kwargs.get("show_alert") is True
        mock_pf_card.assert_not_called()


def test_note_and_alert_delete_on_photo_uses_edit_caption() -> None:
    from tinvest_signal_engine.services import trader_copilot_service as copilot

    fake_rc = MagicMock()
    fake_rc.get.return_value = None
    fake_rc.hgetall.return_value = {}
    fake_rc.hdel.return_value = 1

    for prefix in ("note:del:abc123", "alert:del:abc123"):
        client = MagicMock()
        client.post.return_value = MagicMock(status_code=200)
        cb = {
            "id": "cb-del",
            "from": {"id": 7, "first_name": "Owner"},
            "data": prefix,
            "message": {
                "message_id": 55,
                "photo": [{"file_id": "p1"}],
                "chat": {"id": 7, "type": "private"},
            },
        }
        mock_answer = MagicMock()
        mock_edit_text = MagicMock()
        mock_send_reply = MagicMock()
        with patch(
            "tinvest_signal_engine.services.market_pulse.build_redis_client",
            return_value=fake_rc,
        ):
            copilot._handle_callback_query(
                client=client,
                token="tok",
                cb_query=cb,
                use_case=None,
                answer_callback_query=mock_answer,
                edit_message_text=mock_edit_text,
                send_command_reply=mock_send_reply,
            )
        called_urls = [str(call.args[0]) for call in client.post.call_args_list if call.args]
        assert any("editMessageCaption" in url for url in called_urls)
        mock_edit_text.assert_not_called()


def test_compound_growth_handles_extreme_overflow_safely() -> None:
    res = compute_compound_growth(
        start_rub=1_000_000.0,
        monthly_pct=1000.0,
        months=200,
    )
    assert res is None or math.isfinite(res.final_gross_rub)


def test_price_alert_rejects_non_finite_price() -> None:
    _alerts, msg = apply_alert_command((), "/alert SBER " + "9" * 400, chat_id="1")
    assert "цен" in msg.lower() or "ошиб" in msg.lower() or "формат" in msg.lower()


def test_diff_broker_portfolios_preserves_entry_price_on_close() -> None:
    acct = BrokerAccountInfo(
        account_id="acc1",
        name="Main",
        account_type="broker",
        status="open",
        access_level="read_only",
    )
    pos_prev = BrokerPosition(
        account_id="acc1",
        account_name="Main",
        figi="FIGI1",
        instrument_uid="UID1",
        ticker="SBER",
        name="Sberbank",
        instrument_type="share",
        side="long",
        quantity=10.0,
        average_price=250.0,
        current_price=260.0,
        expected_yield_rub=100.0,
        pnl_pct=4.0,
        market_value_rub=2600.0,
    )
    prev = BrokerPortfolioSnapshot(
        user_id="u1",
        accounts=(acct,),
        positions=(pos_prev,),
        total_value_rub=2600.0,
        cash_rub=0.0,
        expected_yield_rub=100.0,
        synced_at=datetime(2026, 12, 23, 10, 0, tzinfo=UTC).isoformat(),
    )
    curr = BrokerPortfolioSnapshot(
        user_id="u1",
        accounts=(acct,),
        positions=(),
        total_value_rub=2750.0,
        cash_rub=2750.0,
        expected_yield_rub=0.0,
        synced_at=datetime(2026, 12, 23, 11, 0, tzinfo=UTC).isoformat(),
    )
    changes = diff_broker_portfolios(prev, curr)
    assert len(changes) == 1
    assert changes[0].kind == "CLOSED"
    assert changes[0].entry_price == 250.0
    assert changes[0].price == 260.0
    assert changes[0].entry_price != changes[0].price


def test_format_display_ticker_general_perpa() -> None:
    assert format_display_ticker("ETHUSDPERPA") == "ETH/USDPerpa"
    assert format_display_ticker("SOLUSDTPERPA") == "SOL/USDTPerpa"
    assert format_display_ticker("CUSTOMRUBPERPA") == "CUSTOM/RUBPerpa"


def test_channel_performance_card_renders_valid_png() -> None:
    report = ChannelPerformanceReport(
        period_start=date(2026, 12, 22),
        period_end=date(2026, 12, 23),
        total_evaluated=8,
        positive_count=6,
        negative_count=2,
        total_return_pct=1.76,
        avg_positive_return_pct=0.52,
        avg_negative_return_pct=-0.68,
        median_realization_minutes=14.0,
        equity_curve=(0.0, 0.3, 0.1, 0.7, 1.2, 1.76),
        by_horizon=(
            HorizonBucketSummary(
                horizon_seconds=300,
                label="5 мин",
                total_count=3,
                positive_count=2,
                total_return_pct=0.6,
                avg_return_pct=0.2,
            ),
            HorizonBucketSummary(
                horizon_seconds=900,
                label="15 мин",
                total_count=5,
                positive_count=4,
                total_return_pct=1.16,
                avg_return_pct=0.23,
            ),
        ),
        best_signal=None,
        top_signals=(),
        by_type=(),
    )
    png = render_channel_performance_png(report)
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png) > 5_000
