"""Unit tests for the weekly Friday 23:00 MSK SWING Telegram dashboard."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest
from dagster import DefaultScheduleStatus
from PIL import Image

from tinvest_signal_engine.adapters.swing_dashboard_card import (
    TelegramSwingDashboardPublisher,
    render_swing_dashboard_caption,
    render_swing_dashboard_png,
)
from tinvest_signal_engine.domain.swing_dashboard import (
    build_swing_weekly_dashboard_report,
)
from tinvest_signal_engine.domain.swing_lifecycle import SwingOutcomeRecord
from tinvest_signal_engine.services.swing_dashboard_service import (
    resolve_swing_dashboard_target,
    run_swing_weekly_dashboard,
)


def _make_record(
    signal_id: str,
    *,
    ticker: str = "SBER",
    instrument_id: str | None = None,
    signal_type: str = "swing_fosback_nvi_pvi_short",
    direction: str = "short",
    entry_price: float = 100.0,
    status: str = "OPEN",
    tp1_hit: bool = False,
    exit_price: float = 0.0,
    realized_return_pct: float = 0.0,
    mfe_pct: float = 2.5,
    mae_pct: float = -1.0,
    holding_hours: float = 12.0,
    opened_at: datetime,
    closed_at: datetime | None = None,
) -> SwingOutcomeRecord:
    return SwingOutcomeRecord(
        signal_id=signal_id,
        ticker=ticker,
        instrument_id=instrument_id or f"{ticker}_TQBR",
        signal_type=signal_type,
        direction=direction,
        entry_price=entry_price,
        stop_price=entry_price * (0.95 if direction == "long" else 1.05),
        tp1_price=entry_price * (1.05 if direction == "long" else 0.95),
        tp2_price=entry_price * (1.10 if direction == "long" else 0.90),
        potential_pct=10.0,
        confluence_score=3,
        opened_at=opened_at,
        status=status,
        tp1_hit=tp1_hit,
        exit_price=exit_price,
        realized_return_pct=realized_return_pct,
        mfe_pct=mfe_pct,
        mae_pct=mae_pct,
        holding_hours=holding_hours,
        closed_at=closed_at,
        updated_at=closed_at or opened_at,
        message_id=101,
    )


def test_build_report_filters_7d_and_computes_realized_and_mtm() -> None:
    as_of = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
    records = [
        # Closed inside 7d (win)
        _make_record(
            "s1",
            ticker="GAZP",
            direction="long",
            signal_type="swing_squeeze_long",
            status="TP2_HIT",
            tp1_hit=True,
            exit_price=110.0,
            realized_return_pct=10.0,
            mfe_pct=11.0,
            mae_pct=-0.5,
            holding_hours=48.0,
            opened_at=as_of - timedelta(days=5),
            closed_at=as_of - timedelta(days=2),
        ),
        # Closed inside 7d (loss)
        _make_record(
            "s2",
            ticker="VTBR",
            direction="short",
            signal_type="swing_fosback_nvi_pvi_short",
            status="STOPPED_OUT",
            tp1_hit=False,
            exit_price=104.0,
            realized_return_pct=-4.0,
            mfe_pct=0.8,
            mae_pct=-4.0,
            holding_hours=10.0,
            opened_at=as_of - timedelta(days=3),
            closed_at=as_of - timedelta(days=2),
        ),
        # Open inside 7d with live price (long +5%)
        _make_record(
            "s3",
            ticker="SBER",
            direction="long",
            status="OPEN",
            entry_price=200.0,
            opened_at=as_of - timedelta(days=1),
        ),
        # Open inside 7d with live price (short +3%)
        _make_record(
            "s4",
            ticker="LKOH",
            direction="short",
            status="TP1_BREAKEVEN",
            tp1_hit=True,
            entry_price=1000.0,
            opened_at=as_of - timedelta(days=2),
        ),
        # Closed 10d ago — must be excluded from 7d window
        _make_record(
            "old1",
            ticker="ROSN",
            direction="long",
            status="TP2_HIT",
            tp1_hit=True,
            realized_return_pct=20.0,
            opened_at=as_of - timedelta(days=15),
            closed_at=as_of - timedelta(days=10),
        ),
    ]
    live_prices = {
        "SBER_TQBR": {"last": 210.0},
        "LKOH_TQBR": {"last": 970.0},
    }
    report = build_swing_weekly_dashboard_report(
        records,
        as_of=as_of,
        lookback_days=7,
        live_prices=live_prices,
    )
    assert report.total_count == 4
    assert report.closed_count == 2
    assert report.open_count == 2
    assert report.has_realized is True
    assert report.positive_count == 1
    assert report.negative_count == 1
    assert report.win_rate_pct == 50.0
    assert report.tp1_rate_pct == 50.0
    assert report.realized_return_pct == 6.0
    assert report.avg_return_pct == 3.0
    assert report.open_mtm_priced_count == 2
    assert report.open_mtm_total_pct == 8.0
    assert report.open_mtm_avg_pct == 4.0
    assert report.open_positive_count == 2
    assert report.best_trade is not None
    assert report.best_trade.ticker == "GAZP"
    assert report.equity_curve == (0.0, 10.0, 6.0) or report.equity_curve == (0.0, -4.0, 6.0)


def test_build_report_empty_and_open_only() -> None:
    as_of = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
    empty = build_swing_weekly_dashboard_report([], as_of=as_of, lookback_days=7)
    assert empty.total_count == 0
    assert empty.has_realized is False
    assert empty.best_trade is None
    assert empty.equity_curve == (0.0,)

    open_rec = _make_record(
        "o1",
        ticker="NVTK",
        direction="long",
        status="OPEN",
        entry_price=100.0,
        opened_at=as_of - timedelta(days=1),
    )
    open_report = build_swing_weekly_dashboard_report(
        [open_rec],
        as_of=as_of,
        lookback_days=7,
        live_prices={"NVTK_TQBR": {"last": 103.5}},
    )
    assert open_report.has_realized is False
    assert open_report.open_count == 1
    assert open_report.open_mtm_total_pct == 3.5
    assert open_report.best_trade is not None
    assert open_report.best_trade.ticker == "NVTK"


def test_render_png_and_caption_for_closed_open_and_empty() -> None:
    as_of = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
    closed_rec = _make_record(
        "c1",
        ticker="SBER",
        direction="long",
        status="TRAILING_EXIT",
        tp1_hit=True,
        exit_price=106.0,
        realized_return_pct=6.0,
        opened_at=as_of - timedelta(days=4),
        closed_at=as_of - timedelta(days=1),
    )
    open_rec = _make_record(
        "o1",
        ticker="GAZP",
        direction="short",
        status="OPEN",
        entry_price=150.0,
        opened_at=as_of - timedelta(days=1),
    )
    for records, prices in (
        ([closed_rec, open_rec], {"GAZP_TQBR": {"last": 147.0}}),
        ([open_rec], {"GAZP_TQBR": {"last": 147.0}}),
        ([], {}),
    ):
        rep = build_swing_weekly_dashboard_report(records, as_of=as_of, live_prices=prices)
        png = render_swing_dashboard_png(rep)
        assert len(png) > 10_000
        with Image.open(BytesIO(png)) as img:
            assert img.format == "PNG"
            assert img.width == 1080
            assert img.height > 400
        caption = render_swing_dashboard_caption(rep)
        assert len(caption) <= 1024
        assert "SWING" in caption


def test_publisher_requires_swing_thread_and_falls_back_on_400() -> None:
    as_of = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
    report = build_swing_weekly_dashboard_report([], as_of=as_of)

    with pytest.raises(ValueError, match="SWING_TELEGRAM_MESSAGE_THREAD_ID"):
        TelegramSwingDashboardPublisher(
            bot_token="tok",
            chat_id="-100123",
            message_thread_id=None,
        )
    with pytest.raises(ValueError, match="SWING_TELEGRAM_MESSAGE_THREAD_ID"):
        TelegramSwingDashboardPublisher(
            bot_token="tok",
            chat_id="-100123",
            message_thread_id=0,
        )

    resp_400 = MagicMock(status_code=400, text='{"description":"bad html"}')
    resp_400.json.return_value = {"description": "bad html"}
    resp_ok = MagicMock(status_code=200)
    resp_ok.json.return_value = {"ok": True, "result": {"message_id": 777}}
    client = MagicMock()
    client.post.side_effect = [resp_400, resp_ok]

    pub = TelegramSwingDashboardPublisher(
        bot_token="tok",
        chat_id="-100123",
        message_thread_id=5555,
        client=client,
    )
    mid = pub.publish(report)
    assert mid == 777
    assert client.post.call_count == 2
    first_data = client.post.call_args_list[0].kwargs["data"]
    second_data = client.post.call_args_list[1].kwargs["data"]
    assert first_data["message_thread_id"] == "5555"
    assert first_data["parse_mode"] == "HTML"
    assert second_data["message_thread_id"] == "5555"
    assert "parse_mode" not in second_data


def test_resolve_swing_dashboard_target_never_uses_intraday_thread(tmp_path) -> None:
    env = {
        "TELEGRAM_BOT_TOKEN": "tok",
        "TELEGRAM_CHAT_ID": "-100999",
        "TELEGRAM_MESSAGE_THREAD_ID": "1111",
    }
    missing = tmp_path / "does-not-exist"
    with patch.dict("os.environ", env, clear=True):
        with patch("tinvest_signal_engine.config.load_secret", return_value=None):
            tok, chat, tid = resolve_swing_dashboard_target(thread_secret_file=missing)
    assert (tok, chat, tid) == (None, None, None)

    thread_file = tmp_path / "swing-thread-id"
    thread_file.write_text("4321\n", encoding="utf-8")
    with patch.dict("os.environ", env, clear=True):
        with patch("tinvest_signal_engine.config.load_secret", return_value=None):
            tok, chat, tid = resolve_swing_dashboard_target(thread_secret_file=thread_file)
    assert tok == "tok"
    assert chat == "-100999"
    assert tid == 4321


def test_run_service_dry_run_fallback_and_live_publish(tmp_path) -> None:
    as_of = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
    old_rec = _make_record(
        "f1",
        ticker="YDEX",
        direction="long",
        status="TP2_HIT",
        tp1_hit=True,
        realized_return_pct=12.5,
        opened_at=as_of - timedelta(days=14),
        closed_at=as_of - timedelta(days=10),
    )
    store = MagicMock()
    store.load_recent_outcomes.side_effect = [(), (old_rec,)]
    rc = MagicMock()
    rc.get.return_value = json.dumps({"YDEX_TQBR": {"last": 4000.0}}).encode()
    out_png = tmp_path / "swing_preview.png"

    rep = run_swing_weekly_dashboard(
        dry_run=True,
        as_of=as_of,
        lookback_days=7,
        fallback_days=30,
        output_path=out_png,
        store=store,
        redis_client=rc,
    )
    assert rep.used_fallback is True
    assert rep.lookback_days == 30
    assert rep.total_count == 1
    assert out_png.is_file()
    assert out_png.stat().st_size > 10_000

    store_live = MagicMock()
    store_live.load_recent_outcomes.return_value = (old_rec,)
    pub = MagicMock()
    pub._message_thread_id = 3476
    pub.publish.return_value = 999
    with patch(
        "tinvest_signal_engine.services.swing_dashboard_service.track_published_topic_post"
    ) as track_mock:
        run_swing_weekly_dashboard(
            dry_run=False,
            as_of=as_of,
            lookback_days=30,
            fallback_days=30,
            store=store_live,
            redis_client=rc,
            publisher=pub,
        )
    pub.publish.assert_called_once()
    track_mock.assert_called_once()
    assert track_mock.call_args.kwargs["thread_id"] == 3476
    assert track_mock.call_args.kwargs["category"] == "briefing"


def test_dagster_registration_in_both_defs() -> None:
    from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs

    for mod in (futures_orchestration_defs, orchestration_defs):
        defs = mod.defs
        job_names = {j.name for j in defs.jobs}
        assert "swing_weekly_dashboard_job" in job_names
        schedules = {s.name: s for s in defs.schedules}
        assert "swing_weekly_dashboard" in schedules
        sched = schedules["swing_weekly_dashboard"]
        assert sched.cron_schedule == "0 23 * * 5"
        assert sched.execution_timezone == "Europe/Moscow"
        assert sched.default_status == DefaultScheduleStatus.RUNNING
