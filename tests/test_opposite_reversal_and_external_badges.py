"""Tests for intraday opposite-signal cancellation, LLM action localization, and external venue/CFTC/SHFE badges."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.redis_commodity_positions import (
    KEY_COMMODITY_POSITIONS_LATEST,
    RedisCommodityPositionsStore,
)
from tinvest_signal_engine.domain.commodity_positions import (
    format_global_commodity_positioning_badge_ru,
)
from tinvest_signal_engine.domain.global_venues import (
    ExternalVenueQuote,
    format_external_venues_badge_ru,
)
from tinvest_signal_engine.domain.signal_horizon import (
    SwingCandidate,
    format_swing_signal_html,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    TrackedSignal,
    build_opposite_reversal_update,
    find_opposite_active_signals,
)
from tinvest_signal_engine.domain.signal_llm import format_llm_verdict_ru
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.signal_locale import build_telegram_html, format_plain_alert_ru


def _tracked(
    *,
    signal_id: str = "sig-1",
    ticker: str = "NGF7",
    direction: str = "long",
    entry: float = 2.79,
    chat_id: str = "-1001",
    message_id: int = 6577,
    thread_id: int | None = 42,
    status: str = "OPEN",
    opened_at: datetime | None = None,
) -> TrackedSignal:
    return TrackedSignal(
        signal_id=signal_id,
        ticker=ticker,
        instrument_id=ticker,
        signal_type="confirmed_impulse_long" if direction == "long" else "ib_sweep_short",
        direction=direction,
        entry_price=entry,
        stop_price=entry * (0.99 if direction == "long" else 1.01),
        target_price=entry * (1.01 if direction == "long" else 0.99),
        chat_id=chat_id,
        message_id=message_id,
        message_thread_id=thread_id,
        opened_at=opened_at or datetime(2026, 12, 29, 12, 0, tzinfo=UTC),
        status=status,
        dynamic_exit_mode=True,
    )


def test_find_opposite_active_signals_filters_correctly() -> None:
    now = datetime(2026, 12, 29, 13, 5, tzinfo=UTC)
    long_ng = _tracked(signal_id="s-long", ticker="NGF7", direction="long", message_id=100, opened_at=now - timedelta(minutes=65))
    short_ng_other_thread = _tracked(signal_id="s-other-thread", ticker="NGF7", direction="long", thread_id=99, message_id=101)
    long_gd = _tracked(signal_id="s-gd", ticker="GDH7", direction="long", message_id=102)
    closed_ng = _tracked(signal_id="s-closed", ticker="NGF7", direction="long", status="CLOSED", message_id=103)
    same_dir = _tracked(signal_id="s-same", ticker="NGF7", direction="short", message_id=104)

    active = [long_ng, short_ng_other_thread, long_gd, closed_ng, same_dir]
    hits = find_opposite_active_signals(
        active,
        ticker="ngf7",
        new_direction="short",
        chat_id="-1001",
        message_thread_id=42,
        exclude_signal_id="new-sig",
    )
    assert [t.signal_id for t in hits] == ["s-long"]

    # Opposite direction (long cancelling short)
    hits_rev = find_opposite_active_signals(
        active,
        ticker="NGF7",
        new_direction="long",
        chat_id="-1001",
        message_thread_id=42,
        exclude_signal_id="new-sig",
    )
    assert [t.signal_id for t in hits_rev] == ["s-same"]

    # Neutral direction returns empty
    assert (
        find_opposite_active_signals(
            active,
            ticker="NGF7",
            new_direction="neutral",
            chat_id="-1001",
            message_thread_id=42,
        )
        == []
    )


def test_build_opposite_reversal_update_formats_ru_reply() -> None:
    opened = datetime(2026, 12, 29, 11, 59, 58, tzinfo=UTC)
    now = opened + timedelta(minutes=65)
    old = _tracked(ticker="NGF7", direction="long", entry=2.79, opened_at=opened)
    closed, upd = build_opposite_reversal_update(
        old, new_direction="short", current_price=2.781, now=now
    )
    assert closed.status == "CLOSED"
    assert upd.kind == "REVERSED"
    assert upd.elapsed_minutes == 65
    assert upd.return_pct == -0.32
    assert "отмена ЛОНГ по обратному сигналу ШОРТ" in upd.reply_html
    assert "2.781" in upd.reply_html
    assert "-0.32%" in upd.reply_html
    assert "65 мин" in upd.reply_html


def test_register_signal_lifecycle_cancels_opposite_and_skips_volatility(monkeypatch) -> None:
    sender = ConfiguredDeliverySender.__new__(ConfiguredDeliverySender)
    fake_store = MagicMock()
    old_long = _tracked(signal_id="old-1", ticker="NGF7", direction="long", entry=2.79, message_id=6577)
    fake_store.list_active.return_value = [old_long]
    fake_store.load_followup_by_message.return_value = None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_signal_lifecycle.RedisSignalLifecycleStore",
        lambda _rc: fake_store,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: object(),
    )

    telegram = MagicMock()
    telegram.last_message_id = 6582
    telegram.chat_id = "-1001"
    telegram.message_thread_id = 42

    # Non-directional volatility detector must NOT cancel active signals or save
    vol_sig = TriggerSignal(
        signal_id="vol-1",
        instrument_id="NGF7",
        ticker="NGF7",
        class_code="SPBFUT",
        alias="NGF7",
        signal_type="volume_spike",
        source_event_type="trade",
        severity=2,
        z_score=3.5,
        metric_value=100.0,
        baseline_value=20.0,
        window_seconds=180,
        summary="vol",
        detected_at=datetime(2026, 12, 29, 13, 5, tzinfo=UTC),
        payload={"price": 2.781, "direction": "short"},
    )
    sender._register_signal_lifecycle(vol_sig, telegram)
    fake_store.remove.assert_not_called()
    fake_store.save.assert_not_called()
    telegram.send_reply.assert_not_called()

    # Directional opposite signal cancels old_long, replies to 6577, and saves new
    short_sig = TriggerSignal(
        signal_id="new-2",
        instrument_id="NGF7",
        ticker="NGF7",
        class_code="SPBFUT",
        alias="NGF7",
        signal_type="ib_sweep_short",
        source_event_type="trade",
        severity=2,
        z_score=2.5,
        metric_value=1.9,
        baseline_value=1.0,
        window_seconds=300,
        summary="short",
        detected_at=datetime(2026, 12, 29, 13, 5, tzinfo=UTC),
        payload={"price": 2.781, "direction": "short"},
    )
    sender._register_signal_lifecycle(short_sig, telegram)
    fake_store.remove.assert_called_once_with("old-1")
    telegram.send_reply.assert_called_once()
    assert telegram.send_reply.call_args.kwargs["reply_to_message_id"] == 6577
    assert "отмена ЛОНГ по обратному сигналу ШОРТ" in telegram.send_reply.call_args.kwargs["text"]
    fake_store.save.assert_called_once()
    saved_tracked = fake_store.save.call_args.args[0]
    assert saved_tracked.signal_id == "new-2"
    assert saved_tracked.direction == "short"


def test_format_llm_verdict_ru_translates_action_enums() -> None:
    assert format_llm_verdict_ru("LONG", "BREAKOUT_FOLLOW") == "ЛОНГ · по пробою"
    assert format_llm_verdict_ru("SHORT", "WAIT_PULLBACK") == "ШОРТ · ждать откат"
    assert format_llm_verdict_ru("LONG", "PULLBACK_ENTRY") == "ЛОНГ · на откате"
    assert format_llm_verdict_ru("SHORT", "SCALP_REVERSAL") == "ШОРТ · контртренд"
    assert format_llm_verdict_ru("LONG", "HOLD") == "ЛОНГ · удержание"


def _sample_quotes() -> tuple[ExternalVenueQuote, ...]:
    return (
        ExternalVenueQuote(
            venue="OANDA",
            symbol="OANDA:NATGASUSD",
            asset_group="energy",
            local_tickers=("NG", "NVTK"),
            label_ru="Газ спот",
            price=3.118,
            change_pct=0.91,
        ),
        ExternalVenueQuote(
            venue="NYMEX",
            symbol="NYMEX:NG1!",
            asset_group="energy",
            local_tickers=("NG", "NVTK"),
            label_ru="NYMEX NG",
            price=2.758,
            change_pct=-7.67,
        ),
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:GC1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="COMEX GC",
            price=3599.8,
            change_pct=-0.09,
        ),
        ExternalVenueQuote(
            venue="SHFE",
            symbol="SHFE:AU1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="SHFE AU",
            price=773.74,
            change_pct=-0.29,
        ),
        ExternalVenueQuote(
            venue="OANDA",
            symbol="OANDA:XAUUSD",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Gold spot",
            price=3590.725,
            change_pct=-0.10,
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC OKX",
            price=48278.5,
            change_pct=-0.01,
            funding_rate_bps=0.304,
        ),
        ExternalVenueQuote(
            venue="BINANCE_TV",
            symbol="BINANCE:BTCUSDT.P",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC Binance",
            price=48278.9,
            change_pct=-1.46,
        ),
        ExternalVenueQuote(
            venue="NASDAQ",
            symbol="NASDAQ:NVDA",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVDA",
            price=141.85,
            change_pct=0.01,
        ),
    )


def test_format_external_venues_badge_ru() -> None:
    quotes = _sample_quotes()

    ng = format_external_venues_badge_ru("NGF7", quotes)
    assert ng.startswith("🌍 Площадки:")
    assert "NYMEX NG1! 2.758 (-7.67%)" in ng
    assert "спот HH 3.118 (+0.91%)" in ng

    gd = format_external_venues_badge_ru("GDH7", quotes)
    assert "COMEX GC1!" in gd
    assert "SHFE AU1!" in gd
    assert "спот 3 590.7" in gd

    btc = format_external_venues_badge_ru("BTCUSDF", quotes, local_price=48405.0)
    assert "OKX 48 278.5" in btc
    assert "фанд. +0.3 б.п." in btc
    assert "базис +26 б.п." in btc
    assert "Binance 48 278.9" in btc

    nvda = format_external_venues_badge_ru("NVDAPERPA", quotes)
    assert "NASDAQ NVDA 141.85 (+0.01%)" in nvda

    assert format_external_venues_badge_ru("SBER", quotes) == ""


def _sample_commodity_payload() -> dict:
    return {
        "trading_day": "2026-12-29",
        "previous_day": "2026-12-28",
        "products": [
            {
                "product": "au",
                "groups": [
                    {
                        "category": "broker_clients",
                        "longs": 224700,
                        "shorts": 107700,
                        "previous_longs": 228200,
                        "previous_shorts": 109500,
                    }
                ],
            }
        ],
        "weekly_markets": [
            {
                "source": "CFTC",
                "commodity": "natural_gas",
                "trading_day": "2026-12-21",
                "groups": [
                    {
                        "category": "managed_money",
                        "longs": 156500,
                        "shorts": 368000,
                        "previous_longs": 148700,
                        "previous_shorts": 387300,
                    }
                ],
            },
            {
                "source": "CFTC",
                "commodity": "gold",
                "trading_day": "2026-12-21",
                "groups": [
                    {
                        "category": "managed_money",
                        "longs": 129300,
                        "shorts": 23600,
                        "previous_longs": 131200,
                        "previous_shorts": 24278,
                    }
                ],
            },
            {
                "source": "CFTC",
                "commodity": "wti",
                "trading_day": "2026-12-21",
                "groups": [
                    {
                        "category": "managed_money",
                        "longs": 150200,
                        "shorts": 140500,
                        "previous_longs": 143000,
                        "previous_shorts": 143600,
                    }
                ],
            },
        ],
    }


def test_format_global_commodity_positioning_badge_ru() -> None:
    payload = _sample_commodity_payload()

    ng_long = format_global_commodity_positioning_badge_ru("NGF7", payload, signal_direction="long")
    assert "CFTC NYMEX (газ, 21.12): фонды нетто шорт -211.5k (Δ+27.1k)" in ng_long
    assert "фонды сокращают шорт" in ng_long

    ng_short = format_global_commodity_positioning_badge_ru("NGF7", payload, signal_direction="short")
    assert "фонды сокращают шорт" in ng_short
    assert "по фондам" not in ng_short

    gd_long = format_global_commodity_positioning_badge_ru("GDH7", payload, signal_direction="long")
    assert "SHFE (29.12): нетто +117.0k (Δ-1.7k)" in gd_long
    assert "CFTC COMEX (золото, 21.12): фонды нетто лонг +105.7k (Δ-1.2k)" in gd_long
    assert "фонды сокращают лонг" in gd_long

    # Brent falls back to CFTC WTI when ICE Brent is absent
    br = format_global_commodity_positioning_badge_ru("BRF7", payload, signal_direction="long")
    assert "CFTC NYMEX (WTI, 21.12)" in br
    assert "по фондам" in br

    assert format_global_commodity_positioning_badge_ru("SBER", payload, signal_direction="long") == ""


def test_redis_commodity_positions_store_roundtrip() -> None:
    store_data: dict[str, str] = {}

    class _FakeRedis:
        def set(self, k: str, v: str, ex: int | None = None) -> None:
            del ex
            store_data[k] = v

        def get(self, k: str) -> bytes | None:
            val = store_data.get(k)
            return val.encode("utf-8") if val is not None else None

    st = RedisCommodityPositionsStore(_FakeRedis())
    payload = _sample_commodity_payload()
    st.save_payload(payload)
    assert KEY_COMMODITY_POSITIONS_LATEST in store_data
    assert st.load_payload() == payload


def test_signal_locale_and_swing_render_external_badges() -> None:
    sig = TriggerSignal(
        signal_id="s1",
        instrument_id="NGF7",
        ticker="NGF7",
        class_code="SPBFUT",
        alias="NGF7",
        signal_type="ib_sweep_short",
        source_event_type="trade",
        severity=2,
        z_score=2.2,
        metric_value=1.9,
        baseline_value=1.0,
        window_seconds=300,
        summary="short",
        detected_at=datetime(2026, 12, 29, 13, 5, tzinfo=UTC),
        payload={
            "direction": "short",
            "external_venues_badge_ru": "🌍 Площадки: NYMEX NG1! 2.758 (-7.67%) · спот HH 3.118 (+0.91%)",
            "global_positioning_badge_ru": "🌎 CFTC NYMEX (газ, 21.12): фонды нетто шорт -211.5k (Δ+27.1k)",
        },
    )
    rendered_html = build_telegram_html(
        sig,
        {"quality_tier": "high"},
        ticker_terminal_url="https://example.com/t",
        instrument_page_url="https://example.com/i",
    )
    assert "🌍 <b>Площадки:</b> NYMEX NG1! 2.758 (-7.67%)" in rendered_html
    assert "🌎 <b>CFTC NYMEX (газ, 21.12):</b> фонды нетто шорт -211.5k" in rendered_html

    rendered_plain = format_plain_alert_ru(
        sig,
        ticker_terminal_url="https://example.com/t",
        instrument_page_url="https://example.com/i",
    )
    assert "🌍 Площадки: NYMEX NG1!" in rendered_plain
    assert "🌎 CFTC NYMEX (газ, 21.12):" in rendered_plain

    cand = SwingCandidate(
        ticker="NGF7",
        instrument_id="NGF7_SPBFUT",
        signal_type="swing_rs_laggard_breakdown_short",
        direction="short",
        entry_low=2.77,
        entry_high=2.79,
        entry_mid=2.78,
        stop_price=2.88,
        tp1_price=2.60,
        tp2_price=2.45,
        daily_atr_pct=3.5,
        potential_pct=11.9,
        risk_reward=2.5,
        confluence_score=80,
        confluence_reasons_ru=("Тест",),
        carry_note_ru="",
        holding_window_ru="3–7 дн.",
        detected_at=datetime(2026, 12, 29, 13, 5, tzinfo=UTC),
    )
    sw_html = format_swing_signal_html(
        cand,
        external_context_ru=(
            "🌍 Площадки: NYMEX NG1! 2.758 (-7.67%)\n"
            "🌎 CFTC NYMEX (газ, 21.12): фонды нетто шорт -211.5k (Δ+27.1k)"
        ),
    )
    assert "🌍 <b>Площадки:</b> NYMEX NG1! 2.758 (-7.67%)" in sw_html
    assert "🌎 <b>CFTC NYMEX (газ, 21.12):</b> фонды нетто шорт -211.5k" in sw_html
