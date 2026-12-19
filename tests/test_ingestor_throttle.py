from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone

from types import SimpleNamespace

from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.models import NormalizedEvent
from tinvest_signal_engine.services.ingestor import _raw_orderbook_should_skip, _should_publish


def _settings(interval_ms: int) -> RuntimeSettings:
    return replace(
        RuntimeSettings.from_env(service_name="ingestor"),
        ingestor_orderbook_min_interval_ms=interval_ms,
    )


def _event(event_type: str, ts: datetime) -> NormalizedEvent:
    return NormalizedEvent(
        event_id=f"{event_type}-{ts.timestamp()}",
        event_type=event_type,
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber_tqbr",
        figi="BBG004730N88",
        uid="uid-sber",
        lot=1,
        source_time=ts,
        received_at=ts,
        payload={},
    )


def test_orderbook_throttle_limits_per_instrument_publish_rate() -> None:
    settings = _settings(1000)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    last: dict[tuple[str, str], float] = {}

    assert _should_publish(_event("orderbook", start), settings, last) is True
    assert (
        _should_publish(
            _event("orderbook", start + timedelta(milliseconds=500)),
            settings,
            last,
        )
        is False
    )
    assert (
        _should_publish(
            _event("orderbook", start + timedelta(milliseconds=1000)),
            settings,
            last,
        )
        is True
    )


def test_orderbook_throttle_does_not_limit_trades() -> None:
    settings = _settings(1000)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    last: dict[tuple[str, str], float] = {}

    assert _should_publish(_event("trade", start), settings, last) is True
    assert (
        _should_publish(
            _event("trade", start + timedelta(milliseconds=1)),
            settings,
            last,
        )
        is True
    )


def test_raw_orderbook_fast_path_skips_before_normalization() -> None:
    settings = _settings(1000)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    last: dict[tuple[str, str], float] = {}
    msg1 = SimpleNamespace(orderbook=SimpleNamespace(instrument_id="BBG004730N88", time=start))
    msg2 = SimpleNamespace(
        orderbook=SimpleNamespace(instrument_id="BBG004730N88", time=start + timedelta(milliseconds=400))
    )
    msg3 = SimpleNamespace(
        orderbook=SimpleNamespace(instrument_id="BBG004730N88", time=start + timedelta(milliseconds=1100))
    )
    trade_msg = SimpleNamespace(orderbook=None, trade=object())

    assert _raw_orderbook_should_skip(msg1, settings, last) is False
    assert _raw_orderbook_should_skip(msg2, settings, last) is True
    assert _raw_orderbook_should_skip(msg3, settings, last) is False
    assert _raw_orderbook_should_skip(trade_msg, settings, last) is False


def test_normalize_stream_message_drops_one_sided_orderbook() -> None:
    from tinvest_signal_engine.services.ingestor import normalize_stream_message

    class _FakeRegistry:
        def resolve(self, **_kw):
            return None

    start = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    level = {"price": {"units": 100, "nano": 0}, "quantity": 5}

    empty_bids = SimpleNamespace(
        trade=None, last_price=None, trading_status=None, candle=None, open_interest=None,
        orderbook={"instrument_uid": "u1", "figi": "f1", "bids": [], "asks": [level], "time": start},
    )
    empty_asks = SimpleNamespace(
        trade=None, last_price=None, trading_status=None, candle=None, open_interest=None,
        orderbook={"instrument_uid": "u1", "figi": "f1", "bids": [level], "asks": [], "time": start},
    )
    valid = SimpleNamespace(
        trade=None, last_price=None, trading_status=None, candle=None, open_interest=None,
        orderbook={"instrument_uid": "u1", "figi": "f1", "bids": [level], "asks": [level], "time": start},
    )
    reg = _FakeRegistry()
    assert normalize_stream_message(empty_bids, reg) is None
    assert normalize_stream_message(empty_asks, reg) is None
    ev = normalize_stream_message(valid, reg)
    assert ev is not None
    assert ev.event_type == "orderbook"
    assert len(ev.payload["bids"]) == 1 and len(ev.payload["asks"]) == 1
