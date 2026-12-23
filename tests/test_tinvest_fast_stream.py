"""Unit tests for Stage 9 fail-safe raw protobuf orderbook throttle."""

from __future__ import annotations

from threading import Event
from types import SimpleNamespace

from tinvest_signal_engine.adapters.tinvest_fast_stream import iter_market_data_fast


class _FakeRawResponse:
    def __init__(self, payload_name: str, obj: object) -> None:
        self._payload_name = payload_name
        setattr(self, payload_name, obj)

    def WhichOneof(self, _name: str) -> str:  # noqa: N802
        return self._payload_name


def test_iter_market_data_fast_falls_back_for_simple_iterables() -> None:
    items = ["a", "b", "c"]
    assert list(iter_market_data_fast(items, orderbook_min_interval_ms=1000)) == items


def test_iter_market_data_fast_skips_orderbook_before_conversion(monkeypatch) -> None:
    converted: list[object] = []

    import tinkoff.invest._grpc_helpers as gh

    monkeypatch.setattr(gh, "protobuf_to_dataclass", lambda resp, _cls: (converted.append(resp), resp)[1])

    raw_items = [
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", time=SimpleNamespace(seconds=100, nanos=0))),
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", time=SimpleNamespace(seconds=100, nanos=300_000_000))),
        _FakeRawResponse("trade", SimpleNamespace(instrument_uid="u1")),
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", time=SimpleNamespace(seconds=101, nanos=100_000_000))),
    ]
    svc = SimpleNamespace(
        stub=SimpleNamespace(MarketDataStream=lambda **_kw: iter(raw_items)),
        _convert_market_data_stream_request=lambda reqs: reqs,
        metadata=(),
    )
    stream = SimpleNamespace(
        _market_data_stream_service=svc,
        _get_request_generator=lambda: iter(()),
        _unsubscribe_event=Event(),
    )
    seen_throttled = 0

    def _on_skip() -> None:
        nonlocal seen_throttled
        seen_throttled += 1

    out = list(
        iter_market_data_fast(
            stream,
            orderbook_min_interval_ms=1000,
            on_throttled_orderbook=_on_skip,
        )
    )
    assert len(out) == 3  # 1st OB, trade, 3rd OB (2nd OB skipped before reflection!)
    assert len(converted) == 3
    assert seen_throttled == 1


def test_iter_market_data_fast_skips_one_sided_orderbook_before_conversion(monkeypatch) -> None:
    converted: list[object] = []

    import tinkoff.invest._grpc_helpers as gh

    monkeypatch.setattr(gh, "protobuf_to_dataclass", lambda resp, _cls: (converted.append(resp), resp)[1])

    raw_items = [
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", bids=[], asks=[object()], time=SimpleNamespace(seconds=100, nanos=0))),
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", bids=[object()], asks=[], time=SimpleNamespace(seconds=101, nanos=0))),
        _FakeRawResponse("orderbook", SimpleNamespace(instrument_uid="u1", figi="f1", bids=[object()], asks=[object()], time=SimpleNamespace(seconds=102, nanos=0))),
    ]
    svc = SimpleNamespace(
        stub=SimpleNamespace(MarketDataStream=lambda **_kw: iter(raw_items)),
        _convert_market_data_stream_request=lambda reqs: reqs,
        metadata=(),
    )
    stream = SimpleNamespace(
        _market_data_stream_service=svc,
        _get_request_generator=lambda: iter(()),
        _unsubscribe_event=Event(),
    )
    skipped = 0

    def _on_skip() -> None:
        nonlocal skipped
        skipped += 1

    out = list(
        iter_market_data_fast(
            stream,
            orderbook_min_interval_ms=500,
            on_throttled_orderbook=_on_skip,
        )
    )
    assert len(out) == 1
    assert len(converted) == 1
    assert skipped == 2


def test_iter_market_data_fast_direct_plain_bypasses_reflection(monkeypatch) -> None:
    import logging
    from datetime import UTC, datetime

    import tinkoff.invest._grpc_helpers as gh
    from tinvest_signal_engine.adapters.tinvest_fast_stream import FastPlainStreamEvent
    from tinvest_signal_engine.instruments import InstrumentMetadata
    from tinvest_signal_engine.logging_utils import configure_logging
    from tinvest_signal_engine.services.ingestor import normalize_stream_message

    def _boom(*_args, **_kwargs):
        raise AssertionError("protobuf_to_dataclass should not be called in direct_plain mode")

    monkeypatch.setattr(gh, "protobuf_to_dataclass", _boom)

    ts = SimpleNamespace(seconds=1766500000, nanos=250_000_000)
    q_price = SimpleNamespace(units=270, nano=500_000_000)
    raw_items = [
        _FakeRawResponse("ping", SimpleNamespace(time=ts)),
        _FakeRawResponse(
            "trade",
            SimpleNamespace(figi="BBG004730N88", direction=1, price=q_price, quantity=10, time=ts, instrument_uid="uid-sber", trade_source=0),
        ),
        _FakeRawResponse(
            "last_price",
            SimpleNamespace(figi="BBG004730N88", price=q_price, time=ts, instrument_uid="uid-sber", last_price_type=0),
        ),
        _FakeRawResponse(
            "orderbook",
            SimpleNamespace(
                figi="BBG004730N88",
                depth=20,
                is_consistent=True,
                bids=[SimpleNamespace(price=q_price, quantity=5)],
                asks=[SimpleNamespace(price=SimpleNamespace(units=270, nano=600_000_000), quantity=7)],
                time=ts,
                limit_up=SimpleNamespace(units=0, nano=0),
                limit_down=SimpleNamespace(units=0, nano=0),
                instrument_uid="uid-sber",
                order_book_type=0,
            ),
        ),
        _FakeRawResponse(
            "candle",
            SimpleNamespace(
                figi="BBG004730N88",
                interval=1,
                open=q_price,
                high=q_price,
                low=q_price,
                close=q_price,
                volume=42,
                time=ts,
                last_trade_ts=ts,
                instrument_uid="uid-sber",
                candle_source_type=0,
            ),
        ),
        _FakeRawResponse(
            "open_interest",
            SimpleNamespace(instrument_uid="uid-sber", time=ts, open_interest=12345),
        ),
        _FakeRawResponse(
            "trading_status",
            SimpleNamespace(
                figi="BBG004730N88",
                trading_status=5,
                time=ts,
                limit_order_available_flag=True,
                market_order_available_flag=True,
                instrument_uid="uid-sber",
            ),
        ),
    ]
    svc = SimpleNamespace(
        stub=SimpleNamespace(MarketDataStream=lambda **_kw: iter(raw_items)),
        _convert_market_data_stream_request=lambda reqs: reqs,
        metadata=(),
    )
    stream = SimpleNamespace(
        _market_data_stream_service=svc,
        _get_request_generator=lambda: iter(()),
        _unsubscribe_event=Event(),
    )

    out = list(
        iter_market_data_fast(
            stream,
            orderbook_min_interval_ms=1000,
            direct_plain=True,
        )
    )
    assert [ev.field_name for ev in out] == [
        "trade",
        "last_price",
        "orderbook",
        "candle",
        "open_interest",
        "trading_status",
    ]
    assert all(isinstance(ev, FastPlainStreamEvent) for ev in out)
    expected_iso = datetime.fromtimestamp(1766500000, tz=UTC).replace(microsecond=250_000).isoformat()
    assert out[0].payload["time"] == expected_iso
    assert out[0].payload["price"] == {"units": 270, "nano": 500_000_000}
    assert "limit_up" not in out[2].payload
    assert out[4].payload["open_interest"] == 12345

    meta = InstrumentMetadata(
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        figi="BBG004730N88",
        uid="uid-sber",
        lot=10,
        currency="rub",
        name="Sber",
    )

    class _FakeRegistry:
        def resolve(self, **_kw):
            return meta

    norm = normalize_stream_message(out[0], _FakeRegistry())
    assert norm is not None
    assert norm.event_type == "trade"
    assert norm.instrument_id == "SBER_TQBR"
    assert norm.payload["price"] == {"units": 270, "nano": 500_000_000}
    assert norm.source_time == datetime.fromtimestamp(1766500000, tz=UTC).replace(microsecond=250_000)

    configure_logging("INFO")
    assert logging.getLogger("tinkoff.invest.logging").level == logging.WARNING
