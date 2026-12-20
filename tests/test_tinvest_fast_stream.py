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
