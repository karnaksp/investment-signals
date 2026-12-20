"""Fail-safe fast iterator throttling raw gRPC orderbook protobufs before dataclass reflection."""

from __future__ import annotations

import logging
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

logger = logging.getLogger(__name__)


def _proto_orderbook_timestamp_s(ob: Any) -> float | None:
    ts = getattr(ob, "time", None)
    if ts is None:
        return None
    seconds = getattr(ts, "seconds", None)
    nanos = getattr(ts, "nanos", 0)
    if seconds is None:
        return None
    try:
        return float(seconds) + float(nanos or 0) * 1e-9
    except Exception:
        return None


def iter_market_data_fast(
    market_data_stream: Any,
    *,
    orderbook_min_interval_ms: int,
    on_throttled_orderbook: Callable[[], None] | None = None,
) -> Iterator[Any]:
    """Yield MarketDataResponse dataclasses while skipping throttled raw orderbook protobufs.

    Falls back seamlessly to standard `iter(market_data_stream)` when running against
    mocks/unit-test doubles or if SDK internal attributes change.
    """
    if orderbook_min_interval_ms <= 0:
        yield from market_data_stream
        return

    svc = getattr(market_data_stream, "_market_data_stream_service", None)
    stub = getattr(svc, "stub", None)
    req_gen_fn = getattr(market_data_stream, "_get_request_generator", None)
    conv_req_fn = getattr(svc, "_convert_market_data_stream_request", None)
    metadata = getattr(svc, "metadata", None)
    unsub_event = getattr(market_data_stream, "_unsubscribe_event", None)
    if stub is None or req_gen_fn is None or conv_req_fn is None or unsub_event is None:
        yield from market_data_stream
        return

    try:
        from tinkoff.invest import _grpc_helpers
        from tinkoff.invest.schemas import MarketDataResponse
    except Exception:
        yield from market_data_stream
        return

    unsub_event.clear()
    last_ob_ts: dict[str, float] = {}
    min_interval_s = orderbook_min_interval_ms / 1000.0
    skipped = 0
    raw_stream = stub.MarketDataStream(
        request_iterator=conv_req_fn(req_gen_fn()),
        metadata=metadata,
    )
    for response in raw_stream:
        try:
            payload_name = response.WhichOneof("payload")
        except Exception:
            yield _grpc_helpers.protobuf_to_dataclass(response, MarketDataResponse)
            continue

        if payload_name == "orderbook":
            ob = response.orderbook
            if (
                hasattr(ob, "bids")
                and hasattr(ob, "asks")
                and (len(ob.bids) == 0 or len(ob.asks) == 0)
            ):
                skipped += 1
                if on_throttled_orderbook is not None:
                    on_throttled_orderbook()
                continue
            ob_id = getattr(ob, "instrument_uid", "") or getattr(ob, "figi", "")
            ev_ts = _proto_orderbook_timestamp_s(ob)
            if ob_id and ev_ts is not None:
                prev = last_ob_ts.get(ob_id)
                if prev is not None and (ev_ts - prev) < min_interval_s:
                    skipped += 1
                    if on_throttled_orderbook is not None:
                        on_throttled_orderbook()
                    continue
                last_ob_ts[ob_id] = ev_ts

        yield _grpc_helpers.protobuf_to_dataclass(response, MarketDataResponse)

    if skipped:
        logger.debug("Fast stream skipped %d throttled raw orderbook protobufs", skipped)
