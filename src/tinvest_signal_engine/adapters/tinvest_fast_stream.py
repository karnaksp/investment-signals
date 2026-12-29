"""Fail-safe fast iterator throttling raw gRPC orderbooks and bypassing dataclass reflection."""

from __future__ import annotations

import contextlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

logger = logging.getLogger(__name__)

_CONTROL_ONE_OFS = frozenset({
    "ping",
    "subscribe_candles_response",
    "subscribe_order_book_response",
    "subscribe_trades_response",
    "subscribe_info_response",
    "subscribe_last_price_response",
})
_PAYLOAD_ONE_OFS = frozenset({
    "trade",
    "last_price",
    "orderbook",
    "candle",
    "open_interest",
    "trading_status",
})


@dataclass(frozen=True, slots=True)
class FastPlainStreamEvent:
    """Direct protobuf-to-dict payload bypassing dataclass reflection and to_plain_data()."""

    field_name: str
    payload: dict[str, Any]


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


def _pb_ts_iso(ts: Any) -> str | None:
    if ts is None:
        return None
    seconds = getattr(ts, "seconds", None)
    nanos = getattr(ts, "nanos", 0)
    if seconds is None or (int(seconds) == 0 and int(nanos or 0) == 0):
        return None
    dt = datetime.fromtimestamp(int(seconds), tz=UTC) + timedelta(microseconds=int(nanos or 0) // 1000)
    return dt.isoformat()


def _pb_quotation(q: Any) -> dict[str, int] | None:
    if q is None:
        return None
    units = int(getattr(q, "units", 0) or 0)
    nano = int(getattr(q, "nano", 0) or 0)
    return {"units": units, "nano": nano}


def _pb_enum_name(enum_cls: Any, value: Any) -> str:
    if enum_cls is None:
        return str(value)
    try:
        return str(enum_cls(int(value)).name)
    except Exception:
        return str(value)


def _pb_to_plain_event(
    payload_name: str,
    pb: Any,
    *,
    enums: dict[str, Any] | None = None,
) -> FastPlainStreamEvent | None:
    if pb is None or payload_name not in _PAYLOAD_ONE_OFS:
        return None
    emap = enums or {}

    if payload_name == "trade":
        d: dict[str, Any] = {}
        figi = getattr(pb, "figi", "")
        if figi:
            d["figi"] = figi
        d["direction"] = _pb_enum_name(emap.get("TradeDirection"), getattr(pb, "direction", 0))
        price = _pb_quotation(getattr(pb, "price", None))
        if price is not None:
            d["price"] = price
        d["quantity"] = int(getattr(pb, "quantity", 0) or 0)
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        trade_source = int(getattr(pb, "trade_source", 0) or 0)
        if trade_source:
            d["trade_source"] = _pb_enum_name(emap.get("TradeSource"), trade_source)
        return FastPlainStreamEvent("trade", d)

    if payload_name == "last_price":
        d = {}
        figi = getattr(pb, "figi", "")
        if figi:
            d["figi"] = figi
        price = _pb_quotation(getattr(pb, "price", None))
        if price is not None:
            d["price"] = price
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        lp_type = int(getattr(pb, "last_price_type", 0) or 0)
        if lp_type:
            d["last_price_type"] = _pb_enum_name(emap.get("LastPriceType"), lp_type)
        return FastPlainStreamEvent("last_price", d)

    if payload_name == "orderbook":
        d = {}
        figi = getattr(pb, "figi", "")
        if figi:
            d["figi"] = figi
        d["depth"] = int(getattr(pb, "depth", 0) or 0)
        d["is_consistent"] = bool(getattr(pb, "is_consistent", False))
        bids = getattr(pb, "bids", ()) or ()
        if bids:
            d["bids"] = [
                {"price": _pb_quotation(o.price), "quantity": int(getattr(o, "quantity", 0) or 0)}
                for o in bids
            ]
        asks = getattr(pb, "asks", ()) or ()
        if asks:
            d["asks"] = [
                {"price": _pb_quotation(o.price), "quantity": int(getattr(o, "quantity", 0) or 0)}
                for o in asks
            ]
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        lim_up = _pb_quotation(getattr(pb, "limit_up", None))
        if lim_up is not None and (lim_up["units"] != 0 or lim_up["nano"] != 0):
            d["limit_up"] = lim_up
        lim_dn = _pb_quotation(getattr(pb, "limit_down", None))
        if lim_dn is not None and (lim_dn["units"] != 0 or lim_dn["nano"] != 0):
            d["limit_down"] = lim_dn
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        ob_type = int(getattr(pb, "order_book_type", 0) or 0)
        if ob_type:
            d["order_book_type"] = _pb_enum_name(emap.get("OrderBookType"), ob_type)
        return FastPlainStreamEvent("orderbook", d)

    if payload_name == "candle":
        d = {}
        figi = getattr(pb, "figi", "")
        if figi:
            d["figi"] = figi
        d["interval"] = _pb_enum_name(emap.get("SubscriptionInterval"), getattr(pb, "interval", 0))
        for field in ("open", "high", "low", "close"):
            q = _pb_quotation(getattr(pb, field, None))
            if q is not None:
                d[field] = q
        d["volume"] = int(getattr(pb, "volume", 0) or 0)
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        lts = _pb_ts_iso(getattr(pb, "last_trade_ts", None))
        if lts is not None:
            d["last_trade_ts"] = lts
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        cs_type = int(getattr(pb, "candle_source_type", 0) or 0)
        if cs_type:
            d["candle_source_type"] = _pb_enum_name(emap.get("CandleSource"), cs_type)
        return FastPlainStreamEvent("candle", d)

    if payload_name == "open_interest":
        d = {}
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        d["open_interest"] = int(getattr(pb, "open_interest", 0) or 0)
        return FastPlainStreamEvent("open_interest", d)

    if payload_name == "trading_status":
        d = {}
        figi = getattr(pb, "figi", "")
        if figi:
            d["figi"] = figi
        d["trading_status"] = _pb_enum_name(
            emap.get("SecurityTradingStatus"),
            getattr(pb, "trading_status", 0),
        )
        ts = _pb_ts_iso(getattr(pb, "time", None))
        if ts is not None:
            d["time"] = ts
        d["limit_order_available_flag"] = bool(getattr(pb, "limit_order_available_flag", False))
        d["market_order_available_flag"] = bool(getattr(pb, "market_order_available_flag", False))
        uid = getattr(pb, "instrument_uid", "")
        if uid:
            d["instrument_uid"] = uid
        return FastPlainStreamEvent("trading_status", d)

    return None


_SUBSCRIBE_RESPONSE_FIELDS: dict[str, str] = {
    "subscribe_candles_response": "candles_subscriptions",
    "subscribe_order_book_response": "order_book_subscriptions",
    "subscribe_trades_response": "trade_subscriptions",
    "subscribe_info_response": "info_subscriptions",
    "subscribe_last_price_response": "last_price_subscriptions",
}


def _log_subscribe_response_warnings(payload_name: str, pb: Any) -> None:
    list_field = _SUBSCRIBE_RESPONSE_FIELDS.get(payload_name)
    if not list_field or pb is None:
        return
    subs = getattr(pb, list_field, ()) or ()
    failed_statuses: dict[int, int] = {}
    sample_ids: list[str] = []
    failed_count = 0
    for sub in subs:
        status = int(getattr(sub, "subscription_status", 1))
        if status == 1:
            continue
        failed_count += 1
        failed_statuses[status] = failed_statuses.get(status, 0) + 1
        if len(sample_ids) < 5:
            inst_id = (
                getattr(sub, "instrument_id", "")
                or getattr(sub, "instrument_uid", "")
                or getattr(sub, "figi", "")
                or "unknown"
            )
            sample_ids.append(str(inst_id))
    if failed_count:
        logger.warning(
            "T-Invest %s rejected %d subscription(s): statuses=%s sample_ids=%s",
            payload_name,
            failed_count,
            failed_statuses,
            sample_ids,
        )


def _load_sdk_enums() -> dict[str, Any]:
    enums: dict[str, Any] = {}
    try:
        from tinkoff.invest import schemas

        for name in (
            "TradeDirection",
            "TradeSource",
            "LastPriceType",
            "OrderBookType",
            "SubscriptionInterval",
            "CandleSource",
            "SecurityTradingStatus",
        ):
            cls = getattr(schemas, name, None)
            if cls is not None:
                enums[name] = cls
    except Exception:
        return enums
    else:
        return enums


def iter_market_data_fast(
    market_data_stream: Any,
    *,
    orderbook_min_interval_ms: int,
    on_throttled_orderbook: Callable[[], None] | None = None,
    direct_plain: bool = False,
) -> Iterator[Any]:
    """Yield MarketDataResponse dataclasses or FastPlainStreamEvent dicts while throttling orderbooks.

    Falls back seamlessly to standard `iter(market_data_stream)` when running against
    mocks/unit-test doubles or if SDK internal attributes change.
    """
    if orderbook_min_interval_ms <= 0 and not direct_plain:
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

    enums = _load_sdk_enums() if direct_plain else {}
    unsub_event.clear()
    last_ob_ts: dict[str, float] = {}
    min_interval_s = max(0, orderbook_min_interval_ms) / 1000.0
    skipped = 0
    raw_stream = stub.MarketDataStream(
        request_iterator=conv_req_fn(req_gen_fn()),
        metadata=metadata,
    )
    try:
        for response in raw_stream:
            try:
                payload_name = response.WhichOneof("payload")
            except Exception:
                yield _grpc_helpers.protobuf_to_dataclass(response, MarketDataResponse)
                continue

            if direct_plain and payload_name in _CONTROL_ONE_OFS:
                if payload_name in _SUBSCRIBE_RESPONSE_FIELDS:
                    _log_subscribe_response_warnings(
                        payload_name,
                        getattr(response, payload_name, None),
                    )
                continue

            if payload_name == "orderbook" and min_interval_s > 0:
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

            if direct_plain and payload_name in _PAYLOAD_ONE_OFS:
                fast_event = _pb_to_plain_event(
                    payload_name,
                    getattr(response, payload_name, None),
                    enums=enums,
                )
                if fast_event is not None:
                    yield fast_event
                    continue

            yield _grpc_helpers.protobuf_to_dataclass(response, MarketDataResponse)
    finally:
        cancel = getattr(raw_stream, "cancel", None)
        if callable(cancel):
            with contextlib.suppress(Exception):
                cancel()

    if skipped:
        logger.debug("Fast stream skipped %d throttled raw orderbook protobufs", skipped)
