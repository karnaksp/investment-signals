"""Сериализация скользящих окон детектора для Redis (рестарт / hot-reload)."""

from __future__ import annotations

import contextlib
from collections import deque
from typing import TYPE_CHECKING, Any

from .serialization import parse_timestamp

if TYPE_CHECKING:
    from datetime import datetime

    from .detector_core import InstrumentState, SignalDetector

_MID_TRACK_MAXLEN = 4000
_ORDERBOOK_DEPTH_MAXLEN = 96
_MICROBURST_MAXLEN = 512
_FIVE_MINUTE_BARS_MAXLEN = 320


def export_instrument_state(
    detector: SignalDetector,
    instrument_id: str,
) -> dict[str, Any]:
    """Export one opaque state partition after processing its source event."""
    state = detector.instrument_states[instrument_id]
    payload = _serialize_instrument_state(state) or {}
    payload["last_alert_at"] = {
        key: value.isoformat() for key, value in state.last_alert_at.items()
    }
    mid_track = detector.mid_track.get(instrument_id, ())
    return {
        "instrument_id": instrument_id,
        "state": payload,
        "mid_track": [
            [timestamp.isoformat(), float(price)] for timestamp, price in mid_track
        ],
    }


def replace_instrument_states(
    detector: SignalDetector,
    payloads: list[dict[str, Any]],
) -> None:
    """Replace all in-memory partitions from the durable PostgreSQL snapshot set."""
    detector.instrument_states.clear()
    detector.mid_track.clear()
    for payload in payloads:
        instrument_id = payload.get("instrument_id")
        state_payload = payload.get("state")
        if not isinstance(instrument_id, str) or not isinstance(state_payload, dict):
            raise ValueError("invalid detector state checkpoint payload")
        state = _deserialize_instrument_state(state_payload)
        for key, value in (state_payload.get("last_alert_at") or {}).items():
            if isinstance(key, str) and isinstance(value, str):
                state.last_alert_at[key] = parse_timestamp(value)
        detector.instrument_states[instrument_id] = state
        mid_track = payload.get("mid_track")
        if not isinstance(mid_track, list):
            raise ValueError("invalid detector mid-track checkpoint")
        restored: deque[tuple[datetime, float]] = deque(maxlen=_MID_TRACK_MAXLEN)
        for row in mid_track:
            if not isinstance(row, list) or len(row) != 2:
                raise ValueError("invalid detector mid-track row")
            restored.append((parse_timestamp(str(row[0])), float(row[1])))
        if restored:
            detector.mid_track[instrument_id] = restored


def export_window_state(detector: SignalDetector) -> dict[str, Any]:
    instruments: dict[str, Any] = {}
    for iid, st in detector.instrument_states.items():
        blob = _serialize_instrument_state(st)
        if blob is not None:
            instruments[iid] = blob
    mid_track: dict[str, list[list[Any]]] = {}
    for iid, ring in detector.mid_track.items():
        if ring:
            mid_track[iid] = [[ts.isoformat(), float(px)] for ts, px in ring]
    return {"instruments": instruments, "mid_track": mid_track}


def hydrate_window_state(detector: SignalDetector, data: dict[str, Any] | None) -> None:
    if not data:
        return
    for iid, blob in data.get("instruments", {}).items():
        if isinstance(blob, dict):
            detector.instrument_states[iid] = _deserialize_instrument_state(blob)
    mid = data.get("mid_track")
    if isinstance(mid, dict):
        detector.mid_track.clear()
        for iid, seq in mid.items():
            if not isinstance(seq, list):
                continue
            dq: deque[tuple[datetime, float]] = deque(maxlen=_MID_TRACK_MAXLEN)
            for item in seq:
                if (
                    isinstance(item, (list, tuple))
                    and len(item) == 2
                    and isinstance(item[0], str)
                ):
                    try:
                        dq.append((parse_timestamp(item[0]), float(item[1])))
                    except (TypeError, ValueError):
                        continue
            if dq:
                detector.mid_track[str(iid)] = dq


def _serialize_instrument_state(st: Any) -> dict[str, Any] | None:
    if not any(
        [
            st.trade_points,
            st.signed_trade_points,
            st.price_points,
            st.volume_history,
            st.trade_count_history,
            st.return_history,
            st.spread_history,
            st.imbalance_history,
            st.orderbook_depth_snapshots,
            st.microburst_ticks,
            st.obi_delta_history,
            st.open_interest_history,
            st.last_open_interest is not None,
            st.candle_range_history,
            bool(st.last_sample_at),
            bool(st.last_active_at),
            st.last_trading_status is not None,
            st.last_orderbook_imbalance_ratio is not None,
            st.last_limit_order_available is not None,
            st.last_market_order_available is not None,
            bool(st.five_minute_bars),
            st.active_five_minute_bar is not None,
            st.latest_stream_open_interest is not None,
            st.prev_session_high is not None,
            st.cur_session_high is not None,
            st.prev_session_close is not None,
            st.main_vwap_volume > 0,
        ]
    ):
        return None

    out: dict[str, Any] = {
        "trade_points": [
            {"ts": p.ts.isoformat(), "quantity": p.quantity, "notional": p.notional}
            for p in st.trade_points
        ],
        "signed_trade_points": [
            {"ts": p.ts.isoformat(), "signed_quantity": p.signed_quantity}
            for p in st.signed_trade_points
        ],
        "price_points": [
            {"ts": p.ts.isoformat(), "price": p.price} for p in st.price_points
        ],
        "volume_history": list(st.volume_history),
        "trade_count_history": list(st.trade_count_history),
        "return_history": list(st.return_history),
        "spread_history": list(st.spread_history),
        "imbalance_history": list(st.imbalance_history),
        "last_sample_at": {k: v.isoformat() for k, v in st.last_sample_at.items()},
        "last_active_at": {k: v.isoformat() for k, v in st.last_active_at.items()},
        "last_trading_status": st.last_trading_status,
        "last_orderbook_imbalance_ratio": st.last_orderbook_imbalance_ratio,
        "orderbook_depth_snapshots": [
            {
                "ts": snap.ts.isoformat(),
                "bid_l3_qty": snap.bid_l3_qty,
                "ask_l3_qty": snap.ask_l3_qty,
                "mid": snap.mid,
                "best_bid": snap.best_bid,
                "best_ask": snap.best_ask,
            }
            for snap in st.orderbook_depth_snapshots
        ],
        "microburst_ticks": [
            {"ts": t.isoformat(), "v": float(v)} for t, v in st.microburst_ticks
        ],
        "obi_delta_history": list(st.obi_delta_history),
        "last_sampled_obi": st.last_sampled_obi,
        "open_interest_delta_history": list(st.open_interest_history),
        "last_open_interest": st.last_open_interest,
        "candle_range_history": list(st.candle_range_history),
        "last_limit_order_available": st.last_limit_order_available,
        "last_market_order_available": st.last_market_order_available,
        "latest_stream_open_interest": st.latest_stream_open_interest,
        "prev_session_date_msk": st.prev_session_date_msk,
        "prev_session_high": st.prev_session_high,
        "prev_session_low": st.prev_session_low,
        "cur_session_date_msk": st.cur_session_date_msk,
        "cur_session_high": st.cur_session_high,
        "cur_session_low": st.cur_session_low,
        "cur_session_open": st.cur_session_open,
        "cur_session_close": st.cur_session_close,
        "prev_session_close": st.prev_session_close,
        "prev_session_return_bps": st.prev_session_return_bps,
        "main_vwap_notional": st.main_vwap_notional,
        "main_vwap_volume": st.main_vwap_volume,
        "five_minute_bars": [
            {
                "bucket_start": b.bucket_start.isoformat(),
                "open": b.open,
                "high": b.high,
                "low": b.low,
                "close": b.close,
                "volume": b.volume,
                "notional": b.notional,
                "signed_delta_qty": b.signed_delta_qty,
                "trade_count": b.trade_count,
                "open_interest_open": b.open_interest_open,
                "open_interest_close": b.open_interest_close,
            }
            for b in st.five_minute_bars
        ],
        "active_five_minute_bar": (
            {
                "bucket_start": st.active_five_minute_bar.bucket_start.isoformat(),
                "open": st.active_five_minute_bar.open,
                "high": st.active_five_minute_bar.high,
                "low": st.active_five_minute_bar.low,
                "close": st.active_five_minute_bar.close,
                "volume": st.active_five_minute_bar.volume,
                "notional": st.active_five_minute_bar.notional,
                "signed_delta_qty": st.active_five_minute_bar.signed_delta_qty,
                "trade_count": st.active_five_minute_bar.trade_count,
                "open_interest_open": st.active_five_minute_bar.open_interest_open,
                "open_interest_close": st.active_five_minute_bar.open_interest_close,
            }
            if st.active_five_minute_bar is not None
            else None
        ),
    }
    return out


def _deserialize_instrument_state(blob: dict[str, Any]) -> InstrumentState:
    from .detector_core import (
        InstrumentState,
        OrderBookDepthSnapshot,
        PricePoint,
        SignedTradePoint,
        TradePoint,
    )

    st = InstrumentState()
    for row in blob.get("trade_points") or []:
        if isinstance(row, dict) and "ts" in row:
            try:
                st.trade_points.append(
                    TradePoint(
                        ts=parse_timestamp(str(row["ts"])),
                        quantity=float(row.get("quantity", 0.0)),
                        notional=float(row.get("notional", 0.0)),
                    )
                )
            except (TypeError, ValueError):
                continue
    for row in blob.get("signed_trade_points") or []:
        if isinstance(row, dict) and "ts" in row:
            try:
                st.signed_trade_points.append(
                    SignedTradePoint(
                        ts=parse_timestamp(str(row["ts"])),
                        signed_quantity=float(row.get("signed_quantity", 0.0)),
                    )
                )
            except (TypeError, ValueError):
                continue
    for row in blob.get("price_points") or []:
        if isinstance(row, dict) and "ts" in row:
            try:
                st.price_points.append(
                    PricePoint(
                        ts=parse_timestamp(str(row["ts"])),
                        price=float(row.get("price", 0.0)),
                    )
                )
            except (TypeError, ValueError):
                continue
    for v in blob.get("volume_history") or []:
        try:
            st.volume_history.append(float(v))
        except (TypeError, ValueError):
            continue
    for v in blob.get("trade_count_history") or []:
        try:
            st.trade_count_history.append(float(v))
        except (TypeError, ValueError):
            continue
    for v in blob.get("return_history") or []:
        try:
            st.return_history.append(float(v))
        except (TypeError, ValueError):
            continue
    for v in blob.get("spread_history") or []:
        try:
            st.spread_history.append(float(v))
        except (TypeError, ValueError):
            continue
    for v in blob.get("imbalance_history") or []:
        try:
            st.imbalance_history.append(float(v))
        except (TypeError, ValueError):
            continue
    for k, iso in (blob.get("last_sample_at") or {}).items():
        if isinstance(k, str) and isinstance(iso, str):
            try:
                st.last_sample_at[k] = parse_timestamp(iso)
            except (TypeError, ValueError):
                continue
    for k, iso in (blob.get("last_active_at") or {}).items():
        if isinstance(k, str) and isinstance(iso, str):
            try:
                st.last_active_at[k] = parse_timestamp(iso)
            except (TypeError, ValueError):
                continue
    if isinstance(blob.get("last_trading_status"), str):
        st.last_trading_status = blob["last_trading_status"]
    lr = blob.get("last_orderbook_imbalance_ratio")
    if lr is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.last_orderbook_imbalance_ratio = float(lr)
    st.orderbook_depth_snapshots = deque(maxlen=_ORDERBOOK_DEPTH_MAXLEN)
    for row in blob.get("orderbook_depth_snapshots") or []:
        if not isinstance(row, dict):
            continue
        try:
            st.orderbook_depth_snapshots.append(
                OrderBookDepthSnapshot(
                    ts=parse_timestamp(str(row["ts"])),
                    bid_l3_qty=float(row.get("bid_l3_qty", 0.0)),
                    ask_l3_qty=float(row.get("ask_l3_qty", 0.0)),
                    mid=float(row.get("mid", 0.0)),
                    best_bid=float(row.get("best_bid", 0.0)),
                    best_ask=float(row.get("best_ask", 0.0)),
                )
            )
        except (TypeError, ValueError, KeyError):
            continue
    st.microburst_ticks = deque(maxlen=_MICROBURST_MAXLEN)
    for row in blob.get("microburst_ticks") or []:
        if isinstance(row, dict) and "ts" in row:
            try:
                st.microburst_ticks.append(
                    (parse_timestamp(str(row["ts"])), float(row.get("v", 0.0)))
                )
            except (TypeError, ValueError):
                continue
    for v in blob.get("obi_delta_history") or []:
        try:
            st.obi_delta_history.append(float(v))
        except (TypeError, ValueError):
            continue
    lso = blob.get("last_sampled_obi")
    if lso is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.last_sampled_obi = float(lso)
    # v1.0 stored absolute OI levels under ``open_interest_history``. They are
    # intentionally not reused as the v1.1 baseline of absolute OI changes.
    for v in blob.get("open_interest_delta_history") or []:
        try:
            st.open_interest_history.append(float(v))
        except (TypeError, ValueError):
            continue
    last_open_interest = blob.get("last_open_interest")
    if last_open_interest is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.last_open_interest = float(last_open_interest)
    for v in blob.get("candle_range_history") or []:
        try:
            st.candle_range_history.append(float(v))
        except (TypeError, ValueError):
            continue
    if isinstance(blob.get("last_limit_order_available"), bool):
        st.last_limit_order_available = blob["last_limit_order_available"]
    if isinstance(blob.get("last_market_order_available"), bool):
        st.last_market_order_available = blob["last_market_order_available"]

    lsoi = blob.get("latest_stream_open_interest")
    if lsoi is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.latest_stream_open_interest = float(lsoi)

    from .domain.indicators import ActiveFiveMinuteBar, FiveMinuteBar, moscow_date_str

    st.five_minute_bars = deque(maxlen=_FIVE_MINUTE_BARS_MAXLEN)
    for row in blob.get("five_minute_bars") or []:
        if not isinstance(row, dict) or "bucket_start" not in row:
            continue
        try:
            oi_o = row.get("open_interest_open")
            oi_c = row.get("open_interest_close")
            st.five_minute_bars.append(
                FiveMinuteBar(
                    bucket_start=parse_timestamp(str(row["bucket_start"])),
                    open=float(row["open"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    close=float(row["close"]),
                    volume=float(row.get("volume", 0.0)),
                    notional=float(row.get("notional", 0.0)),
                    signed_delta_qty=float(row.get("signed_delta_qty", 0.0)),
                    trade_count=int(row.get("trade_count", 0)),
                    open_interest_open=float(oi_o) if oi_o is not None else None,
                    open_interest_close=float(oi_c) if oi_c is not None else None,
                )
            )
        except (TypeError, ValueError, KeyError):
            continue

    if isinstance(blob.get("prev_session_date_msk"), str):
        st.prev_session_date_msk = blob["prev_session_date_msk"]
    if blob.get("prev_session_high") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.prev_session_high = float(blob["prev_session_high"])
    if blob.get("prev_session_low") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.prev_session_low = float(blob["prev_session_low"])
    if isinstance(blob.get("cur_session_date_msk"), str):
        st.cur_session_date_msk = blob["cur_session_date_msk"]
    if blob.get("cur_session_high") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.cur_session_high = float(blob["cur_session_high"])
    if blob.get("cur_session_low") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.cur_session_low = float(blob["cur_session_low"])
    if blob.get("cur_session_open") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.cur_session_open = float(blob["cur_session_open"])
    if blob.get("cur_session_close") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.cur_session_close = float(blob["cur_session_close"])
    if blob.get("prev_session_close") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.prev_session_close = float(blob["prev_session_close"])
    if blob.get("prev_session_return_bps") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.prev_session_return_bps = float(blob["prev_session_return_bps"])
    if blob.get("main_vwap_notional") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.main_vwap_notional = float(blob["main_vwap_notional"])
    if blob.get("main_vwap_volume") is not None:
        with contextlib.suppress(TypeError, ValueError):
            st.main_vwap_volume = float(blob["main_vwap_volume"])

    # Backfill session high/low from stored 5m bars if upgrading from older snapshot
    if st.cur_session_date_msk is None and st.five_minute_bars:
        for b in st.five_minute_bars:
            d_str = moscow_date_str(b)
            if st.cur_session_date_msk is None:
                st.cur_session_date_msk = d_str
                st.cur_session_high = b.high
                st.cur_session_low = b.low
            elif d_str == st.cur_session_date_msk:
                st.cur_session_high = max(st.cur_session_high or b.high, b.high)
                st.cur_session_low = min(st.cur_session_low or b.low, b.low)
            elif d_str > st.cur_session_date_msk:
                st.prev_session_date_msk = st.cur_session_date_msk
                st.prev_session_high = st.cur_session_high
                st.prev_session_low = st.cur_session_low
                st.cur_session_date_msk = d_str
                st.cur_session_high = b.high
                st.cur_session_low = b.low

    active_row = blob.get("active_five_minute_bar")
    if isinstance(active_row, dict) and "bucket_start" in active_row:
        try:
            aoi_o = active_row.get("open_interest_open")
            aoi_c = active_row.get("open_interest_close")
            st.active_five_minute_bar = ActiveFiveMinuteBar(
                bucket_start=parse_timestamp(str(active_row["bucket_start"])),
                open=float(active_row["open"]),
                high=float(active_row["high"]),
                low=float(active_row["low"]),
                close=float(active_row["close"]),
                volume=float(active_row.get("volume", 0.0)),
                notional=float(active_row.get("notional", 0.0)),
                signed_delta_qty=float(active_row.get("signed_delta_qty", 0.0)),
                trade_count=int(active_row.get("trade_count", 0)),
                open_interest_open=float(aoi_o) if aoi_o is not None else None,
                open_interest_close=float(aoi_c) if aoi_c is not None else None,
            )
        except (TypeError, ValueError, KeyError):
            st.active_five_minute_bar = None
    return st
