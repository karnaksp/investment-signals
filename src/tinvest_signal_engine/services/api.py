"""HTTP API поверх Postgres: последние сигналы и сводки по типам."""

from __future__ import annotations

import contextlib
import csv
import io
import json
import logging
import os
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

import httpx
import uvicorn
from dateutil.parser import isoparse
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator

from tinvest_signal_engine.adapters.worker_health_file import (
    read_worker_health_snapshot,
)
from tinvest_signal_engine.admin_http_guard import AdminApiRateLimiter, admin_client_ip
from tinvest_signal_engine.clickhouse_context import (
    fetch_instrument_insights,
    fetch_raw_events_window,
    fetch_source_health,
)
from tinvest_signal_engine.config import (
    RuntimeSettings,
    load_detector_config,
    load_instrument_configs,
)
from tinvest_signal_engine.delivery_policy import DeliveryPolicy
from tinvest_signal_engine.domain.worker_health import WorkerState
from tinvest_signal_engine.logging_utils import configure_logging
from tinvest_signal_engine.market_unary import RequestError as TinvestRequestError
from tinvest_signal_engine.market_unary import (
    fetch_market_values,
    fetch_tech_analysis,
    json_friendly,
    parse_indicator_interval,
    parse_indicator_type,
    parse_market_value_types_csv,
    parse_type_of_price,
    resolve_instrument_registry,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.runtime_info import runtime_fingerprint
from tinvest_signal_engine.sinks import create_postgres_signal_store_with_retry

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

_ADMIN_HTML_PATH = Path(__file__).resolve().parent.parent / "static" / "admin.html"
_ADMIN_JS_PATH = Path(__file__).resolve().parent.parent / "static" / "admin_app.js"
_ADMIN_CHART_JS_PATH = (
    Path(__file__).resolve().parent.parent / "static" / "vendor" / "chart.umd.min.js"
)

logger = logging.getLogger(__name__)



_SIGNAL_TYPE_DEFINITIONS: tuple[dict[str, Any], ...] = (
    {
        "signal_type": "volume_spike",
        "source": "trade",
        "sources_any": ("trade",),
        "config": "volume_zscore_threshold",
        "delivery_rule": "momentum_quality_and_z",
        "enabled": lambda c: c.volume_zscore_threshold > 0,
    },
    {
        "signal_type": "trade_rate_spike",
        "source": "trade",
        "sources_any": ("trade",),
        "config": "trade_count_zscore_threshold",
        "delivery_rule": "momentum_quality_and_z",
        "enabled": lambda c: c.trade_count_zscore_threshold > 0,
    },
    {
        "signal_type": "price_jump",
        "source": "trade/last_price",
        "sources_any": ("trade", "last_price"),
        "config": "price_return_zscore_threshold",
        "delivery_rule": "price_extreme_or_activity_confirmed",
        "enabled": lambda c: c.price_return_zscore_threshold > 0,
    },
    {
        "signal_type": "spread_widening",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "spread_zscore_threshold",
        "delivery_rule": "liquidity_activity_confirmed",
        "enabled": lambda c: c.spread_zscore_threshold > 0,
    },
    {
        "signal_type": "orderbook_imbalance",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "imbalance_zscore_threshold",
        "delivery_rule": "liquidity_activity_confirmed",
        "enabled": lambda c: c.imbalance_zscore_threshold > 0,
    },
    {
        "signal_type": "microstructure_combo_long",
        "source": "trade+orderbook",
        "sources_all": ("trade", "orderbook"),
        "config": "combo_enabled",
        "delivery_rule": "combo_score",
        "enabled": lambda c: c.combo_enabled,
    },
    {
        "signal_type": "microstructure_combo_short",
        "source": "trade+orderbook",
        "sources_all": ("trade", "orderbook"),
        "config": "combo_enabled",
        "delivery_rule": "combo_score",
        "enabled": lambda c: c.combo_enabled,
    },
    {
        "signal_type": "trading_status_changed",
        "source": "trading_status",
        "sources_any": ("trading_status",),
        "config": "info subscription",
        "delivery_rule": "status_access_always",
        "enabled": lambda _c: True,
    },
    {
        "signal_type": "market_access_changed",
        "source": "trading_status",
        "sources_any": ("trading_status",),
        "config": "track_market_access_flags",
        "delivery_rule": "status_access_always",
        "enabled": lambda c: c.track_market_access_flags,
    },
    {
        "signal_type": "obi_dynamics",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "obi_dynamics_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.obi_dynamics_enabled,
    },
    {
        "signal_type": "aggressive_trade_burst",
        "source": "trade",
        "sources_any": ("trade",),
        "config": "trade_burst_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.trade_burst_enabled,
    },
    {
        "signal_type": "confirmed_impulse_long",
        "source": "trade+price",
        "sources_all": ("trade", "last_price"),
        "config": "confirmed_impulse_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.confirmed_impulse_enabled,
    },
    {
        "signal_type": "confirmed_impulse_short",
        "source": "trade+price",
        "sources_all": ("trade", "last_price"),
        "config": "confirmed_impulse_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.confirmed_impulse_enabled,
    },
    {
        "signal_type": "bull_trap_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "bull_trap_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.bull_trap_enabled,
    },
    {
        "signal_type": "bear_trap_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "bear_trap_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.bear_trap_enabled,
    },
    {
        "signal_type": "absorption_pinbar_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "absorption_pinbar_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.absorption_pinbar_enabled,
    },
    {
        "signal_type": "absorption_pinbar_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "absorption_pinbar_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.absorption_pinbar_enabled,
    },
    {
        "signal_type": "ib_sweep_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "ib_sweep_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.ib_sweep_enabled,
    },
    {
        "signal_type": "ib_sweep_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "ib_sweep_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.ib_sweep_enabled,
    },
    {
        "signal_type": "impulse_shelf_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "impulse_shelf_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.impulse_shelf_enabled,
    },
    {
        "signal_type": "impulse_shelf_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "impulse_shelf_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.impulse_shelf_enabled,
    },
    {
        "signal_type": "oi_squeeze_breakout_long",
        "source": "trade+open_interest(5m)",
        "sources_all": ("trade", "open_interest"),
        "config": "oi_squeeze_breakout_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.oi_squeeze_breakout_enabled,
    },
    {
        "signal_type": "oi_squeeze_breakout_short",
        "source": "trade+open_interest(5m)",
        "sources_all": ("trade", "open_interest"),
        "config": "oi_squeeze_breakout_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.oi_squeeze_breakout_enabled,
    },
    {
        "signal_type": "pdl_sweep_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "pdh_pdl_sweep_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.pdh_pdl_sweep_enabled,
    },
    {
        "signal_type": "pdh_sweep_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "pdh_pdl_sweep_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.pdh_pdl_sweep_enabled,
    },
    {
        "signal_type": "us_judas_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "us_judas_swing_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.us_judas_swing_enabled,
    },
    {
        "signal_type": "us_judas_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "us_judas_swing_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.us_judas_swing_enabled,
    },
    {
        "signal_type": "trapped_aggressor_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "trapped_aggressor_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.trapped_aggressor_enabled,
    },
    {
        "signal_type": "trapped_aggressor_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "trapped_aggressor_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.trapped_aggressor_enabled,
    },
    {
        "signal_type": "fvg_retest_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "fvg_retest_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.fvg_retest_enabled,
    },
    {
        "signal_type": "fvg_retest_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "fvg_retest_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.fvg_retest_enabled,
    },
    {
        "signal_type": "cross_metal_lead_lag_long",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "cross_metal_lead_lag_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.cross_metal_lead_lag_enabled,
    },
    {
        "signal_type": "cross_metal_lead_lag_short",
        "source": "trade/candle(5m)",
        "sources_any": ("trade", "candle"),
        "config": "cross_metal_lead_lag_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.cross_metal_lead_lag_enabled,
    },
    {
        "signal_type": "liquidity_vacuum",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "liquidity_vacuum_enabled",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.liquidity_vacuum_enabled,
    },
    {
        "signal_type": "orderbook_spoofing_bid_pull",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "spoofing_enabled",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.spoofing_enabled,
    },
    {
        "signal_type": "orderbook_spoofing_ask_pull",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "spoofing_enabled",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.spoofing_enabled,
    },
    {
        "signal_type": "lead_lag_divergence",
        "source": "trade/last_price/orderbook",
        "sources_any": ("trade", "last_price", "orderbook"),
        "config": "lead_lag_enabled + lead_lag.pairs",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.lead_lag_enabled,
        "requires_lead_lag_pairs": True,
    },
    {
        "signal_type": "futures_positioning",
        "source": "price+open_interest",
        "sources_all": ("last_price", "open_interest"),
        "config": "open_interest_zscore_threshold",
        "delivery_rule": "realtime_signal_rollout_v1",
        "enabled": lambda c: c.open_interest_zscore_threshold > 0,
    },
    {
        "signal_type": "candle_range_spike",
        "source": "candle",
        "sources_any": ("candle",),
        "config": "candle_range_zscore_threshold",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.candle_range_zscore_threshold > 0,
    },
    {
        "signal_type": "price_near_limit_band",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "limit_band_warning_bps",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.limit_band_warning_bps > 0,
    },
    {
        "signal_type": "orderbook_snapshot_inconsistent",
        "source": "orderbook",
        "sources_any": ("orderbook",),
        "config": "signal_orderbook_inconsistent",
        "delivery_rule": "default_quality",
        "enabled": lambda c: c.signal_orderbook_inconsistent,
    },
)


def _configured_signal_catalog(settings: RuntimeSettings) -> dict[str, Any]:
    try:
        detector = load_detector_config(
            settings.detector_path,
            settings.detector_overrides_path,
        )
    except Exception as exc:
        return {
            "config_error": f"{type(exc).__name__}: {exc}",
            "instrument_count": 0,
            "source_coverage": {},
            "enabled_count": 0,
            "known_count": len(_SIGNAL_TYPE_DEFINITIONS),
            "enabled_types": [],
            "types": [],
        }

    instrument_error: str | None = None
    try:
        instruments = load_instrument_configs(settings.instruments_path)
    except Exception as exc:
        instruments = []
        instrument_error = f"{type(exc).__name__}: {exc}"

    source_coverage = {
        "trade": sum(1 for item in instruments if item.trades),
        "last_price": sum(1 for item in instruments if item.last_price),
        "orderbook": sum(1 for item in instruments if item.order_book_depth),
        "trading_status": sum(1 for item in instruments if item.info),
        "candle": sum(1 for item in instruments if item.candles),
        "open_interest": sum(
            1 for item in instruments if item.trades and item.class_code == "SPBFUT"
        ),
    }

    rows: list[dict[str, Any]] = []
    for definition in _SIGNAL_TYPE_DEFINITIONS:
        predicate = definition["enabled"]
        global_enabled = bool(predicate(detector.default))
        any_enabled = global_enabled or any(
            bool(predicate(item)) for item in detector.per_instrument.values()
        )
        if definition.get("requires_lead_lag_pairs"):
            any_enabled = any_enabled and bool(detector.lead_lag_pairs)
            global_enabled = global_enabled and bool(detector.lead_lag_pairs)

        source_count = _signal_source_count(definition, source_coverage)
        enabled = any_enabled and source_count > 0
        if global_enabled:
            scope = "global"
        elif any_enabled:
            scope = "per_instrument"
        else:
            scope = "disabled"
        reason = "enabled"
        if not any_enabled:
            reason = "config_disabled"
        elif source_count <= 0:
            reason = "source_not_subscribed"

        rows.append(
            {
                "signal_type": definition["signal_type"],
                "source": definition["source"],
                "source_coverage": source_count,
                "config": definition["config"],
                "enabled": enabled,
                "scope": scope,
                "reason": reason,
                "delivery_rule": definition["delivery_rule"],
            }
        )

    enabled_rows = [row for row in rows if row["enabled"]]
    return {
        "instrument_count": len(instruments),
        "source_coverage": source_coverage,
        "instrument_error": instrument_error,
        "per_instrument_overrides": len(detector.per_instrument),
        "lead_lag_pairs": len(detector.lead_lag_pairs),
        "enabled_count": len(enabled_rows),
        "known_count": len(rows),
        "enabled_types": enabled_rows,
        "types": rows,
    }


def _signal_source_count(
    definition: dict[str, Any],
    source_coverage: dict[str, int],
) -> int:
    all_sources = tuple(definition.get("sources_all") or ())
    if all_sources:
        return min(source_coverage.get(name, 0) for name in all_sources)
    any_sources = tuple(definition.get("sources_any") or ())
    if any_sources:
        return max(source_coverage.get(name, 0) for name in any_sources)
    return 0


def _configured_instrument_catalog(settings: RuntimeSettings) -> dict[str, Any]:
    try:
        instruments = load_instrument_configs(settings.instruments_path)
    except Exception as exc:
        return {
            "config_error": f"{type(exc).__name__}: {exc}",
            "count": 0,
            "source_coverage": {},
            "items": [],
        }

    items = []
    for item in instruments:
        sources = []
        if item.trades:
            sources.append("trade")
        if item.last_price:
            sources.append("last_price")
        if item.order_book_depth:
            sources.append("orderbook")
        if item.info:
            sources.append("trading_status")
        if item.candles:
            sources.append("candle")
        items.append(
            {
                "instrument_id": item.instrument_id,
                "ticker": item.ticker,
                "class_code": item.class_code,
                "alias": item.alias,
                "subscriptions": {
                    "trades": item.trades,
                    "last_price": item.last_price,
                    "info": item.info,
                    "order_book_depth": item.order_book_depth,
                    "candles": item.candles,
                    "candle_interval": item.candle_interval,
                },
                "sources": sources,
            }
        )

    return {
        "count": len(items),
        "source_coverage": {
            "trade": sum(1 for item in instruments if item.trades),
            "last_price": sum(1 for item in instruments if item.last_price),
            "orderbook": sum(1 for item in instruments if item.order_book_depth),
            "trading_status": sum(1 for item in instruments if item.info),
            "candle": sum(1 for item in instruments if item.candles),
        },
        "items": items,
    }


def _source_health_response(
    settings: RuntimeSettings,
    *,
    minutes: int,
    stale_after_minutes: int,
) -> dict[str, Any]:
    catalog = _configured_instrument_catalog(settings)
    raw_health_status = "unknown"
    raw_error: str | None = None
    raw_rows: list[dict[str, Any]] = []
    if settings.clickhouse_http_url:
        try:
            raw_rows = fetch_source_health(
                settings.clickhouse_http_url,
                minutes=minutes,
                username=settings.clickhouse_http_username,
                password=settings.clickhouse_http_password,
            )
            raw_health_status = "ok"
        except httpx.HTTPStatusError as exc:
            raw_health_status = "error"
            raw_error = f"ClickHouse HTTP {exc.response.status_code}"
        except httpx.RequestError as exc:
            raw_health_status = "error"
            raw_error = f"ClickHouse недоступен: {exc}"

    last_by_instrument: dict[str, dict[str, dict[str, Any]]] = {}
    for row in raw_rows:
        iid = str(row.get("instrument_id") or "")
        source = str(row.get("event_type") or "")
        if not iid or not source:
            continue
        last_by_instrument.setdefault(iid, {})[source] = {
            "last_source_time": row.get("last_source_time"),
            "event_count": int(row.get("event_count") or 0),
        }

    now = datetime.now(UTC)
    try:
        detector = load_detector_config(
            settings.detector_path,
            settings.detector_overrides_path,
        )
        detector_error = None
    except Exception as exc:
        detector = None
        detector_error = f"{type(exc).__name__}: {exc}"

    items: list[dict[str, Any]] = []
    for raw_item in catalog.get("items", []):
        item = dict(raw_item)
        iid = str(item.get("instrument_id") or "")
        subscriptions = (
            item.get("subscriptions")
            if isinstance(item.get("subscriptions"), dict)
            else {}
        )
        source_status = _instrument_source_status(
            subscriptions,
            last_by_instrument.get(iid, {}),
            now=now,
            stale_after_minutes=stale_after_minutes,
            clickhouse_status=raw_health_status,
        )
        availability = _instrument_signal_availability(
            iid,
            source_status,
            detector=detector,
            detector_error=detector_error,
        )
        item["source_health"] = source_status
        item["signal_availability"] = availability
        item["impossible_signal_types"] = [
            row for row in availability if not bool(row.get("enabled"))
        ]
        items.append(item)

    ok_sources = sum(
        1
        for item in items
        for source in (item.get("source_health") or {}).values()
        if source.get("status") == "ok"
    )
    return {
        "status": raw_health_status,
        "error": raw_error,
        "minutes": minutes,
        "stale_after_minutes": stale_after_minutes,
        "count": len(items),
        "ok_source_count": ok_sources,
        "items": items,
        "config_error": catalog.get("config_error"),
        "detector_error": detector_error,
    }


def _instrument_source_status(
    subscriptions: dict[str, Any],
    raw_events: dict[str, dict[str, Any]],
    *,
    now: datetime,
    stale_after_minutes: int,
    clickhouse_status: str,
) -> dict[str, dict[str, Any]]:
    subscribed = {
        "trade": bool(subscriptions.get("trades")),
        "last_price": bool(subscriptions.get("last_price")),
        "orderbook": bool(subscriptions.get("order_book_depth")),
        "trading_status": bool(subscriptions.get("info")),
        "candle": bool(subscriptions.get("candles")),
        "open_interest": bool(raw_events.get("open_interest")),
    }
    out: dict[str, dict[str, Any]] = {}
    stale_delta = timedelta(minutes=max(1, int(stale_after_minutes)))
    for source, is_subscribed in subscribed.items():
        row = raw_events.get(source)
        last_raw = row.get("last_source_time") if row else None
        last_dt = _parse_dt(last_raw)
        if not is_subscribed:
            status = "not_subscribed"
        elif clickhouse_status != "ok":
            status = "unknown"
        elif last_dt is None:
            status = "missing"
        elif now - last_dt > stale_delta:
            status = "stale"
        else:
            status = "ok"
        out[source] = {
            "subscribed": is_subscribed,
            "status": status,
            "last_source_time": last_dt.isoformat() if last_dt else last_raw,
            "event_count": int(row.get("event_count") or 0) if row else 0,
        }
    return out


def _instrument_signal_availability(
    instrument_id: str,
    source_status: dict[str, dict[str, Any]],
    *,
    detector: Any,
    detector_error: str | None,
) -> list[dict[str, Any]]:
    cfg = None
    if detector is not None:
        cfg = detector.per_instrument.get(instrument_id, detector.default)
    rows: list[dict[str, Any]] = []
    for definition in _SIGNAL_TYPE_DEFINITIONS:
        st = str(definition["signal_type"])
        if detector_error:
            rows.append(
                {
                    "signal_type": st,
                    "enabled": False,
                    "reason": "config_error",
                    "source": definition.get("source"),
                }
            )
            continue
        predicate = definition["enabled"]
        config_enabled = bool(predicate(cfg)) if cfg is not None else False
        if definition.get("requires_lead_lag_pairs"):
            config_enabled = config_enabled and bool(detector.lead_lag_pairs)
        if not config_enabled:
            rows.append(
                {
                    "signal_type": st,
                    "enabled": False,
                    "reason": "config_disabled",
                    "source": definition.get("source"),
                }
            )
            continue
        sources_all = tuple(definition.get("sources_all") or ())
        sources_any = tuple(definition.get("sources_any") or ())
        required = sources_all or sources_any
        if sources_all:
            source_reason = _all_sources_reason(sources_all, source_status)
        else:
            source_reason = _any_source_reason(sources_any, source_status)
        rows.append(
            {
                "signal_type": st,
                "enabled": source_reason == "enabled",
                "reason": source_reason,
                "source": definition.get("source"),
                "required_sources": list(required),
            }
        )
    return rows


def _all_sources_reason(
    sources: tuple[str, ...],
    source_status: dict[str, dict[str, Any]],
) -> str:
    statuses = [source_status.get(source, {}).get("status") for source in sources]
    if any(status == "not_subscribed" for status in statuses):
        return "source_not_subscribed"
    if any(status == "unknown" for status in statuses):
        return "source_unknown"
    if any(status in {"missing", "stale"} for status in statuses):
        return "source_stale"
    return "enabled"


def _any_source_reason(
    sources: tuple[str, ...],
    source_status: dict[str, dict[str, Any]],
) -> str:
    if not sources:
        return "enabled"
    statuses = [source_status.get(source, {}).get("status") for source in sources]
    if any(status == "ok" for status in statuses):
        return "enabled"
    if all(status == "not_subscribed" for status in statuses):
        return "source_not_subscribed"
    if any(status == "unknown" for status in statuses):
        return "source_unknown"
    return "source_stale"


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        dt = isoparse(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _accuracy_response_from_path(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {
            "status": "missing",
            "path": str(path),
            "summary": {
                "horizons": [],
                "by_type": [],
                "by_ticker": [],
                "by_quality_tier": [],
                "by_delivery_status": [],
            },
            "raw": {},
        }
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=500, detail=f"Невалидный JSON: {exc}") from exc
    if not isinstance(raw, dict):
        raw = {"value": raw}
    return {
        "status": "ok",
        "path": str(path),
        "summary": _accuracy_summary(raw),
        "raw": raw,
    }


def _accuracy_summary(raw: dict[str, Any]) -> dict[str, Any]:
    horizons: list[dict[str, Any]] = []
    by_horizon = raw.get("by_horizon")
    if isinstance(by_horizon, dict):
        for horizon, block in sorted(by_horizon.items(), key=lambda x: str(x[0])):
            if isinstance(block, dict):
                horizons.append(
                    {
                        "horizon": str(horizon),
                        "directional_hit_rate": block.get("directional_hit_rate"),
                        "directional_hits": block.get("directional_hits"),
                        "directional_misses": block.get("directional_misses"),
                        "directional_decided": block.get("directional_decided"),
                    }
                )
    else:
        horizons.append(
            {
                "horizon": str(raw.get("forward_bars", "1")),
                "directional_hit_rate": raw.get("directional_hit_rate"),
                "directional_hits": raw.get("directional_hits"),
                "directional_misses": raw.get("directional_misses"),
                "directional_decided": raw.get("directional_decided"),
            }
        )
    return {
        "horizons": horizons,
        "by_type": _accuracy_rows(raw, "by_type"),
        "by_ticker": _accuracy_rows(raw, "by_ticker"),
        "by_quality_tier": _accuracy_rows(raw, "by_quality_tier"),
        "by_delivery_status": _accuracy_rows(raw, "by_delivery_status"),
    }


def _accuracy_rows(raw: dict[str, Any], key: str) -> list[dict[str, Any]]:
    rows = raw.get(key)
    if isinstance(rows, list):
        return [row for row in rows if isinstance(row, dict)]
    by_horizon = raw.get("by_horizon")
    if not isinstance(by_horizon, dict):
        return []
    out: list[dict[str, Any]] = []
    for horizon, block in by_horizon.items():
        if isinstance(block, dict) and isinstance(block.get(key), list):
            out.extend({"horizon": str(horizon), **row} for row in block[key] if isinstance(row, dict))
    return out


class HealthResponse(BaseModel):
    """Ответ проверки живости процесса (без запроса к Postgres)."""

    status: str = Field(
        description="Обычно `ok`, если процесс принимает HTTP.",
    )
    runtime: dict[str, Any] = Field(
        default_factory=dict,
        description="Build/runtime fingerprint: app_version, commit_sha, build_time.",
    )


class ReadyResponse(BaseModel):
    """Готовность к трафику: проверка соединения с Postgres."""

    status: str = Field(description="`ready`, если БД отвечает на ping.")
    runtime: dict[str, Any] = Field(default_factory=dict)


class RecentSignalsResponse(BaseModel):
    """Список последних сигналов из таблицы Postgres."""

    items: list[dict[str, Any]] = Field(
        description=("Записи сигналов в том же виде, что возвращает хранилище."),
    )
    count: int = Field(description="Длина списка `items`.")


class SignalSummaryRow(BaseModel):
    """Одна строка агрегированной статистики по типу сигнала."""

    signal_type: str = Field(
        description="Имя типа сигнала (`signal_type`).",
    )
    signal_count: int = Field(
        description="Число срабатываний за окно.",
    )


class SignalSummaryResponse(BaseModel):
    """Сводка по типам сигналов за последние `minutes` минут."""

    items: list[SignalSummaryRow] = Field(
        description=("Строки сводки, отсортированные по убыванию счётчика."),
    )
    minutes: int = Field(
        description="Размер временного окна запроса в минутах.",
    )


class AdminFeedbackIn(BaseModel):
    """Разметка сигнала в админке."""

    signal_id: str
    label: str = Field(description="useful | noise | unsure")
    note: str = ""

    @field_validator("signal_id")
    @classmethod
    def _signal_uuid(cls, v: str) -> str:
        s = v.strip()
        uuid.UUID(s)
        return s

    @field_validator("label")
    @classmethod
    def _label_ok(cls, v: str) -> str:
        allowed = {"useful", "noise", "unsure"}
        if v.strip() not in allowed:
            raise ValueError(f"label must be one of: {', '.join(sorted(allowed))}")
        return v.strip()


class DeliverySimulationIn(BaseModel):
    """Dry-run delivery settings over recent stored signals."""

    preset: str = Field(
        default="current",
        description="current | conservative | admin_only_rollout",
    )
    type_rules_json: str = Field(default="")
    min_quality: int | None = Field(default=None, ge=0, le=100)
    max_per_hour: int | None = Field(default=None, ge=0, le=1000)
    instrument_cooldown_seconds: int | None = Field(default=None, ge=0, le=86_400)
    minutes: int = Field(default=1440, ge=0, le=10_080)
    limit: int = Field(default=200, ge=1, le=200)

    @field_validator("preset")
    @classmethod
    def _preset_ok(cls, v: str) -> str:
        value = (v or "current").strip().lower()
        allowed = {"current", "conservative", "admin_only_rollout"}
        if value not in allowed:
            raise ValueError(f"preset must be one of: {', '.join(sorted(allowed))}")
        return value


_ADMIN_ONLY_ROLLOUT_RULES = {
    "candle_range_spike": {"admin_only": True},
    "confirmed_impulse_long": {"admin_only": True},
    "confirmed_impulse_short": {"admin_only": True},
    "bull_trap_short": {"admin_only": True},
    "bear_trap_long": {"admin_only": True},
    "absorption_pinbar_long": {"admin_only": True},
    "absorption_pinbar_short": {"admin_only": True},
    "ib_sweep_long": {"admin_only": True},
    "ib_sweep_short": {"admin_only": True},
    "impulse_shelf_long": {"admin_only": True},
    "impulse_shelf_short": {"admin_only": True},
    "oi_squeeze_breakout_long": {"admin_only": True},
    "oi_squeeze_breakout_short": {"admin_only": True},
    "pdl_sweep_long": {"admin_only": True},
    "pdh_sweep_short": {"admin_only": True},
    "us_judas_long": {"admin_only": True},
    "us_judas_short": {"admin_only": True},
    "trapped_aggressor_long": {"admin_only": True},
    "trapped_aggressor_short": {"admin_only": True},
    "fvg_retest_long": {"admin_only": True},
    "fvg_retest_short": {"admin_only": True},
    "cross_metal_lead_lag_long": {"admin_only": True},
    "cross_metal_lead_lag_short": {"admin_only": True},
    "liquidity_vacuum": {"admin_only": True},
    "futures_positioning": {"admin_only": True},
    "obi_dynamics": {"admin_only": True},
    "open_interest_spike": {"admin_only": True},
    "aggressive_trade_burst": {"admin_only": True},
    "lead_lag_divergence": {"admin_only": True},
}


def _simulation_settings(
    settings: RuntimeSettings,
    body: DeliverySimulationIn,
) -> RuntimeSettings:
    min_quality = (
        90 if body.preset == "conservative" else settings.signal_delivery_min_quality
    )
    max_per_hour = settings.signal_delivery_max_per_hour
    cooldown = settings.signal_delivery_instrument_cooldown_seconds
    type_rules = settings.signal_delivery_type_rules_json
    if body.preset == "admin_only_rollout":
        try:
            parsed_rules = json.loads(type_rules or "{}")
        except json.JSONDecodeError:
            parsed_rules = {}
        if not isinstance(parsed_rules, dict):
            parsed_rules = {}
        parsed_rules.update(_ADMIN_ONLY_ROLLOUT_RULES)
        type_rules = json.dumps(parsed_rules, ensure_ascii=False)
    if body.min_quality is not None:
        min_quality = int(body.min_quality)
    if body.max_per_hour is not None:
        max_per_hour = int(body.max_per_hour)
    if body.instrument_cooldown_seconds is not None:
        cooldown = int(body.instrument_cooldown_seconds)
    if body.type_rules_json.strip():
        type_rules = body.type_rules_json.strip()
    return replace(
        settings,
        signal_delivery_enabled=True,
        signal_delivery_min_quality=min_quality,
        signal_delivery_min_quality_raw=str(min_quality),
        signal_delivery_max_per_hour=max_per_hour,
        signal_delivery_instrument_cooldown_seconds=cooldown,
        signal_delivery_type_rules_json=type_rules,
    )


def _row_to_signal(row: dict[str, Any]) -> TriggerSignal:
    detected_at = _parse_dt(row.get("detected_at")) or datetime.now(UTC)
    return TriggerSignal(
        signal_id=str(row.get("signal_id") or uuid.uuid4()),
        detected_at=detected_at,
        instrument_id=str(row.get("instrument_id") or ""),
        ticker=str(row.get("ticker") or ""),
        class_code=str(row.get("class_code") or ""),
        alias=str(row.get("alias") or row.get("ticker") or ""),
        source_event_type=str(row.get("source_event_type") or ""),
        signal_type=str(row.get("signal_type") or ""),
        severity=int(row.get("severity") or 1),
        metric_value=float(row.get("metric_value") or 0.0),
        baseline_value=float(row.get("baseline_value") or 0.0),
        z_score=float(row.get("z_score") or 0.0),
        window_seconds=int(row.get("window_seconds") or 0),
        summary=str(row.get("summary") or ""),
        payload=dict(row.get("payload") or {}),
        source_event_id=(
            str(row["source_event_id"])
            if row.get("source_event_id") is not None
            else None
        ),
        source_event_at=_parse_dt(row.get("source_event_at")),
        signal_schema_version=str(row.get("signal_schema_version") or "1.0.0"),
        expectation_catalog_version=(
            str(row["expectation_catalog_version"])
            if row.get("expectation_catalog_version") is not None
            else None
        ),
        detector_config_version=(
            str(row["detector_config_version"])
            if row.get("detector_config_version") is not None
            else None
        ),
        delivery_config_version=(
            str(row["delivery_config_version"])
            if row.get("delivery_config_version") is not None
            else None
        ),
        cost_model_version=(
            str(row["cost_model_version"])
            if row.get("cost_model_version") is not None
            else None
        ),
        provenance_status=str(row.get("provenance_status") or "legacy"),
    )


def _delivery_simulation_summary(
    rows: list[dict[str, Any]],
    *,
    total: int,
    sampled: int,
    preset: str,
    minutes: int,
) -> dict[str, Any]:
    by_status = _count_key(rows, "simulated_delivery_status")
    by_channel = _count_key(rows, "simulated_delivery_channel")
    by_priority = _count_key(rows, "simulated_delivery_priority")
    by_reason = _count_key(rows, "simulated_delivery_reason")
    changed = [
        row
        for row in rows
        if row.get("current_delivery_status") != row.get("simulated_delivery_status")
        or row.get("current_delivery_reason") != row.get("simulated_delivery_reason")
    ]
    return {
        "preset": preset,
        "minutes": minutes,
        "total_available": total,
        "sampled": sampled,
        "by_status": by_status,
        "by_channel": by_channel,
        "by_priority": by_priority,
        "by_reason": by_reason,
        "changed_count": len(changed),
        "changed_sample": changed[:20],
        "items": rows[:50],
    }


def _count_key(rows: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
    counts: dict[str, int] = {}
    for row in rows:
        value = str(row.get(key) or "unknown")
        counts[value] = counts.get(value, 0) + 1
    return [
        {"key": key_value, "count": count}
        for key_value, count in sorted(counts.items(), key=lambda x: (-x[1], x[0]))
    ]


def _iso_age_seconds(value: str | None) -> int | None:
    if not value:
        return None
    try:
        dt = isoparse(value)
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return max(0, int((datetime.now(UTC) - dt).total_seconds()))


def _redis_ping_status(redis_url: str | None) -> tuple[bool | None, str]:
    if not redis_url:
        return None, "REDIS_URL не задан; detector продолжит без сохранения state."
    try:
        import redis

        redis.Redis.from_url(redis_url, decode_responses=True).ping()
    except Exception as exc:
        return False, f"Redis недоступен: {type(exc).__name__}: {exc}"
    return True, "Redis доступен; detector state можно загрузить и сохранить."


def _pipeline_status(checks: list[dict[str, Any]]) -> str:
    statuses = {str(check.get("status") or "unknown") for check in checks}
    if "critical" in statuses:
        return "critical"
    if "warning" in statuses:
        return "warning"
    return "ok"


def _worker_pipeline_check(
    *,
    path: Path,
    expected_worker_id: str,
    check_id: str,
    label: str,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, Any]:
    base: dict[str, Any] = {"id": check_id, "label": label}
    try:
        snapshot = read_worker_health_snapshot(path)
    except FileNotFoundError:
        return {
            **base,
            "status": "critical",
            "detail": "Файл heartbeat отсутствует; работа процесса не подтверждена.",
            "reason_code": "heartbeat_missing",
        }
    except (OSError, UnicodeError, TypeError, ValueError) as exc:
        return {
            **base,
            "status": "critical",
            "detail": (
                "Heartbeat повреждён или недоступен; работа процесса не подтверждена "
                f"({type(exc).__name__})."
            ),
            "reason_code": "heartbeat_invalid",
        }

    if snapshot.worker_id != expected_worker_id:
        return {
            **base,
            "status": "critical",
            "detail": "Heartbeat принадлежит другому процессу; работа не подтверждена.",
            "reason_code": "heartbeat_invalid",
            "worker_state": snapshot.state.value,
        }

    now = clock().astimezone(UTC)
    raw_age_seconds = (now - snapshot.last_heartbeat_at).total_seconds()
    if raw_age_seconds < -30:
        return {
            **base,
            "status": "critical",
            "detail": "Время heartbeat находится в будущем; снимку нельзя доверять.",
            "reason_code": "heartbeat_invalid",
            "worker_state": snapshot.state.value,
            "last_at": snapshot.last_heartbeat_at.isoformat(),
        }
    age_seconds = max(0, int(raw_age_seconds))
    common = {
        **base,
        "worker_state": snapshot.state.value,
        "last_at": snapshot.last_heartbeat_at.isoformat(),
        "age_seconds": age_seconds,
        "stale_after_seconds": snapshot.stale_after_seconds,
    }
    if age_seconds > snapshot.stale_after_seconds:
        return {
            **common,
            "status": "critical",
            "detail": (
                f"Heartbeat устарел: {age_seconds} с без подтверждения работы "
                f"(порог {snapshot.stale_after_seconds} с)."
            ),
            "reason_code": "heartbeat_stale",
        }
    if snapshot.state is WorkerState.DEGRADED:
        return {
            **common,
            "status": "critical",
            "detail": (
                "Процесс сообщил об ошибке: "
                f"{snapshot.reason_code or 'worker_degraded'}."
            ),
            "reason_code": snapshot.reason_code or "worker_degraded",
            "consecutive_failures": snapshot.consecutive_failures,
        }
    if snapshot.state is WorkerState.STARTING:
        return {
            **common,
            "status": "warning",
            "detail": "Процесс запущен, но ещё не подтвердил успешный рабочий цикл.",
            "reason_code": "worker_starting",
        }
    return {
        **common,
        "status": "ok",
        "detail": "Процесс активен; heartbeat свежий.",
        "reason_code": None,
    }


def require_admin(
    request: Request,
    token: Annotated[str | None, Query(description="Значение ADMIN_API_TOKEN")] = None,
    x_admin_token: Annotated[str | None, Header(alias="X-Admin-Token")] = None,
) -> None:
    """Проверка токена для JSON-эндпоинтов админки."""
    settings: RuntimeSettings = request.app.state.settings
    expected = settings.admin_api_token
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="Админ API отключён: задайте переменную окружения ADMIN_API_TOKEN.",
        )
    import hmac as _hmac

    provided = (token or x_admin_token or "").strip()
    if not _hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(
            status_code=401,
            detail=(
                "Неверный или отсутствующий токен: query-параметр `token` "
                "или заголовок `X-Admin-Token`."
            ),
        )


def create_app() -> FastAPI:
    settings = RuntimeSettings.from_env(service_name="api")
    runtime = runtime_fingerprint()
    configure_logging(settings.log_level)
    fastapi_app = FastAPI(
        title="T-Invest Signal API",
        version=str(runtime.get("app_version") or "0.0.0+local"),
        description=(
            "Чтение накопленных аномалий рынка (сигналов), "
            "записанных сервисом детектора в Postgres. "
            "Источник данных — T-Invest MarketDataStream → Kafka → детектор."
        ),
        openapi_tags=[
            {
                "name": "health",
                "description": (
                    "Проверка доступности HTTP (`/health`) и готовности к "
                    "запросам с данными (`/ready`, Postgres)."
                ),
            },
            {
                "name": "signals",
                "description": "Выборки и агрегаты по таблице сигналов.",
            },
            {
                "name": "admin",
                "description": (
                    "Аналитика сигналов для настройки качества "
                    "(требуется ADMIN_API_TOKEN)."
                ),
            },
        ],
    )

    @fastapi_app.on_event("startup")
    def startup() -> None:
        fastapi_app.state.settings = settings
        fastapi_app.state.runtime = runtime
        fastapi_app.state.signal_store = create_postgres_signal_store_with_retry(
            settings,
            service_name="api",
        )
        fastapi_app.state.instrument_registry_cache = None

    _admin_limiter = AdminApiRateLimiter(settings.admin_api_rate_limit_per_minute)
    _admin_ips = settings.admin_api_allowed_ips

    @fastapi_app.middleware("http")
    async def admin_api_guard(request: Request, call_next):
        if not request.url.path.startswith("/admin/api"):
            return await call_next(request)
        ip = admin_client_ip(request)
        if _admin_ips is not None and ip not in _admin_ips:
            return JSONResponse(
                status_code=403,
                content={"detail": "admin api: IP not allowed"},
            )
        if not _admin_limiter.allow(ip or "unknown"):
            return JSONResponse(
                status_code=429,
                content={"detail": "admin api: rate limit exceeded"},
            )
        return await call_next(request)

    @fastapi_app.on_event("shutdown")
    def shutdown() -> None:
        signal_store = getattr(fastapi_app.state, "signal_store", None)
        if signal_store is not None:
            signal_store.close()

    @fastapi_app.get(
        "/health",
        tags=["health"],
        summary="Проверка живости",
        response_model=HealthResponse,
        responses={200: {"description": "Сервис принимает запросы."}},
    )
    def health() -> HealthResponse:
        """Возвращает статус без обращения к базе данных."""
        return HealthResponse(status="ok", runtime=runtime)

    @fastapi_app.get(
        "/ready",
        tags=["health"],
        summary="Готовность (Postgres)",
        response_model=ReadyResponse,
        responses={
            200: {"description": "База доступна."},
            503: {"description": "Нет соединения с Postgres."},
        },
    )
    def ready(request: Request) -> ReadyResponse:
        """Проверка ``SELECT 1`` через пул сигналов (для k8s/orchestrator readiness)."""
        store = request.app.state.signal_store
        try:
            ok = bool(store.ping())
        except Exception:
            ok = False
        if not ok:
            raise HTTPException(
                status_code=503,
                detail="postgres_unavailable",
            )
        return ReadyResponse(status="ready", runtime=runtime)

    @fastapi_app.get(
        "/signals/recent",
        tags=["signals"],
        summary="Последние сигналы",
        response_model=RecentSignalsResponse,
        responses={
            200: {"description": "Выборка из Postgres по убыванию времени."},
        },
    )
    def recent_signals(
        limit: Annotated[
            int,
            Query(
                ge=1,
                le=500,
                description="Максимум строк (ограничено и на стороне SQL).",
            ),
        ] = 50,
        instrument_id: Annotated[
            str | None,
            Query(
                description=(
                    "Фильтр по `instrument_id` (например `SBER_TQBR`). "
                    "Если не задан — все инструменты."
                ),
            ),
        ] = None,
    ) -> RecentSignalsResponse:
        """Последние сигналы; опционально фильтр по инструменту."""
        rows = fastapi_app.state.signal_store.fetch_recent(
            limit=limit, instrument_id=instrument_id
        )
        return RecentSignalsResponse(items=rows, count=len(rows))

    @fastapi_app.get(
        "/signals/summary",
        tags=["signals"],
        summary="Сводка по типам сигналов",
        response_model=SignalSummaryResponse,
        responses={
            200: {
                "description": ("Группировка COUNT по `signal_type` за окно времени."),
            },
        },
    )
    def signal_summary(
        minutes: Annotated[
            int,
            Query(
                ge=1,
                le=1440,
                description=("Окно в минутах от текущего момента (UTC на стороне БД)."),
            ),
        ] = 60,
    ) -> SignalSummaryResponse:
        """COUNT по каждому `signal_type` за указанный период."""
        raw_rows = fastapi_app.state.signal_store.fetch_summary(minutes=minutes)
        items = [SignalSummaryRow(**row) for row in raw_rows]
        return SignalSummaryResponse(items=items, minutes=minutes)

    @fastapi_app.get(
        "/admin",
        include_in_schema=False,
        response_class=HTMLResponse,
    )
    @fastapi_app.get(
        "/admin/",
        include_in_schema=False,
        response_class=HTMLResponse,
    )
    def admin_dashboard() -> HTMLResponse:
        """Интерактивная страница статистики (токен вводится в форме)."""
        if not _ADMIN_HTML_PATH.is_file():
            raise HTTPException(
                status_code=500,
                detail="Файл админки не найден на сервере.",
            )
        return HTMLResponse(_ADMIN_HTML_PATH.read_text(encoding="utf-8"))

    @fastapi_app.get(
        "/admin/admin_app.js",
        include_in_schema=False,
    )
    def admin_bundle_js() -> Response:
        """Клиентский SPA-бандл админки (без секретов)."""
        if not _ADMIN_JS_PATH.is_file():
            raise HTTPException(status_code=404, detail="admin_app.js not found")
        return Response(
            content=_ADMIN_JS_PATH.read_bytes(),
            media_type="application/javascript; charset=utf-8",
        )

    @fastapi_app.get(
        "/admin/vendor/chart.umd.min.js",
        include_in_schema=False,
    )
    def admin_chart_vendor() -> Response:
        """Chart.js с того же origin (без CDN), для сред без доступа к jsdelivr."""
        if not _ADMIN_CHART_JS_PATH.is_file():
            raise HTTPException(
                status_code=404,
                detail="chart.umd.min.js not found (run: curl vendor bundle into static/vendor/).",
            )
        return Response(
            content=_ADMIN_CHART_JS_PATH.read_bytes(),
            media_type="application/javascript; charset=utf-8",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    @fastapi_app.get(
        "/admin/api/overview",
        tags=["admin"],
        summary="Сводка для дашборда",
        dependencies=[Depends(require_admin)],
    )
    def admin_overview(
        minutes: Annotated[
            int,
            Query(
                ge=0,
                le=10_080,
                description="Окно в минутах; 0 — вся таблица (без фильтра по времени).",
            ),
        ] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_overview(minutes=minutes)

    @fastapi_app.get(
        "/admin/api/signals",
        tags=["admin"],
        summary="Страница сигналов для таблицы",
        dependencies=[Depends(require_admin)],
    )
    def admin_signals(
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
        minutes: Annotated[
            int,
            Query(
                ge=0,
                le=10_080,
                description="0 — все сигналы в таблице.",
            ),
        ] = 0,
        instrument_id: Annotated[
            str | None,
            Query(description="Фильтр по instrument_id."),
        ] = None,
        signal_type: Annotated[
            str | None,
            Query(description="Фильтр по signal_type."),
        ] = None,
        min_quality: Annotated[
            float | None,
            Query(description="Минимум quality_score из payload."),
        ] = None,
        quality_min: Annotated[float | None, Query()] = None,
        quality_max: Annotated[float | None, Query()] = None,
        delivery_status: Annotated[str | None, Query()] = None,
        feedback: Annotated[str | None, Query()] = None,
        severity: Annotated[int | None, Query(ge=1, le=3)] = None,
    ) -> dict[str, Any]:
        items, total = fastapi_app.state.signal_store.fetch_admin_signals_page(
            limit=limit,
            offset=offset,
            minutes=minutes,
            instrument_id=instrument_id,
            signal_type=signal_type,
            min_quality=min_quality,
            quality_min=quality_min,
            quality_max=quality_max,
            delivery_status=delivery_status,
            feedback=feedback,
            severity=severity,
        )
        return {
            "items": items,
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    @fastapi_app.get(
        "/admin/api/slices",
        tags=["admin"],
        summary="Доп. разрезы (heatmap UTC, повторы)",
        dependencies=[Depends(require_admin)],
    )
    def admin_slices(
        minutes: Annotated[
            int,
            Query(ge=0, le=10_080, description="0 — вся таблица."),
        ] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_slices(minutes=minutes)

    @fastapi_app.get(
        "/admin/api/delivery/overview",
        tags=["admin"],
        summary="Сводка delivery policy",
        dependencies=[Depends(require_admin)],
    )
    def admin_delivery_overview(
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_delivery_overview(
            minutes=minutes
        )

    @fastapi_app.get(
        "/admin/api/pipeline/status",
        tags=["admin"],
        summary="Статус контура сигналов и Telegram-доставки",
        dependencies=[Depends(require_admin)],
    )
    def admin_pipeline_status(
        request: Request,
        minutes: Annotated[int, Query(ge=1, le=10_080)] = 1440,
    ) -> dict[str, Any]:
        s = request.app.state.settings
        store = request.app.state.signal_store
        checks: list[dict[str, Any]] = []

        try:
            postgres_ok = bool(store.ping())
        except Exception as exc:
            postgres_ok = False
            postgres_detail = f"Postgres недоступен: {type(exc).__name__}: {exc}"
        else:
            postgres_detail = "Postgres доступен; detector может сохранять сигналы."
        checks.append(
            {
                "id": "postgres",
                "label": "Storage",
                "status": "ok" if postgres_ok else "critical",
                "detail": postgres_detail,
            }
        )

        redis_ok, redis_detail = _redis_ping_status(s.redis_url)
        checks.append(
            {
                "id": "redis",
                "label": "Detector state",
                "status": "ok" if redis_ok is True else "warning",
                "detail": redis_detail,
            }
        )

        telegram_configured = bool(s.telegram_bot_token and s.telegram_chat_id)
        checks.append(
            {
                "id": "telegram_config",
                "label": "Telegram config",
                "status": "ok" if telegram_configured else "critical",
                "detail": (
                    "TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID заданы."
                    if telegram_configured
                    else "Telegram отключён: задайте TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID."
                ),
            }
        )

        checks.append(
            {
                "id": "delivery_policy",
                "label": "Delivery policy",
                "status": "ok" if s.signal_delivery_enabled else "critical",
                "detail": (
                    "SIGNAL_DELIVERY_ENABLED=true; delivered сигналы уходят в sinks."
                    if s.signal_delivery_enabled
                    else "SIGNAL_DELIVERY_ENABLED=false; внешняя отправка выключена."
                ),
            }
        )

        # Existing deployments may not share worker snapshot files with the API
        # container yet. Once either path is explicitly configured, its file is
        # authoritative and every unreadable, stale, or degraded state fails
        # closed instead of being masked by old signal activity.
        if s.detector_health_snapshot_path is not None:
            checks.append(
                _worker_pipeline_check(
                    path=s.detector_health_snapshot_path,
                    expected_worker_id="detector",
                    check_id="detector_worker",
                    label="Detector worker",
                )
            )
        if s.delivery_health_snapshot_path is not None:
            checks.append(
                _worker_pipeline_check(
                    path=s.delivery_health_snapshot_path,
                    expected_worker_id="delivery_worker",
                    check_id="delivery_worker",
                    label="Delivery worker",
                )
            )

        overview = store.fetch_admin_overview(minutes=minutes)
        delivery = store.fetch_admin_delivery_overview(minutes=minutes)
        totals = overview.get("totals") or {}
        delivery_totals = delivery.get("totals") or {}
        recent_delivered = delivery.get("recent_delivered") or []
        last_signal_at = totals.get("last_detected_at")
        last_delivered_at = (
            recent_delivered[0].get("detected_at") if recent_delivered else None
        )
        generated = int(totals.get("total") or 0)
        delivered = int(delivery_totals.get("delivered") or 0)
        last_signal_age_seconds = _iso_age_seconds(last_signal_at)
        last_delivered_age_seconds = _iso_age_seconds(last_delivered_at)

        checks.append(
            {
                "id": "signal_generation",
                "label": "Signal generation",
                "status": "ok" if generated > 0 else "warning",
                "detail": (
                    f"За период сохранено сигналов: {generated}."
                    if generated > 0
                    else "За период нет сохранённых сигналов; проверьте ingestor/detector/Kafka или торговые часы."
                ),
                "last_at": last_signal_at,
                "age_seconds": last_signal_age_seconds,
            }
        )

        if delivered > 0:
            delivery_status = "ok"
            delivery_detail = f"За период delivered сигналов: {delivered}."
        elif generated > 0:
            delivery_status = "warning"
            delivery_detail = (
                "Сигналы сохраняются, но delivered за период нет; чаще всего их "
                "подавила delivery policy. Смотрите вкладку Delivery / Reasons."
            )
        else:
            delivery_status = "warning"
            delivery_detail = (
                "Нет generated сигналов, поэтому Telegram-доставка не проверялась."
            )
        checks.append(
            {
                "id": "telegram_delivery",
                "label": "Telegram delivery",
                "status": delivery_status,
                "detail": delivery_detail,
                "last_at": last_delivered_at,
                "age_seconds": last_delivered_age_seconds,
            }
        )

        status = _pipeline_status(checks)
        return {
            "runtime": request.app.state.runtime,
            "minutes": minutes,
            "status": status,
            "headline": {
                "ok": "Контур сигналов и Telegram-доставки выглядит рабочим.",
                "warning": "Контур работает с предупреждениями; детали ниже.",
                "critical": "Есть блокирующая проблема для Telegram-доставки.",
            }[status],
            "incident_note": (
                "Предыдущий сбой был таким: detector не мог стартовать без "
                "Postgres, а Redis тоже был остановлен; raw-события шли в Kafka, "
                "но новые сигналы не сохранялись и до Telegram не доходили."
            ),
            "checks": checks,
            "metrics": {
                "generated": generated,
                "delivered": delivered,
                "suppressed": int(delivery_totals.get("suppressed") or 0),
                "delivery_rate": delivery_totals.get("delivery_rate") or 0,
                "last_signal_at": last_signal_at,
                "last_signal_age_seconds": last_signal_age_seconds,
                "last_delivered_at": last_delivered_at,
                "last_delivered_age_seconds": last_delivered_age_seconds,
            },
        }

    @fastapi_app.get(
        "/admin/api/delivery/reasons",
        tags=["admin"],
        summary="Причины delivered/suppressed",
        dependencies=[Depends(require_admin)],
    )
    def admin_delivery_reasons(
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_delivery_reasons(
            minutes=minutes
        )

    @fastapi_app.post(
        "/admin/api/delivery/simulation",
        tags=["admin"],
        summary="Dry-run delivery policy over stored signals",
        dependencies=[Depends(require_admin)],
    )
    def admin_delivery_simulation(
        request: Request,
        body: DeliverySimulationIn,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        sim_settings = _simulation_settings(settings, body)
        items, total = fastapi_app.state.signal_store.fetch_admin_signals_page(
            limit=body.limit,
            offset=0,
            minutes=body.minutes,
        )
        policy = DeliveryPolicy(sim_settings)
        rows = sorted(items, key=lambda row: str(row.get("detected_at") or ""))
        simulated: list[dict[str, Any]] = []
        for row in rows:
            signal = _row_to_signal(row)
            out = policy.apply(signal)
            p = out.payload or {}
            simulated.append(
                {
                    "signal_id": out.signal_id,
                    "detected_at": out.detected_at.isoformat(),
                    "ticker": out.ticker,
                    "instrument_id": out.instrument_id,
                    "signal_type": out.signal_type,
                    "quality_score": p.get("quality_score"),
                    "current_delivery_status": row.get("delivery_status"),
                    "current_delivery_reason": row.get("delivery_reason"),
                    "simulated_delivery_status": p.get("delivery_status"),
                    "simulated_delivery_reason": p.get("delivery_reason"),
                    "simulated_delivery_rule": p.get("delivery_rule"),
                    "simulated_delivery_channel": p.get("delivery_channel"),
                    "simulated_delivery_priority": p.get("delivery_priority"),
                }
            )
        return _delivery_simulation_summary(
            simulated,
            total=total,
            sampled=len(items),
            preset=body.preset,
            minutes=body.minutes,
        )

    @fastapi_app.get(
        "/admin/api/calibration",
        tags=["admin"],
        summary="Матрица калибровки signal_type × quality × delivery × feedback",
        dependencies=[Depends(require_admin)],
    )
    def admin_calibration(
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_calibration(minutes=minutes)

    @fastapi_app.get(
        "/admin/api/feedback/overview",
        tags=["admin"],
        summary="Feedback quality by type/ticker/delivery",
        dependencies=[Depends(require_admin)],
    )
    def admin_feedback_overview(
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
    ) -> dict[str, Any]:
        return fastapi_app.state.signal_store.fetch_admin_feedback_overview(
            minutes=minutes
        )

    @fastapi_app.get(
        "/admin/api/settings",
        tags=["admin"],
        summary="Read-only runtime settings for the cockpit",
        dependencies=[Depends(require_admin)],
    )
    def admin_settings(request: Request) -> dict[str, Any]:
        s = request.app.state.settings
        return {
            "runtime": request.app.state.runtime,
            "delivery": {
                "enabled": s.signal_delivery_enabled,
                "min_quality": s.signal_delivery_min_quality,
                "max_per_hour": s.signal_delivery_max_per_hour,
                "instrument_cooldown_seconds": (
                    s.signal_delivery_instrument_cooldown_seconds
                ),
                "type_rules_json_configured": bool(s.signal_delivery_type_rules_json),
                "legacy_signal_min_quality_score": s.signal_min_quality_score,
            },
            "paths": {
                "detectors_config": str(s.detector_path),
                "detectors_overrides_config": str(s.detector_overrides_path),
                "instruments_config": str(s.instruments_path),
                "signal_accuracy_json_path": str(s.signal_accuracy_json_path),
            },
            "kafka": {
                "raw_topic": s.kafka_raw_topic,
                "signal_topic": s.kafka_signal_topic,
                "signal_value_format": s.kafka_signal_value_format,
            },
            "signals": _configured_signal_catalog(s),
        }

    @fastapi_app.get(
        "/admin/api/accuracy",
        tags=["admin"],
        summary="JSON офлайн-оценки (duckdb_label_signals)",
        dependencies=[Depends(require_admin)],
    )
    def admin_accuracy(request: Request) -> dict[str, Any]:
        path = request.app.state.settings.signal_accuracy_json_path
        return _accuracy_response_from_path(path)

    @fastapi_app.get(
        "/admin/api/source-health",
        tags=["admin"],
        summary="Raw source freshness by instrument",
        dependencies=[Depends(require_admin)],
    )
    def admin_source_health(
        request: Request,
        minutes: Annotated[int, Query(ge=1, le=10_080)] = 1440,
        stale_after_minutes: Annotated[int, Query(ge=1, le=1440)] = 15,
    ) -> dict[str, Any]:
        return _source_health_response(
            request.app.state.settings,
            minutes=minutes,
            stale_after_minutes=stale_after_minutes,
        )

    @fastapi_app.get(
        "/admin/api/instrument-insights/{instrument_id}",
        tags=["admin"],
        summary="Instrument market statistics and microstructure card",
        dependencies=[Depends(require_admin)],
    )
    def admin_instrument_insights(
        request: Request,
        instrument_id: str,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        catalog = _configured_instrument_catalog(settings)
        by_id = {
            str(item.get("instrument_id")): dict(item)
            for item in catalog.get("items", [])
        }
        instrument = by_id.get(instrument_id)
        if instrument is None:
            raise HTTPException(
                status_code=404, detail="Инструмент не найден в конфиге"
            )
        if not settings.clickhouse_http_url:
            return {
                "status": "unavailable",
                "instrument": instrument,
                "reason_code": "clickhouse_not_configured",
                "message_ru": "CLICKHOUSE_HTTP_URL не задан — рыночная статистика инструмента недоступна.",
            }
        try:
            insights = fetch_instrument_insights(
                settings.clickhouse_http_url,
                instrument_id=instrument_id,
                username=settings.clickhouse_http_username,
                password=settings.clickhouse_http_password,
            )
        except httpx.HTTPStatusError as exc:
            return {
                "status": "unavailable",
                "instrument": instrument,
                "reason_code": "clickhouse_http_error",
                "message_ru": f"ClickHouse HTTP {exc.response.status_code}: статистика инструмента недоступна.",
            }
        except Exception as exc:
            return {
                "status": "unavailable",
                "instrument": instrument,
                "reason_code": "clickhouse_query_failed",
                "message_ru": f"{type(exc).__name__}: статистика инструмента недоступна.",
            }
        return {
            **insights,
            "instrument": instrument,
        }

    @fastapi_app.get(
        "/admin/api/signal/{signal_id}",
        tags=["admin"],
        summary="Один сигнал по UUID",
        dependencies=[Depends(require_admin)],
    )
    def admin_signal_one(signal_id: str) -> dict[str, Any]:
        try:
            uuid.UUID(signal_id.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="signal_id должен быть UUID"
            ) from exc
        row = fastapi_app.state.signal_store.fetch_admin_signal_by_id(signal_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Сигнал не найден")
        return row

    @fastapi_app.get(
        "/admin/api/instruments",
        tags=["admin"],
        summary="Configured instrument universe with activity stats",
        dependencies=[Depends(require_admin)],
    )
    def admin_instruments_list(
        request: Request,
        *,
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
        resolve: Annotated[
            bool,
            Query(
                description="Resolve FIGI/UID through T-Invest; slower and needs token."
            ),
        ] = False,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        catalog = _configured_instrument_catalog(settings)
        activity = fastapi_app.state.signal_store.fetch_admin_instrument_activity(
            minutes=minutes
        )

        metadata_by_id: dict[str, Any] = {}
        if resolve:
            if not (settings.tinvest_token or "").strip():
                raise HTTPException(
                    status_code=503,
                    detail="TINVEST_TOKEN не задан — resolve через T-Invest недоступен.",
                )
            reg, new_cache = resolve_instrument_registry(
                settings,
                getattr(request.app.state, "instrument_registry_cache", None),
            )
            request.app.state.instrument_registry_cache = new_cache
            metadata_by_id = {m.instrument_id: m for m in reg}

        items: list[dict[str, Any]] = []
        for raw in catalog.get("items", []):
            item = dict(raw)
            stat = dict(activity.get(str(item.get("instrument_id")), {}))
            total = int(stat.get("total") or 0)
            delivered = int(stat.get("delivered") or 0)
            item.update(
                {
                    "total": total,
                    "delivered": delivered,
                    "suppressed": int(stat.get("suppressed") or 0),
                    "unknown": int(stat.get("unknown") or 0),
                    "delivery_rate": (delivered / total) if total else 0.0,
                    "avg_quality": stat.get("avg_quality"),
                    "last_detected_at": stat.get("last_detected_at"),
                    "has_activity": total > 0,
                }
            )
            meta = metadata_by_id.get(str(item.get("instrument_id")))
            if meta is not None:
                item.update({"figi": meta.figi, "uid": meta.uid, "resolved": True})
            else:
                item.update({"figi": None, "uid": None, "resolved": False})
            items.append(item)

        return {
            "items": items,
            "count": len(items),
            "active_count": sum(1 for item in items if item["has_activity"]),
            "minutes": minutes,
            "source_coverage": catalog.get("source_coverage", {}),
            "config_error": catalog.get("config_error"),
        }

    @fastapi_app.get(
        "/admin/api/instruments/resolve",
        tags=["admin"],
        summary="Resolved instrument metadata from T-Invest",
        dependencies=[Depends(require_admin)],
    )
    def admin_instruments_resolve(request: Request) -> dict[str, Any]:
        settings = request.app.state.settings
        if not (settings.tinvest_token or "").strip():
            raise HTTPException(
                status_code=503,
                detail="TINVEST_TOKEN не задан — список инструментов недоступен.",
            )
        reg, new_cache = resolve_instrument_registry(
            settings,
            getattr(request.app.state, "instrument_registry_cache", None),
        )
        request.app.state.instrument_registry_cache = new_cache
        items = [
            {
                "instrument_id": m.instrument_id,
                "ticker": m.ticker,
                "class_code": m.class_code,
                "alias": m.alias,
                "figi": m.figi,
                "uid": m.uid,
            }
            for m in reg
        ]
        return {"items": items, "count": len(items)}

    @fastapi_app.get(
        "/admin/api/instruments/{instrument_id}/market-values",
        tags=["admin"],
        summary="Unary GetMarketValues по instrument_id из конфига",
        dependencies=[Depends(require_admin)],
    )
    def admin_instrument_market_values(
        request: Request,
        instrument_id: str,
        value_types: Annotated[
            str | None,
            Query(
                description=(
                    "Список через запятую: last_price, open_interest, close_price, "
                    "evening, theor, dealer. Пусто — last_price,open_interest,close_price."
                ),
            ),
        ] = None,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        if not (settings.tinvest_token or "").strip():
            raise HTTPException(
                status_code=503,
                detail="TINVEST_TOKEN не задан — unary-запросы к T-Invest недоступны.",
            )
        try:
            parsed_types = parse_market_value_types_csv(value_types or "")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        reg, new_cache = resolve_instrument_registry(
            settings,
            getattr(request.app.state, "instrument_registry_cache", None),
        )
        request.app.state.instrument_registry_cache = new_cache
        meta = reg.resolve(instrument_id=instrument_id.strip())
        if meta is None:
            raise HTTPException(
                status_code=404,
                detail=f"instrument_id не найден в {settings.instruments_path}: {instrument_id}",
            )
        try:
            resp = fetch_market_values(
                settings,
                instrument_uid=meta.uid,
                value_types=parsed_types,
            )
        except TinvestRequestError as exc:
            raise HTTPException(
                status_code=502, detail=f"T-Invest GetMarketValues: {exc}"
            ) from exc
        return {
            "instrument_id": meta.instrument_id,
            "instrument_uid": meta.uid,
            "ticker": meta.ticker,
            "class_code": meta.class_code,
            "requested_value_types": [vt.name for vt in parsed_types],
            "response": json_friendly(resp),
        }

    @fastapi_app.get(
        "/admin/api/instruments/{instrument_id}/tech-analysis",
        tags=["admin"],
        summary="Unary GetTechAnalysis по instrument_id из конфига",
        dependencies=[Depends(require_admin)],
    )
    def admin_instrument_tech_analysis(
        request: Request,
        instrument_id: str,
        indicator: Annotated[
            str,
            Query(description="rsi | ema | sma | bb | macd"),
        ] = "rsi",
        interval: Annotated[
            str,
            Query(
                description=(
                    "1m, 5m, 15m, 1h, 1d, 2m, 3m, 10m, 30m, 2h, 4h, week, month"
                ),
            ),
        ] = "1h",
        type_of_price: Annotated[
            str, Query(description="close | open | high | low | avg")
        ] = "close",
        length: Annotated[int, Query(ge=1, le=500)] = 14,
        window_minutes: Annotated[
            int,
            Query(
                ge=5,
                le=60 * 24 * 365,
                description="Окно [to − window, to], to = сейчас UTC.",
            ),
        ] = 1440,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        if not (settings.tinvest_token or "").strip():
            raise HTTPException(
                status_code=503,
                detail="TINVEST_TOKEN не задан — unary-запросы к T-Invest недоступны.",
            )
        try:
            ind = parse_indicator_type(indicator)
            ival = parse_indicator_interval(interval)
            top = parse_type_of_price(type_of_price)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        reg, new_cache = resolve_instrument_registry(
            settings,
            getattr(request.app.state, "instrument_registry_cache", None),
        )
        request.app.state.instrument_registry_cache = new_cache
        meta = reg.resolve(instrument_id=instrument_id.strip())
        if meta is None:
            raise HTTPException(
                status_code=404,
                detail=f"instrument_id не найден в {settings.instruments_path}: {instrument_id}",
            )
        now = datetime.now(UTC)
        from_ts = now - timedelta(minutes=window_minutes)
        try:
            resp = fetch_tech_analysis(
                settings,
                instrument_uid=meta.uid,
                indicator_type=ind,
                interval=ival,
                type_of_price=top,
                length=length,
                from_=from_ts,
                to=now,
            )
        except TinvestRequestError as exc:
            raise HTTPException(
                status_code=502, detail=f"T-Invest GetTechAnalysis: {exc}"
            ) from exc
        return {
            "instrument_id": meta.instrument_id,
            "instrument_uid": meta.uid,
            "ticker": meta.ticker,
            "class_code": meta.class_code,
            "indicator": ind.name,
            "interval": ival.name,
            "type_of_price": top.name,
            "length": length,
            "from": from_ts.isoformat(),
            "to": now.isoformat(),
            "response": json_friendly(resp),
        }

    @fastapi_app.get(
        "/admin/api/signal/{signal_id}/context",
        tags=["admin"],
        summary="Сырые события ClickHouse вокруг времени сигнала",
        dependencies=[Depends(require_admin)],
    )
    def admin_signal_context(
        request: Request,
        signal_id: str,
        seconds_before: Annotated[int, Query(ge=10, le=3600)] = 120,
        seconds_after: Annotated[int, Query(ge=10, le=3600)] = 120,
    ) -> dict[str, Any]:
        settings = request.app.state.settings
        if not settings.clickhouse_http_url:
            raise HTTPException(
                status_code=503,
                detail="CLICKHOUSE_HTTP_URL не задан — контекст недоступен.",
            )
        try:
            uuid.UUID(signal_id.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="signal_id должен быть UUID"
            ) from exc
        row = fastapi_app.state.signal_store.fetch_admin_signal_by_id(signal_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Сигнал не найден")
        center = isoparse(row["detected_at"])
        start = center - timedelta(seconds=seconds_before)
        end = center + timedelta(seconds=seconds_after)
        try:
            events = fetch_raw_events_window(
                settings.clickhouse_http_url,
                instrument_id=row["instrument_id"],
                start=start,
                end=end,
                username=settings.clickhouse_http_username,
                password=settings.clickhouse_http_password,
            )
        except httpx.HTTPStatusError as exc:
            body = (exc.response.text or "")[:800]
            raise HTTPException(
                status_code=502,
                detail=(
                    f"ClickHouse HTTP {exc.response.status_code}: {body}. "
                    "Проверьте, что выполнен clickhouse-init и есть БД signal_engine."
                ),
            ) from exc
        except httpx.RequestError as exc:
            raise HTTPException(
                status_code=502,
                detail=f"ClickHouse недоступен: {exc}",
            ) from exc
        return {
            "signal_id": signal_id,
            "instrument_id": row["instrument_id"],
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            "events": events,
            "event_count": len(events),
        }

    @fastapi_app.post(
        "/admin/api/feedback",
        tags=["admin"],
        summary="Сохранить разметку полезно/шум",
        dependencies=[Depends(require_admin)],
    )
    def admin_feedback_save(body: AdminFeedbackIn) -> dict[str, str]:
        try:
            uuid.UUID(body.signal_id.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="signal_id должен быть UUID"
            ) from exc
        try:
            fastapi_app.state.signal_store.upsert_admin_feedback(
                signal_id=body.signal_id.strip(),
                label=body.label,
                note=body.note,
            )
        except Exception as exc:
            if "ForeignKeyViolation" in type(exc).__name__ or "foreign key" in str(exc).lower():
                raise HTTPException(status_code=404, detail="Сигнал не найден") from exc
            raise
        return {"status": "ok"}

    @fastapi_app.get(
        "/admin/api/signals/export.csv",
        tags=["admin"],
        summary="Экспорт отфильтрованных сигналов в CSV (до 20k строк)",
        dependencies=[Depends(require_admin)],
    )
    def admin_signals_export_csv(
        minutes: Annotated[int, Query(ge=0, le=10_080)] = 0,
        instrument_id: Annotated[str | None, Query()] = None,
        signal_type: Annotated[str | None, Query()] = None,
        min_quality: Annotated[float | None, Query()] = None,
        quality_min: Annotated[float | None, Query()] = None,
        quality_max: Annotated[float | None, Query()] = None,
        delivery_status: Annotated[str | None, Query()] = None,
        feedback: Annotated[str | None, Query()] = None,
        severity: Annotated[int | None, Query(ge=1, le=3)] = None,
    ) -> StreamingResponse:
        store = fastapi_app.state.signal_store

        def rows_iter() -> Iterator[list[str]]:
            offset = 0
            page = 500
            max_rows = 20_000
            while offset < max_rows:
                items, total = store.fetch_admin_signals_page(
                    limit=page,
                    offset=offset,
                    minutes=minutes,
                    instrument_id=instrument_id,
                    signal_type=signal_type,
                    min_quality=min_quality,
                    quality_min=quality_min,
                    quality_max=quality_max,
                    delivery_status=delivery_status,
                    feedback=feedback,
                    severity=severity,
                )
                if not items:
                    break
                for r in items:
                    p = r.get("payload")
                    if not isinstance(p, dict):
                        p = {}
                    def _csv_safe(val: object) -> str:
                        s = str(val if val is not None else "")
                        return f"'{s}" if s.startswith(("=", "+", "-", "@", "\t", "\r")) else s

                    yield [
                        _csv_safe(r.get("signal_id", "")),
                        _csv_safe(r.get("detected_at", "")),
                        _csv_safe(r.get("instrument_id", "")),
                        _csv_safe(r.get("ticker", "")),
                        _csv_safe(r.get("signal_type", "")),
                        _csv_safe(r.get("severity", "")),
                        _csv_safe(r.get("z_score", "")),
                        _csv_safe(r.get("quality_score") or p.get("quality_score") or ""),
                        _csv_safe(r.get("delivery_status") or ""),
                        _csv_safe(r.get("delivery_reason") or ""),
                        _csv_safe((r.get("summary") or "").replace("\r", " ").replace("\n", " ")),
                        _csv_safe(r.get("admin_feedback_label") or ""),
                    ]
                offset += len(items)
                if offset >= total:
                    break

        def gen() -> Iterator[bytes]:
            buf = io.StringIO()
            writer = csv.writer(buf, delimiter=";", quoting=csv.QUOTE_MINIMAL)
            writer.writerow(
                [
                    "signal_id",
                    "detected_at",
                    "instrument_id",
                    "ticker",
                    "signal_type",
                    "severity",
                    "z_score",
                    "quality_score",
                    "delivery_status",
                    "delivery_reason",
                    "summary",
                    "admin_feedback",
                ],
            )
            yield ("\ufeff" + buf.getvalue()).encode("utf-8")
            buf.seek(0)
            buf.truncate(0)
            for row in rows_iter():
                writer.writerow(row)
                yield buf.getvalue().encode("utf-8")
                buf.seek(0)
                buf.truncate(0)

        return StreamingResponse(
            gen(),
            media_type="text/csv; charset=utf-8",
            headers={
                "Content-Disposition": 'attachment; filename="signals_export.csv"'
            },
        )

    @fastapi_app.get("/admin/api/radar", dependencies=[Depends(require_admin)])
    def admin_radar() -> dict[str, Any]:
        """Market Regime, Global Quotes, Calendar, and bounded NewsHub clusters."""
        from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
        from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
        from tinvest_signal_engine.adapters.redis_market_regime import (
            RedisMarketRegimeStore,
        )
        from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
        from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return {"status": "redis_unavailable", "regime": None, "global_quotes": [], "news": [], "llm_budget": None}
        regime_store = RedisMarketRegimeStore(rc)
        regime = regime_store.load_regime()
        quotes = regime_store.load_global_quotes()
        news_hub = RedisNewsHubStore(rc)
        raw_clusters = news_hub.recent_clusters(limit=60, min_impact=0)
        diverse = rank_diverse_news(
            raw_clusters,
            limit=12,
            max_per_lead=1,
            max_per_category=3,
        )
        clusters = diverse[:25]
        budget = RedisLlmBudgetStore(rc).snapshot()
        from tinvest_signal_engine.domain.news_intelligence import TIER1_NEWS_SOURCES

        feeds_raw = news_hub.load_feed_health()
        feeds_tiered = {
            name: {"status": st, "tier": 1 if name.lower() in TIER1_NEWS_SOURCES else 2}
            for name, st in feeds_raw.items()
        }
        from tinvest_signal_engine.domain.reliable_processing import (
            summarize_delivery_outbox_counts,
        )

        latency_24h: dict[str, float | int | None] = {
            "p50_s": None,
            "p95_s": None,
            "count": 0,
            "delivered_24h": 0,
            "failed_24h": 0,
            "failed_transport_24h": 0,
            "policy_suppressed_24h": 0,
            "dead_letter_24h": 0,
            "in_flight_24h": 0,
            "total_24h": 0,
        }
        try:
            import psycopg

            with psycopg.connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_database,
                user=settings.postgres_username,
                password=settings.postgres_password,
                connect_timeout=3,
            ) as conn, conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        count(*),
                        percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch from (d.delivered_at - ms.detected_at))),
                        percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from (d.delivered_at - ms.detected_at)))
                    FROM delivery_outbox d
                    JOIN market_signals ms ON ms.signal_id = d.signal_id
                    WHERE d.status = 'delivered'
                      AND d.delivered_at >= now() - interval '24 hours'
                      AND d.delivered_at >= ms.detected_at
                    """
                )
                row = cur.fetchone()
                if row and int(row[0] or 0) > 0:
                    latency_24h["count"] = int(row[0])
                    latency_24h["p50_s"] = round(float(row[1]), 2) if row[1] is not None else None
                    latency_24h["p95_s"] = round(float(row[2]), 2) if row[2] is not None else None
                cur.execute(
                    """
                    SELECT status, last_error_code, count(*)
                    FROM delivery_outbox
                    WHERE created_at >= now() - interval '24 hours'
                    GROUP BY status, last_error_code
                    """
                )
                counts = summarize_delivery_outbox_counts(cur.fetchall() or ())
                latency_24h.update(counts)
        except Exception as exc:
            logger.debug("Ignored recoverable error: %s", type(exc).__name__)
        return {
            "status": "ok",
            "regime": regime.to_dict() if regime else None,
            "global_quotes": [q.to_dict() for q in quotes],
            "news": [{**c.to_dict(), "title": clean_news_headline(c.title)} for c in clusters],
            "feed_health": feeds_raw,
            "feed_health_tiered": feeds_tiered,
            "delivery_latency_24h": latency_24h,
            "llm_budget": budget.to_dict(),
        }

    @fastapi_app.get("/admin/api/shadow-lab", dependencies=[Depends(require_admin)])
    def admin_shadow_lab() -> dict[str, Any]:
        """Latest Shadow Lab evaluation summary, effective modes, overrides, and audit log."""
        import json as _json

        from tinvest_signal_engine.config import load_detector_rotation_config
        from tinvest_signal_engine.domain.detector_overrides_control import (
            build_override_summary,
            resolve_detector_effective_state,
        )
        from tinvest_signal_engine.domain.shadow_evaluation import (
            shadow_promotion_criteria_dict,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client
        from tinvest_signal_engine.services.shadow_evaluator import (
            _load_manual_overrides,
        )

        rc = build_redis_client()
        if rc is None:
            return {"status": "redis_unavailable", "detectors": [], "audit": []}

        def _load_obj(key: str) -> dict[str, Any]:
            raw_v = rc.get(key)
            if not raw_v:
                return {}
            try:
                t = raw_v.decode("utf-8") if isinstance(raw_v, (bytes, bytearray)) else str(raw_v)
                obj = _json.loads(t)
                return obj if isinstance(obj, dict) else {}
            except Exception:
                return {}

        data = _load_obj("shadow:audit:latest")
        policy = _load_obj("shadow:policy:state")
        shadow_ov = _load_manual_overrides(rc, "shadow:manual:overrides")
        live_ov = _load_manual_overrides(rc, "detector:manual:overrides")
        rotation = load_detector_rotation_config()
        audit_raw = rc.lrange("cockpit:detector:audit", 0, 29) or []
        audit_log = []
        for entry in audit_raw:
            try:
                t = entry.decode("utf-8") if isinstance(entry, (bytes, bytearray)) else str(entry)
                audit_log.append(_json.loads(t))
            except Exception as exc:
                logger.debug("Ignored recoverable error: %s", type(exc).__name__)
                continue

        def _enrich_row(row: dict[str, Any], *, scope: str, default_mode: str) -> dict[str, Any]:
            st = str(row.get("signal_type") or "")
            resolved = resolve_detector_effective_state(
                st,
                policy_state=policy,
                shadow_overrides=shadow_ov,
                live_overrides=live_ov,
                default_mode=default_mode,
                config_shadow_types=rotation.force_shadow_types,
                config_promote_shadow_types=rotation.promote_shadow_types,
            )
            return {
                **row,
                "scope": scope,
                "effective_mode": resolved.effective_mode,
                "manual_override": resolved.manual_override,
                "override_source": resolved.override_source,
                "is_manual": resolved.is_manual,
                "mode_reason_code": resolved.reason_code,
                "quiet_hours_guarded": st in rotation.quiet_hours_blocked_types,
            }

        detectors = [
            _enrich_row(d, scope="shadow", default_mode="SHADOW")
            for d in (data.get("detectors") or [])
            if isinstance(d, dict)
        ]
        extra_live_fields: dict[str, Any] = {}
        visible_ids = {str(d.get("signal_type") or "") for d in detectors if d.get("signal_type")}
        for live_key in ("live_detectors", "live_detectors_14d"):
            raw_live = data.get(live_key)
            if isinstance(raw_live, list):
                enriched_live = [
                    _enrich_row(d, scope="live", default_mode="LIVE")
                    for d in raw_live
                    if isinstance(d, dict)
                ]
                extra_live_fields[live_key] = enriched_live
                visible_ids.update(
                    str(d.get("signal_type") or "") for d in enriched_live if d.get("signal_type")
                )

        ov_summary = build_override_summary(
            shadow_ov,
            live_ov,
            visible_detector_ids=visible_ids,
        )
        ov_summary["audit_log_count"] = len(audit_log)
        lifecycle_transitions: list[dict[str, object]] = []
        lifecycle_recalibrations: dict[str, dict[str, object]] = {}
        with contextlib.suppress(Exception):
            from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
                RedisShadowLifecycleStore,
            )

            lc_store = RedisShadowLifecycleStore(rc)
            lifecycle_transitions = [t.to_dict() for t in lc_store.list_recent_transitions(limit=20)]
            lifecycle_recalibrations = {
                k: v.to_dict() for k, v in lc_store.load_recalibrations().items()
            }
        return {
            "status": "ok" if data else "empty",
            **data,
            **extra_live_fields,
            "detectors": detectors,
            "policy_state": policy,
            "promotion_criteria": shadow_promotion_criteria_dict(),
            "rotation_config": rotation.to_dict(),
            "lifecycle_transitions": lifecycle_transitions,
            "recalibrations": lifecycle_recalibrations,
            "manual_overrides": {
                "shadow": shadow_ov,
                "live": live_ov,
                "merged": ov_summary["merged"],
                "sources": ov_summary["sources"],
            },
            "override_summary": ov_summary,
            "audit": audit_log,
        }

    @fastapi_app.post("/admin/api/detectors/toggle", dependencies=[Depends(require_admin)])
    def admin_toggle_detector(body: dict[str, Any]) -> dict[str, Any]:
        """Hot toggle a live or shadow detector (LIVE | SHADOW | OFF) without restarting detector-1."""
        import json as _json
        from datetime import UTC, datetime
        from pathlib import Path as _Path

        from tinvest_signal_engine.domain.detector_overrides_control import (
            DetectorToggleAuditEntry,
            merge_manual_overrides,
            validate_detector_toggle,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client
        from tinvest_signal_engine.services.shadow_evaluator import (
            _load_manual_overrides,
        )

        try:
            cmd = validate_detector_toggle(
                detector_id=str(body.get("detector_id") or ""),
                mode=str(body.get("mode") or ""),
                scope=str(body.get("scope") or "shadow"),
                actor=str(body.get("actor") or "admin"),
                reason=str(body.get("reason") or ""),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        rc = build_redis_client()
        if rc is None:
            raise HTTPException(status_code=503, detail="Redis unavailable")
        redis_key = "shadow:manual:overrides" if cmd.scope == "shadow" else "detector:manual:overrides"
        other_key = "detector:manual:overrides" if cmd.scope == "shadow" else "shadow:manual:overrides"
        cur_map = _load_manual_overrides(rc, redis_key)
        other_map = _load_manual_overrides(rc, other_key)
        old_mode = merge_manual_overrides(cur_map, other_map).get(cmd.detector_id) or "AUTO"
        cur_map[cmd.detector_id] = cmd.new_mode
        def _redis_key_type(key: str) -> str:
            key_type = rc.type(key)
            return (
                key_type.decode("utf-8")
                if isinstance(key_type, (bytes, bytearray))
                else str(key_type)
            )

        def _write_override(key: str, payload: dict[str, str], field: str, value: str | None) -> None:
            try:
                ktype = _redis_key_type(key)
            except Exception as exc:
                raise HTTPException(
                    status_code=503,
                    detail="Не удалось проверить тип ключа overrides в Redis",
                ) from exc
            if ktype == "hash":
                if value is None:
                    rc.hdel(key, field)
                else:
                    rc.hset(key, field, value)
            elif ktype in {"none", "string"}:
                rc.set(key, _json.dumps(payload, ensure_ascii=False))
            else:
                raise HTTPException(
                    status_code=503,
                    detail=f"Неожиданный тип ключа overrides в Redis: {ktype}",
                )

        _write_override(redis_key, cur_map, cmd.detector_id, cmd.new_mode)

        # Remove duplicate/conflicting entry from the opposite scope to prevent split-brain.
        other_changed = False
        if cmd.detector_id in other_map:
            other_map.pop(cmd.detector_id, None)
            other_changed = True
            with contextlib.suppress(Exception):
                _write_override(other_key, other_map, cmd.detector_id, None)

        ov_dir = _Path("/var/lib/investment-signals-pro/runtime-health")
        ov_files = [
            (
                ov_dir / ("shadow-manual-overrides.json" if cmd.scope == "shadow" else "detector-manual-overrides.json"),
                cur_map,
            )
        ]
        if other_changed:
            ov_files.append(
                (
                    ov_dir / ("detector-manual-overrides.json" if cmd.scope == "shadow" else "shadow-manual-overrides.json"),
                    other_map,
                )
            )
        for ov_file, payload_map in ov_files:
            try:
                import tempfile as _tmpfile

                ov_file.parent.mkdir(parents=True, exist_ok=True)
                fd, tmp_name = _tmpfile.mkstemp(
                    prefix=f".{ov_file.name}.",
                    suffix=".tmp",
                    dir=str(ov_file.parent),
                )
                tmp_path = _Path(tmp_name)
                try:
                    with os.fdopen(fd, "w", encoding="utf-8") as fh:
                        fh.write(_json.dumps(payload_map, ensure_ascii=False, indent=2))
                    tmp_path.replace(ov_file)
                except Exception:
                    with contextlib.suppress(OSError):
                        tmp_path.unlink()
                    raise
            except OSError:
                pass

        entry = DetectorToggleAuditEntry(
            detector_id=cmd.detector_id,
            scope=cmd.scope,
            old_mode=old_mode,
            new_mode=cmd.new_mode,
            actor=cmd.actor,
            at_iso=datetime.now(tz=UTC).isoformat(),
            reason=cmd.reason,
        )
        rc.lpush("cockpit:detector:audit", _json.dumps(entry.to_dict(), ensure_ascii=False))
        rc.ltrim("cockpit:detector:audit", 0, 99)
        if cmd.new_mode in {"LIVE", "SHADOW"} and (cmd.new_mode != old_mode or body.get("recalibrated") is True):
            with contextlib.suppress(Exception):
                from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
                    ClickHouseShadowLifecycleStore,
                    RedisShadowLifecycleStore,
                )
                from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
                    DetectorRecalibrationRecord,
                    ShadowLifecycleTransition,
                )

                now_rc = datetime.now(tz=UTC)
                lc_store = RedisShadowLifecycleStore(rc)
                lc_store.record_recalibration(
                    DetectorRecalibrationRecord(
                        signal_type=cmd.detector_id,
                        recalibrated_at=now_rc,
                        actor=cmd.actor,
                        note=cmd.reason or f"Ручное переключение {old_mode} → {cmd.new_mode}",
                        target_mode=cmd.new_mode,
                    )
                )
                tr = ShadowLifecycleTransition(
                    signal_type=cmd.detector_id,
                    previous_mode=old_mode,
                    new_mode=cmd.new_mode,
                    action="RECALIBRATED_RESET",
                    trigger_source="manual_recalibration",
                    reason_ru=cmd.reason or f"Сброс после калибровки ({old_mode} → {cmd.new_mode})",
                    at_iso=now_rc.isoformat(),
                )
                lc_store.append_transitions((tr,))
                ClickHouseShadowLifecycleStore().insert_transitions((tr,))
        return {"status": "ok", "entry": entry.to_dict(), "overrides": cur_map}

    @fastapi_app.post("/admin/api/detectors/bulk-toggle", dependencies=[Depends(require_admin)])
    def admin_bulk_toggle_detectors(body: dict[str, Any]) -> dict[str, Any]:
        """Bulk hot-apply LIVE | SHADOW | OFF | AUTO | RECALIBRATE to selected detectors."""
        import json as _json
        import tempfile as _tmpfile
        from pathlib import Path as _Path

        from tinvest_signal_engine.domain.detector_overrides_control import (
            DetectorToggleAuditEntry,
            merge_manual_overrides,
            validate_bulk_detector_action,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client
        from tinvest_signal_engine.services.shadow_evaluator import (
            _load_manual_overrides,
        )

        raw_ids = body.get("detector_ids")
        if not isinstance(raw_ids, list):
            raise HTTPException(status_code=400, detail="detector_ids must be a list")
        target_mode_raw = str(body.get("target_mode") or "SHADOW").strip().upper()
        try:
            cmd = validate_bulk_detector_action(
                detector_ids=raw_ids,
                action=str(body.get("action") or body.get("mode") or ""),
                scope=str(body.get("scope") or "shadow"),
                actor=str(body.get("actor") or "admin"),
                reason=str(body.get("reason") or ""),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if cmd.action == "RECALIBRATE" and target_mode_raw not in {"SHADOW", "LIVE", "AUTO"}:
            raise HTTPException(status_code=400, detail="target_mode must be SHADOW | LIVE | AUTO")

        rc = build_redis_client()
        if rc is None:
            raise HTTPException(status_code=503, detail="Redis unavailable")

        def _redis_key_type(key: str) -> str:
            key_type = rc.type(key)
            return (
                key_type.decode("utf-8")
                if isinstance(key_type, (bytes, bytearray))
                else str(key_type)
            )

        def _apply_redis_map_delta(
            key: str,
            full_map: dict[str, str],
            *,
            sets: dict[str, str],
            deletes: list[str],
        ) -> None:
            if not sets and not deletes:
                return
            try:
                ktype = _redis_key_type(key)
            except Exception as exc:
                raise HTTPException(
                    status_code=503,
                    detail="Не удалось проверить тип ключа overrides в Redis",
                ) from exc
            if ktype == "hash":
                for det_id, val in sets.items():
                    rc.hset(key, det_id, val)
                if deletes:
                    rc.hdel(key, *deletes)
            elif ktype in {"none", "string"}:
                rc.set(key, _json.dumps(full_map, ensure_ascii=False))
            else:
                raise HTTPException(
                    status_code=503,
                    detail=f"Неожиданный тип ключа overrides в Redis: {ktype}",
                )

        def _atomic_write_json(ov_file: _Path, payload_map: dict[str, str]) -> None:
            try:
                ov_file.parent.mkdir(parents=True, exist_ok=True)
                fd, tmp_name = _tmpfile.mkstemp(
                    prefix=f".{ov_file.name}.",
                    suffix=".tmp",
                    dir=str(ov_file.parent),
                )
                tmp_path = _Path(tmp_name)
                try:
                    with os.fdopen(fd, "w", encoding="utf-8") as fh:
                        fh.write(_json.dumps(payload_map, ensure_ascii=False, indent=2))
                    tmp_path.replace(ov_file)
                except Exception:
                    with contextlib.suppress(OSError):
                        tmp_path.unlink()
                    raise
            except OSError:
                pass

        redis_key = "shadow:manual:overrides" if cmd.scope == "shadow" else "detector:manual:overrides"
        other_key = "detector:manual:overrides" if cmd.scope == "shadow" else "shadow:manual:overrides"
        cur_map = _load_manual_overrides(rc, redis_key)
        other_map = _load_manual_overrides(rc, other_key)
        merged_before = merge_manual_overrides(cur_map, other_map)
        cur_sets: dict[str, str] = {}
        cur_dels: list[str] = []
        other_dels: list[str] = []

        now_rc = datetime.now(tz=UTC)
        now_iso = now_rc.isoformat()
        audit_entries: list[dict[str, str]] = []
        transitions_to_log: list[tuple[str, str, str, str, str]] = []

        for det_id in cmd.detector_ids:
            old_mode = merged_before.get(det_id) or "AUTO"
            if cmd.action in {"LIVE", "SHADOW", "OFF"}:
                cur_map[det_id] = cmd.action
                cur_sets[det_id] = cmd.action
                if det_id in other_map:
                    other_map.pop(det_id, None)
                    other_dels.append(det_id)
                audit_entries.append(
                    DetectorToggleAuditEntry(
                        detector_id=det_id,
                        scope=cmd.scope,
                        old_mode=old_mode,
                        new_mode=cmd.action,
                        actor=cmd.actor,
                        at_iso=now_iso,
                        reason=cmd.reason,
                    ).to_dict()
                )
                if cmd.action in {"LIVE", "SHADOW"} and cmd.action != old_mode:
                    transitions_to_log.append(
                        (
                            det_id,
                            old_mode,
                            cmd.action,
                            "RECALIBRATED_RESET",
                            cmd.reason or f"Массовое переключение {old_mode} → {cmd.action}",
                        )
                    )
            elif cmd.action == "AUTO":
                if det_id in cur_map:
                    cur_map.pop(det_id, None)
                    cur_dels.append(det_id)
                if det_id in other_map:
                    other_map.pop(det_id, None)
                    other_dels.append(det_id)
                audit_entries.append(
                    DetectorToggleAuditEntry(
                        detector_id=det_id,
                        scope=cmd.scope,
                        old_mode=old_mode,
                        new_mode="AUTO",
                        actor=cmd.actor,
                        at_iso=now_iso,
                        reason=cmd.reason or "Сброс ручного override (AUTO)",
                    ).to_dict()
                )
                transitions_to_log.append(
                    (
                        det_id,
                        old_mode,
                        "AUTO",
                        "AUTO_RESET",
                        cmd.reason or "Сброс ручного override (AUTO)",
                    )
                )
            else:  # RECALIBRATE
                audit_entries.append(
                    DetectorToggleAuditEntry(
                        detector_id=det_id,
                        scope=cmd.scope,
                        old_mode=old_mode,
                        new_mode=target_mode_raw,
                        actor=cmd.actor,
                        at_iso=now_iso,
                        reason=cmd.reason or "Массовая перекалибровка (grace 7 дн.)",
                    ).to_dict()
                )
                transitions_to_log.append(
                    (
                        det_id,
                        old_mode,
                        target_mode_raw,
                        "RECALIBRATED_RESET",
                        cmd.reason or "Массовая перекалибровка (grace 7 дн.)",
                    )
                )

        ov_dir = _Path("/var/lib/investment-signals-pro/runtime-health")
        cur_file = ov_dir / (
            "shadow-manual-overrides.json" if cmd.scope == "shadow" else "detector-manual-overrides.json"
        )
        other_file = ov_dir / (
            "detector-manual-overrides.json" if cmd.scope == "shadow" else "shadow-manual-overrides.json"
        )
        if cur_sets or cur_dels:
            _apply_redis_map_delta(redis_key, cur_map, sets=cur_sets, deletes=cur_dels)
            _atomic_write_json(cur_file, cur_map)
        if other_dels:
            with contextlib.suppress(Exception):
                _apply_redis_map_delta(other_key, other_map, sets={}, deletes=other_dels)
            _atomic_write_json(other_file, other_map)

        for entry_dict in audit_entries:
            rc.lpush("cockpit:detector:audit", _json.dumps(entry_dict, ensure_ascii=False))
        rc.ltrim("cockpit:detector:audit", 0, 99)

        if transitions_to_log:
            with contextlib.suppress(Exception):
                from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
                    ClickHouseShadowLifecycleStore,
                    RedisShadowLifecycleStore,
                )
                from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
                    DetectorRecalibrationRecord,
                    ShadowLifecycleTransition,
                )

                lc_store = RedisShadowLifecycleStore(rc)
                tr_objs = []
                for det_id, old_m, new_m, action_name, reason_txt in transitions_to_log:
                    if action_name == "RECALIBRATED_RESET":
                        lc_store.record_recalibration(
                            DetectorRecalibrationRecord(
                                signal_type=det_id,
                                recalibrated_at=now_rc,
                                actor=cmd.actor,
                                note=reason_txt,
                                target_mode=new_m,
                            )
                        )
                    tr_objs.append(
                        ShadowLifecycleTransition(
                            signal_type=det_id,
                            previous_mode=old_m,
                            new_mode=new_m,
                            action=action_name,
                            trigger_source="manual_bulk",
                            reason_ru=reason_txt,
                            at_iso=now_iso,
                        )
                    )
                lc_store.append_transitions(tuple(tr_objs))
                ClickHouseShadowLifecycleStore().insert_transitions(tuple(tr_objs))

        return {
            "status": "ok",
            "action": cmd.action,
            "scope": cmd.scope,
            "updated": len(cmd.detector_ids),
            "detector_ids": list(cmd.detector_ids),
        }

    @fastapi_app.post("/admin/api/shadow/recalibrate", dependencies=[Depends(require_admin)])
    async def admin_recalibrate_shadow_detector(request: Request) -> dict[str, Any]:
        import json as _json

        from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
            ClickHouseShadowLifecycleStore,
            RedisShadowLifecycleStore,
        )
        from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
            DetectorRecalibrationRecord,
            ShadowLifecycleTransition,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        body = await request.json()
        det_id = str(body.get("detector_id") or "").strip()
        target_mode = str(body.get("target_mode") or "SHADOW").strip().upper()
        actor = str(body.get("actor") or "admin").strip()
        note = str(body.get("note") or "Ручная перекалибровка").strip()
        if not det_id:
            raise HTTPException(status_code=400, detail="detector_id is required")
        if target_mode not in {"SHADOW", "LIVE", "AUTO"}:
            raise HTTPException(status_code=400, detail="target_mode must be SHADOW | LIVE | AUTO")
        rc = build_redis_client()
        if rc is None:
            raise HTTPException(status_code=503, detail="Redis unavailable")
        now_rc = datetime.now(tz=UTC)
        lc_store = RedisShadowLifecycleStore(rc)
        rec = DetectorRecalibrationRecord(
            signal_type=det_id,
            recalibrated_at=now_rc,
            actor=actor,
            note=note,
            target_mode=target_mode,
        )
        lc_store.record_recalibration(rec)
        if target_mode == "AUTO":
            lc_store.demote_manual_live_override(det_id)
            for key in ("shadow:manual:overrides", "detector:manual:overrides"):
                with contextlib.suppress(Exception):
                    kt = rc.type(key)
                    kts = kt.decode("utf-8") if isinstance(kt, (bytes, bytearray)) else str(kt)
                    if kts == "hash":
                        rc.hdel(key, det_id)
                    elif kts == "string":
                        raw_j = rc.get(key)
                        if raw_j:
                            obj = _json.loads(raw_j.decode("utf-8") if isinstance(raw_j, (bytes, bytearray)) else str(raw_j))
                            if isinstance(obj, dict) and det_id in obj:
                                obj.pop(det_id, None)
                                rc.set(key, _json.dumps(obj, ensure_ascii=False))
        else:
            with contextlib.suppress(Exception):
                kt = rc.type("shadow:manual:overrides")
                kts = kt.decode("utf-8") if isinstance(kt, (bytes, bytearray)) else str(kt)
                if kts == "hash":
                    rc.hset("shadow:manual:overrides", det_id, target_mode)
                elif kts in {"none", "string"}:
                    raw_j = rc.get("shadow:manual:overrides")
                    obj = _json.loads(raw_j.decode("utf-8") if isinstance(raw_j, (bytes, bytearray)) else str(raw_j)) if raw_j else {}
                    if not isinstance(obj, dict):
                        obj = {}
                    obj[det_id] = target_mode
                    rc.set("shadow:manual:overrides", _json.dumps(obj, ensure_ascii=False))
        tr = ShadowLifecycleTransition(
            signal_type=det_id,
            previous_mode="MANUAL",
            new_mode=target_mode,
            action="RECALIBRATED_RESET",
            trigger_source="manual_recalibration",
            reason_ru=note,
            at_iso=now_rc.isoformat(),
        )
        lc_store.append_transitions((tr,))
        with contextlib.suppress(Exception):
            ClickHouseShadowLifecycleStore().insert_transitions((tr,))
        return {"status": "ok", "recalibration": rec.to_dict(), "transition": tr.to_dict()}

    @fastapi_app.get("/admin/api/swing-lab", dependencies=[Depends(require_admin)])
    def admin_swing_lab() -> dict[str, Any]:
        """Swing Pattern Lab verdicts, effective per-class modes, manual overrides, and transitions."""
        from tinvest_signal_engine.adapters.swing_lab_store import RedisSwingLabStore
        from tinvest_signal_engine.services.market_pulse import build_redis_client
        from tinvest_signal_engine.services.swing_lab_service import (
            baseline_live_keys_from_static,
        )

        rc = build_redis_client()
        if rc is None:
            return {"status": "redis_unavailable", "verdicts": [], "transitions": []}
        store = RedisSwingLabStore(rc)
        audit = store.load_audit()
        policy = store.load_policy()
        effective = store.load_effective_modes() or {}
        overrides = store.load_manual_overrides()
        recalibrations = {k: v.to_dict() for k, v in store.load_recalibrations().items()}
        transitions = [t.to_dict() for t in store.list_recent_transitions(limit=30)]
        verdict_by_key = {
            str(v.get("key") or ""): dict(v)
            for v in (audit.get("verdicts") or [])
            if isinstance(v, dict)
        }
        baseline = sorted(baseline_live_keys_from_static())
        all_keys = sorted(set(verdict_by_key) | set(effective) | set(overrides) | set(baseline))
        rows = []
        for k in all_keys:
            base = verdict_by_key.get(k) or {}
            sig, cc = k.rsplit("@", 1) if "@" in k else (k, "")
            rec = recalibrations.get(k)
            rows.append(
                {
                    "key": k,
                    "signal_type": base.get("signal_type") or sig,
                    "class_code": base.get("class_code") or cc,
                    "n": base.get("n", 0),
                    "win_rate_pct": base.get("win_rate_pct", 0.0),
                    "avg_net_pct": base.get("avg_net_pct", 0.0),
                    "profit_factor": base.get("profit_factor", 0.0),
                    "wf_h1_avg_pct": base.get("wf_h1_avg_pct", 0.0),
                    "wf_h2_avg_pct": base.get("wf_h2_avg_pct", 0.0),
                    "wf_stable": bool(base.get("wf_stable", False)),
                    "max_single_ticker_share": base.get("max_single_ticker_share", 0.0),
                    "gate_status": base.get("gate_status", "SHADOW"),
                    "reason_ru": base.get("reason_ru", ""),
                    "effective_mode": effective.get(k) or overrides.get(k) or "SHADOW",
                    "manual_override": overrides.get(k),
                    "is_manual": k in overrides,
                    "is_baseline": k in baseline,
                    "recalibrated_at": rec.get("recalibrated_at") if isinstance(rec, dict) else None,
                }
            )
        return {
            "status": "ok" if audit or effective else "empty",
            "audited_at": audit.get("audited_at"),
            "window_days": audit.get("window_days", 730),
            "observations_count": audit.get("observations_count", 0),
            "policy": policy,
            "manual_overrides": overrides,
            "verdicts": rows,
            "transitions": transitions,
        }

    @fastapi_app.post("/admin/api/swing-lab/toggle", dependencies=[Depends(require_admin)])
    def admin_swing_lab_toggle(body: dict[str, Any]) -> dict[str, Any]:
        """Hot toggle one Swing Lab ``signal_type@class_code`` key (LIVE | SHADOW | OFF | AUTO)."""
        import re as _re

        from tinvest_signal_engine.adapters.swing_lab_store import (
            ClickHouseSwingLabStore,
            RedisSwingLabStore,
        )
        from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
            DetectorRecalibrationRecord,
            ShadowLifecycleTransition,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        key = str(body.get("key") or "").strip()
        mode = str(body.get("mode") or "").strip().upper()
        reason = str(body.get("reason") or "").strip()[:200]
        actor = str(body.get("actor") or "admin").strip()[:64]
        if not _re.fullmatch(r"[a-zA-Z0-9_.-]{2,80}@(TQBR|SPBFUT|SPBDMFUT|TQOB|TQCB)", key):
            raise HTTPException(
                status_code=400,
                detail="key must match signal_type@TQBR|SPBFUT|SPBDMFUT|TQOB|TQCB",
            )
        if mode not in {"LIVE", "SHADOW", "OFF", "AUTO"}:
            raise HTTPException(status_code=400, detail="mode must be LIVE | SHADOW | OFF | AUTO")

        rc = build_redis_client()
        if rc is None:
            raise HTTPException(status_code=503, detail="Redis unavailable")
        store = RedisSwingLabStore(rc)
        now_utc = datetime.now(tz=UTC)
        effective = store.load_effective_modes() or {}
        prev_mode = effective.get(key) or "SHADOW"

        if mode == "AUTO":
            store.delete_manual_override(key)
            action = "AUTO_RESET"
            note = reason or "Сброс ручного override (AUTO)"
        else:
            store.set_manual_override(key, mode)
            effective[key] = mode
            store.save_effective_modes(effective)
            action = "RECALIBRATED_RESET" if mode in {"LIVE", "SHADOW"} else "MANUAL_OFF"
            note = reason or f"Ручное переключение {prev_mode} → {mode}"
            if mode in {"LIVE", "SHADOW"}:
                store.record_recalibration(
                    DetectorRecalibrationRecord(
                        signal_type=key,
                        recalibrated_at=now_utc,
                        actor=actor,
                        note=note,
                        target_mode=mode,
                    )
                )

        tr = ShadowLifecycleTransition(
            signal_type=key,
            previous_mode=prev_mode,
            new_mode=mode,
            action=action,
            trigger_source="manual",
            reason_ru=note,
            at_iso=now_utc.isoformat(),
        )
        store.append_transitions((tr,))
        with contextlib.suppress(Exception):
            ClickHouseSwingLabStore().insert_transitions((tr,))
        return {"status": "ok", "key": key, "mode": mode, "transition": tr.to_dict()}

    @fastapi_app.get("/admin/api/pulse", dependencies=[Depends(require_admin)])
    def admin_pulse() -> dict[str, Any]:
        """Unified live system pulse snapshot from Redis (0 LLM tokens, 0 DB load)."""
        import json as _json

        from tinvest_signal_engine.adapters.news_hub import (
            KEY_CLUSTERS_ZSET,
            RedisNewsHubStore,
        )
        from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
        from tinvest_signal_engine.adapters.redis_market_regime import (
            RedisMarketRegimeStore,
        )
        from tinvest_signal_engine.adapters.redis_price_alerts import (
            RedisPriceAlertStore,
        )
        from tinvest_signal_engine.adapters.redis_trade_journal import (
            RedisTradeJournalStore,
        )
        from tinvest_signal_engine.adapters.redis_trader_profile import (
            RedisTraderProfileStore,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return {"status": "redis_unavailable"}

        def _load_dict(key: str) -> dict[str, Any]:
            raw = rc.get(key)
            if not raw:
                return {}
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                d = _json.loads(text)
                return d if isinstance(d, dict) else {}
            except Exception:
                return {}

        moex_prices = _load_dict("market:moex:prices")
        moex_levels = _load_dict("market:moex:levels")
        from tinvest_signal_engine.adapters.redis_trader_notes import (
            RedisTraderNotesStore,
        )
        from tinvest_signal_engine.domain.chart_models import build_breadth_summary_data
        from tinvest_signal_engine.domain.volatility_scanner import scan_moex_volatility

        vscan = scan_moex_volatility(moex_prices, moex_levels, top_n=5)
        breadth_obj = build_breadth_summary_data(moex_prices, moex_levels)
        breadth_payload = (
            {
                "advancing": breadth_obj.advancing,
                "declining": breadth_obj.declining,
                "unchanged": breadth_obj.unchanged,
                "total": breadth_obj.total,
                "adv_pct": round(breadth_obj.adv_pct, 1),
                "dec_pct": round(breadth_obj.dec_pct, 1),
                "above_pdh": breadth_obj.above_pdh,
                "inside_range": breadth_obj.inside_range,
                "below_pdl": breadth_obj.below_pdl,
                "median_change_pct": round(breadth_obj.median_change_pct, 2),
                "mean_change_pct": round(breadth_obj.mean_change_pct, 2),
                "strong_up_count": breadth_obj.strong_up_count,
                "strong_down_count": breadth_obj.strong_down_count,
                "regime_label_ru": breadth_obj.regime_label_ru,
            }
            if breadth_obj is not None
            else None
        )
        notes_count = len(RedisTraderNotesStore(rc).load())
        top_breakouts = [
            {
                "ticker": b.ticker,
                "dir": b.direction,
                "level": b.level_name,
                "pct": round(b.breakout_pct, 2),
            }
            for b in (vscan.breakouts_up[:3] + vscan.breakouts_down[:3])
        ]

        regime = RedisMarketRegimeStore(rc).load_regime()
        news_hub = RedisNewsHubStore(rc)
        feeds = news_hub.load_feed_health()
        feeds_ok = sum(1 for v in feeds.values() if str(v).startswith("ok"))
        budget = RedisLlmBudgetStore(rc).snapshot()
        profile = RedisTraderProfileStore(rc).load()
        alerts = RedisPriceAlertStore(rc).load()
        journal = RedisTradeJournalStore(rc).load()
        shadow_raw = rc.get("shadow:audit:latest")
        shadow_candidates = 0
        if shadow_raw:
            try:
                sd = _json.loads(shadow_raw.decode("utf-8") if isinstance(shadow_raw, (bytes, bytearray)) else str(shadow_raw))
                shadow_candidates = sum(
                    1
                    for row in (sd.get("detectors") or [])
                    if str(row.get("gate_status") or "").upper() in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}
                )
            except Exception:
                shadow_candidates = 0
        return {
            "status": "ok",
            "session_phase": regime.session_phase.value if regime else "UNKNOWN",
            "moex_prices_count": len(moex_prices),
            "moex_levels_count": len(moex_levels),
            "news_clusters_count": int(rc.zcard(KEY_CLUSTERS_ZSET) or 0),
            "feeds_ok": feeds_ok,
            "feeds_total": len(feeds),
            "feed_health": feeds,
            "llm_budget": budget.to_dict(),
            "active_alerts": len(alerts),
            "open_positions": len(profile.positions),
            "watchlist_count": len(profile.watchlist),
            "journal_trades": len(journal),
            "shadow_candidates": shadow_candidates,
            "volatility_breakouts_up": len(vscan.breakouts_up),
            "volatility_breakouts_down": len(vscan.breakouts_down),
            "top_breakouts": top_breakouts,
            "notes_count": notes_count,
            "breadth": breadth_payload,
        }

    @fastapi_app.get("/admin/api/audience", dependencies=[Depends(require_admin)])
    def admin_audience(hours: int = 168) -> dict[str, Any]:
        """Telegram audience presence, engagement, membership, and optional post-views analytics."""
        from tinvest_signal_engine.adapters.redis_audience_analytics import (
            RedisAudienceAnalyticsStore,
        )
        from tinvest_signal_engine.domain.audience_analytics import (
            aggregate_audience_dashboard,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return {"status": "redis_unavailable"}
        bundle = RedisAudienceAnalyticsStore(rc).load_all()
        summary = aggregate_audience_dashboard(
            presence_points=bundle["presence"],
            events=bundle["events"],
            meta=bundle["meta"],
            post_views=bundle["post_views"],
            post_views_channel=bundle["post_views_channel"],
            post_views_updated_at=bundle["post_views_updated_at"],
            post_impacts=bundle["post_impacts"],
            connected_broker_users=bundle["connected_broker_users"],
            trader_profiles=bundle["trader_profiles"],
            window_hours=max(1, min(720, int(hours))),
        )
        return summary.to_dict()

    @fastapi_app.post("/admin/api/audience/refresh", dependencies=[Depends(require_admin)])
    def admin_audience_refresh(body: dict[str, Any] | None = None) -> dict[str, Any]:
        """Trigger an immediate Telegram presence & optional broadcast-channel views refresh."""
        import os

        from tinvest_signal_engine.adapters.redis_audience_analytics import (
            RedisAudienceAnalyticsStore,
            collect_telegram_audience_presence,
        )
        from tinvest_signal_engine.config import load_secret
        from tinvest_signal_engine.domain.audience_analytics import (
            aggregate_audience_dashboard,
            sanitize_telegram_username,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            raise HTTPException(status_code=503, detail="Redis unavailable")

        store = RedisAudienceAnalyticsStore(rc)
        existing_meta = store.load_meta()
        payload = body or {}
        raw_channel = payload.get("broadcast_channel")
        if raw_channel is not None and str(raw_channel).strip():
            broadcast_channel = sanitize_telegram_username(str(raw_channel))
            if not broadcast_channel:
                raise HTTPException(
                    status_code=400,
                    detail="Некорректный username канала (ожидается 3–64 символа: латиница, цифры, _).",
                )
        elif raw_channel is not None and str(raw_channel).strip() == "":
            broadcast_channel = ""
        else:
            broadcast_channel = str(existing_meta.get("broadcast_channel") or "")

        bot_token = (
            os.getenv("TELEGRAM_BOT_TOKEN")
            or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
            or ""
        )
        chat_id = (
            os.getenv("TELEGRAM_CHAT_ID")
            or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
            or existing_meta.get("chat_id")
            or ""
        )
        trust_env = os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() not in {
            "1",
            "true",
            "yes",
        }
        if (bot_token and chat_id) or broadcast_channel:
            snap = collect_telegram_audience_presence(
                bot_token=bot_token,
                chat_id=chat_id,
                broadcast_channel=broadcast_channel,
                trust_env=trust_env,
            )
            merged_meta = {**existing_meta, **snap["meta"], "broadcast_channel": broadcast_channel}
            # Preserve previously discovered chat metadata when API container lacks bot credentials
            if not bot_token:
                for key in ("chat_id", "chat_title", "chat_username", "chat_type", "is_forum"):
                    if not merged_meta.get(key) and existing_meta.get(key) is not None:
                        merged_meta[key] = existing_meta[key]
            store.save_meta(merged_meta)
            if snap["point"] is not None:
                store.record_presence(snap["point"])
            if broadcast_channel and snap["post_views"]:
                store.save_post_views(channel=broadcast_channel, posts=snap["post_views"])
            elif not broadcast_channel and raw_channel is not None:
                store.save_post_views(channel="", posts=())
        elif raw_channel is not None:
            store.save_meta({**existing_meta, "broadcast_channel": broadcast_channel})
            if not broadcast_channel:
                store.save_post_views(channel="", posts=())

        bundle = store.load_all()
        summary = aggregate_audience_dashboard(
            presence_points=bundle["presence"],
            events=bundle["events"],
            meta=bundle["meta"],
            post_views=bundle["post_views"],
            post_views_channel=bundle["post_views_channel"],
            post_views_updated_at=bundle["post_views_updated_at"],
            post_impacts=bundle["post_impacts"],
            connected_broker_users=bundle["connected_broker_users"],
            trader_profiles=bundle["trader_profiles"],
        )
        return summary.to_dict()

    @fastapi_app.get("/api/v1/global-venues")
    def global_venues_endpoint() -> dict[str, Any]:
        """Multi-venue global quotes (OKX orderbooks/tape/funding + TradingView global/US)."""
        from tinvest_signal_engine.adapters.redis_global_venues import (
            RedisGlobalVenueStore,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return {
                "updated_at": "",
                "venue_counts": {},
                "quotes": [],
                "comparisons": [],
                "signals": [],
            }
        store = RedisGlobalVenueStore(rc)
        quotes = store.load_quotes()
        snapshot = store.load_snapshot()
        return {
            "updated_at": snapshot.updated_at if snapshot is not None else "",
            "venue_counts": snapshot.venue_counts if snapshot is not None else {},
            "quotes": [q.to_dict() for q in quotes],
            "comparisons": [c.to_dict() for c in snapshot.comparisons] if snapshot is not None else [],
            "signals": [s.to_dict() for s in snapshot.signals] if snapshot is not None else [],
        }

    return fastapi_app


app = create_app()


def main() -> None:
    settings = RuntimeSettings.from_env(service_name="api")
    host, port = settings.api_host, settings.api_port
    pkg_root = str(Path(__file__).resolve().parent.parent)
    if settings.api_reload:
        uvicorn.run(
            "tinvest_signal_engine.services.api:app",
            host=host,
            port=port,
            reload=True,
            reload_dirs=[pkg_root],
        )
    else:
        uvicorn.run(app, host=host, port=port)
