"""Render and durably enqueue the dated SHFE bulletin."""

from __future__ import annotations

import html
import json
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import NAMESPACE_URL, uuid5

from tinvest_signal_engine.adapters.commodity_positions_report import (
    context_payload,
    render_commodity_positions_html,
)
from tinvest_signal_engine.application.reliable_processing import BrokerEvent
from tinvest_signal_engine.domain.asset_positions import ASSET_REPORT_VERSION
from tinvest_signal_engine.domain.commodity_positions import (
    DIGEST_VERSION,
    PositionContext,
)
from tinvest_signal_engine.domain.daily_positions import (
    CATEGORIES,
    PRODUCTS,
    REPORT_SIGNAL_TYPE,
    REPORT_VERSION,
    DailyPositionComparison,
)
from tinvest_signal_engine.domain.reliable_processing import (
    DeliveryTarget,
    PreparedSignal,
    SignalRecord,
)
from tinvest_signal_engine.domain.text_utils import format_position_bar_html

if TYPE_CHECKING:
    from datetime import datetime

    from tinvest_signal_engine.adapters.postgres_reliability import (
        PostgresReliableProcessingStore,
    )


def comparison_payload(comparison: DailyPositionComparison, context: PositionContext | None = None) -> dict:
    current, previous = comparison.current, comparison.previous
    old = {(x.product, x.category): x for x in previous.totals}
    products = []
    for product in PRODUCTS:
        groups = []
        for category in CATEGORIES:
            row = next(x for x in current.totals if (x.product, x.category) == (product, category))
            before = old[product, category]
            groups.append({
                "category": category, "longs": row.longs, "shorts": row.shorts,
                "previous_longs": before.longs, "previous_shorts": before.shorts,
                "long_change": row.long_change, "short_change": row.short_change,
            })
        products.append({"product": product, "groups": groups})
    payload = {
        "daily_report_version": REPORT_VERSION, "source_exchange": "SHFE",
        "trading_day": current.trading_day.isoformat(),
        "previous_day": previous.trading_day.isoformat(),
        "published_at": current.published_at.isoformat(),
        "source_url": current.source_url, "previous_source_url": previous.source_url,
        "source_sha256": current.source_sha256, "previous_source_sha256": previous.source_sha256,
        "scope": "all_maturities_complete_categories", "products": products,
    }
    if context is not None:
        payload.update(context_payload(context))
        payload.update(daily_report_version=DIGEST_VERSION, source_exchange="MULTI", primary_source="SHFE")
    return payload


def render_daily_positions_html(payload: dict) -> str:
    if payload.get("daily_report_version") == ASSET_REPORT_VERSION:
        from tinvest_signal_engine.adapters.asset_position_cards import (
            render_asset_positions_html,
        )
        return render_asset_positions_html(payload)
    if payload.get("daily_report_version") == DIGEST_VERSION:
        return render_commodity_positions_html(payload)
    names = {"au": "Золото · AU", "ag": "Серебро · AG"}
    categories = {"broker_clients": "Через брокеров", "direct_members": "Напрямую на бирже"}
    lines = [
        "<b>📊 Металлы · дневные позиции SHFE</b>",
        f"<i>{html.escape(payload['trading_day'])} к {html.escape(payload['previous_day'])}</i>",
    ]
    for idx, product in enumerate(payload["products"]):
        if idx > 0:
            lines.extend(("", "━━━━━━━━━━━━━━━"))
        lines.extend(("", f"<b>{names[product['product']]}</b>"))
        for row in product["groups"]:
            net = row["longs"] - row["shorts"]
            delta = row["long_change"] - row["short_change"]
            bar = format_position_bar_html(row["longs"], row["shorts"], width=8)
            lines.extend((
                "",
                f"<b>{categories[row['category']]}</b> · {bar}",
                f"   Лонги: <code>{_number(row['longs'])}</code> ({_change(row['long_change'], row['previous_longs'])})",
                f"   Шорты: <code>{_number(row['shorts'])}</code> ({_change(row['short_change'], row['previous_shorts'])})",
                f"   Лонг/шорт: <code>{_ratio(row['longs'], row['shorts'])}</code> "
                f"(было {_ratio(row['previous_longs'], row['previous_shorts'])})",
                f"   Чистая позиция: <b>{_number(net, signed=True)}</b>; изменение {_number(delta, signed=True)}",
            ))
        oi = sum(row["longs"] for row in product["groups"])
        old_oi = sum(row["previous_longs"] for row in product["groups"])
        lines.extend(("", f"• Всего открытых контрактов: <code>{_number(oi)}</code> ({_change(oi - old_oi, old_oi)})"))
    lines.extend((
        "",
        "<i>█/░ — доля Л/Ш; количество контрактов, все сроки вместе. Чистая позиция = лонги − шорты. "
        "Это позиции на китайской бирже. Через брокеров торгуют и физические, и юридические лица.</i>",
        f'🔗 <a href="{html.escape(payload["source_url"], quote=True)}">SHFE: исходный отчёт</a>',
    ))
    return "\n".join(lines)


def _number(value: int, *, signed: bool = False) -> str:
    return (f"{value:+,}" if signed else f"{value:,}").replace(",", " ").replace("-", "−")


def _fmt_signed_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _change(delta: int, previous: int) -> str:
    percent = _fmt_signed_pct_2(delta / previous * 100) if previous else "база 0"
    return f"{_number(delta, signed=True)}; {percent}".replace("-", "−")


def _ratio(longs: int, shorts: int) -> str:
    return f"{longs / shorts:.2f}" if shorts else "нет шортов"


class PostgresDailyPositionPublisher:
    def __init__(self, *, store: PostgresReliableProcessingStore, target: DeliveryTarget) -> None:
        self._store = store
        self._target = target

    def publish(self, comparison: DailyPositionComparison, *, generated_at: datetime,
                context: PositionContext | None = None) -> bool:
        payload = comparison_payload(comparison, context)
        # Validate the message before creating a durable delivery task.
        render_daily_positions_html(payload)
        version = payload["daily_report_version"]
        event_id = str(uuid5(NAMESPACE_URL, f"{version}:{comparison.current.trading_day}"))
        instrument = "COMMODITY_POSITIONS" if context is not None else "SHFE_DAILY_METALS"
        event_body = {
            "event_id": event_id, "event_type": "daily_position_report", "instrument_id": instrument,
            "source_time": comparison.current.published_at.isoformat(), "report": comparison_payload(comparison),
        }
        if context is not None:
            event_body["report_version"] = version
        # SHFE is the daily trigger. Optional weekly context is enrichment,
        # frozen in the first stored signal. Its later updates or outages must
        # neither resend the same day nor conflict with the primary source.
        canonical = json.dumps(event_body, sort_keys=True, separators=(",", ":")).encode()
        event = BrokerEvent(
            event_id, "daily_position_report", "commodity.daily-positions" if context is not None else "shfe.daily-positions", 0,
            comparison.current.trading_day.toordinal(), sha256(canonical).digest(), event_body,
        )
        signal = SignalRecord(
            signal_id=str(uuid5(NAMESPACE_URL, "signal:" + event_id)), detected_at=generated_at,
            instrument_id=instrument, ticker="COMMODITIES" if context is not None else "SHFE", class_code="REPORT",
            alias="commodity_positions" if context is not None else "shfe_daily_metals",
            source_event_type=event.event_type, signal_type=REPORT_SIGNAL_TYPE, severity=1,
            metric_value=0, baseline_value=0, z_score=0, window_seconds=86400,
            summary="Сырьё: позиции игроков" if context is not None else "Дневные позиции в золоте и серебре SHFE",
            payload={**payload, "report_generated_at": generated_at.isoformat(),
                     "delivery_status": "delivered", "delivery_channel": "daily",
                     "delivery_reason": "daily_report_subscription"},
            source_event_id=event_id, source_event_at=comparison.current.published_at,
            signal_schema_version="1.0.0", expectation_catalog_version=version,
            detector_config_version=version, delivery_config_version=version,
            cost_model_version="not_applicable", provenance_status="complete",
        )
        stored = self._store.persist_report_once(event, PreparedSignal(signal, (self._target,)))
        return not stored.replayed
