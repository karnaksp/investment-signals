"""Pure domain models for personal price and PDH/PDL level alerts (/alert)."""

from __future__ import annotations

import html
import math
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    lookup_moex_record,
    normalize_user_ticker_query,
    tickers_refer_to_same_instrument,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

MAX_ALERTS = 30


@dataclass(frozen=True, slots=True)
class PriceAlert:
    alert_id: str
    ticker: str
    condition: str  # gt | lt | pdh | pdl
    target_price: float | None
    chat_id: str
    thread_id: int | None
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "alert_id": self.alert_id,
            "ticker": self.ticker,
            "condition": self.condition,
            "target_price": self.target_price,
            "chat_id": self.chat_id,
            "thread_id": self.thread_id,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> PriceAlert:
        tp = data.get("target_price")
        tid = data.get("thread_id")
        return cls(
            alert_id=str(data["alert_id"]),
            ticker=str(data["ticker"]).upper(),
            condition=str(data["condition"]).lower(),
            target_price=float(tp) if tp is not None else None,  # type: ignore[arg-type]
            chat_id=str(data["chat_id"]),
            thread_id=int(tid) if tid is not None else None,  # type: ignore[arg-type]
            created_at=str(data.get("created_at") or ""),
        )


def _lookup_price_record(
    ticker: str,
    mapping: Mapping[str, Mapping[str, float]],
) -> Mapping[str, float] | None:
    hit = lookup_moex_record(ticker, mapping)
    return hit[1] if hit else None


def evaluate_alert_trigger(
    alert: PriceAlert,
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
) -> tuple[bool, float | None, float | None]:
    """Return (triggered, current_price, reference_level)."""
    p_rec = _lookup_price_record(alert.ticker, moex_prices)
    if not p_rec:
        return False, None, None
    last = float(p_rec.get("last") or 0.0)
    if last <= 0:
        return False, None, None

    if alert.condition == "gt" and alert.target_price is not None:
        return last >= alert.target_price, last, alert.target_price
    if alert.condition == "lt" and alert.target_price is not None:
        return last <= alert.target_price, last, alert.target_price
    if alert.condition in {"pdh", "pdl"}:
        l_rec = _lookup_price_record(alert.ticker, moex_levels)
        if not l_rec:
            return False, last, None
        ref = float(l_rec.get(alert.condition) or 0.0)
        if ref <= 0:
            return False, last, None
        if alert.condition == "pdh":
            return last >= ref, last, ref
        return last <= ref, last, ref
    return False, last, None


def format_alert_list_html(alerts: tuple[PriceAlert, ...]) -> str:
    if not alerts:
        return (
            "<b>🔔 Активных алертов нет</b>\n\n"
            "• <code>/alert SBER &gt; 305</code> (или <code>выше</code> / <code>ниже</code>)\n"
            "• <code>/alert GDH7 &lt; 3700</code>\n"
            "• <code>/alert MXH7 pdh</code> или <code>/alert SBER pdl</code>"
        )
    lines = [f"<b>🔔 Активные алерты ({len(alerts)}/{MAX_ALERTS})</b>", ""]
    for a in alerts:
        cond_txt = (
            f"≥ {a.target_price:g}" if a.condition == "gt" and a.target_price is not None
            else f"≤ {a.target_price:g}" if a.condition == "lt" and a.target_price is not None
            else f"пробой {a.condition.upper()}"
        )
        lines.append(f"• <code>{html.escape(a.alert_id)}</code> · <b>{html.escape(a.ticker)}</b> {cond_txt}")
    lines.append("\nУдалить: <code>/alert del ID</code> · Очистить: <code>/alert clear</code>")
    return "\n".join(lines)


def apply_alert_command(
    alerts: tuple[PriceAlert, ...],
    args: str,
    *,
    chat_id: str,
    thread_id: int | None = None,
    now: datetime | None = None,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
) -> tuple[tuple[PriceAlert, ...], str]:
    raw = (args or "").strip()
    if not raw:
        return alerts, format_alert_list_html(alerts)

    tokens = raw.split()
    head = tokens[0].lower()
    if head in {"clear", "очистить"}:
        return (), "Все алерты очищены."
    if head in {"del", "rm", "delete", "удалить"} and len(tokens) >= 2:
        tid = tokens[1].strip()
        rem = tuple(a for a in alerts if a.alert_id != tid)
        if len(rem) == len(alerts):
            return alerts, f"Алерт <code>{html.escape(tid)}</code> не найден."
        return rem, f"Алерт <code>{html.escape(tid)}</code> удалён."

    # Parse compact forms: "SBER>305", "сбер > 305", "SBER выше 305", "SBER ≥ 305", "MXH7 pdh"
    m_compact = re.fullmatch(
        r"([A-Za-zА-Яа-яЁё0-9._-]{1,24})\s*(>=|<=|[><≥≤]|выше|ниже|above|below)\s*([0-9]+(?:[.,][0-9]+)?)",
        raw,
        re.IGNORECASE,
    )
    ticker = ""
    condition = ""
    target_price: float | None = None
    if m_compact:
        ticker = normalize_user_ticker_query(m_compact.group(1))
        op = m_compact.group(2).lower()
        condition = "gt" if (">" in op or op in {"≥", "выше", "above"}) else "lt"
        target_price = float(m_compact.group(3).replace(",", "."))
    elif len(tokens) >= 2 and tokens[1].lower() in {"pdh", "pdl"}:
        ticker = normalize_user_ticker_query(tokens[0])
        condition = tokens[1].lower()
    else:
        return (
            alerts,
            "Формат:\n"
            "• <code>/alert SBER &gt; 305</code> (или <code>выше</code> / <code>ниже</code>)\n"
            "• <code>/alert GDH7 &lt; 3700</code>\n"
            "• <code>/alert MXH7 pdh</code> / <code>pdl</code>\n"
            "• <code>/alert del ID</code>",
        )

    if moex_prices:
        hit = lookup_moex_record(ticker, moex_prices)
        if hit:
            ticker = hit[0].split("_")[0].upper()

    existing = next(
        (
            a
            for a in alerts
            if tickers_refer_to_same_instrument(a.ticker, ticker)
            and a.condition == condition
            and (
                (a.target_price is None and target_price is None)
                or (
                    a.target_price is not None
                    and target_price is not None
                    and abs(a.target_price - target_price) < 1e-9
                )
            )
        ),
        None,
    )
    if existing is not None:
        return alerts, (
            f"Такой алерт уже активен: <code>{html.escape(existing.alert_id)}</code> · "
            f"<b>{html.escape(existing.ticker)}</b>."
        )

    if len(alerts) >= MAX_ALERTS:
        return alerts, f"Достигнут лимит ({MAX_ALERTS} алертов). Удалите старые через <code>/alert del ID</code>."
    if target_price is not None and (not math.isfinite(target_price) or target_price <= 0):
        return alerts, "Целевая цена должна быть конечным положительным числом."

    ts = (now or datetime.now(tz=UTC)).isoformat()
    aid = uuid.uuid4().hex[:6]
    new_alert = PriceAlert(
        alert_id=aid,
        ticker=ticker,
        condition=condition,
        target_price=target_price,
        chat_id=str(chat_id),
        thread_id=thread_id,
        created_at=ts,
    )
    cond_txt = (
        f"≥ <code>{target_price:g}</code>" if condition == "gt" and target_price is not None
        else f"≤ <code>{target_price:g}</code>" if condition == "lt" and target_price is not None
        else f"пробой <b>{condition.upper()}</b>"
    )
    return (*alerts, new_alert), f"🔔 Алерт <code>{aid}</code> создан: <b>{html.escape(ticker)}</b> {cond_txt}"


def format_triggered_alert_html(alert: PriceAlert, *, current_price: float, ref_level: float | None) -> str:
    label = (
        f"пробил {alert.condition.upper()} ({ref_level:g})"
        if alert.condition in {"pdh", "pdl"} and ref_level is not None
        else f"достиг {('≥' if alert.condition == 'gt' else '≤')} {ref_level:g}"
        if ref_level is not None
        else "сработал"
    )
    return f"🔔 <b>Алерт {html.escape(alert.ticker)}</b> {label}\nТекущая цена: <code>{current_price:g}</code>"
