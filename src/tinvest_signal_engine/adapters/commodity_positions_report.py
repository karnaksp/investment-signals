"""A single bounded Telegram digest; exact quantities remain in its payload."""

from __future__ import annotations

import html
from dataclasses import asdict

from tinvest_signal_engine.domain.commodity_positions import (
    PositionContext,
    TraderPositionChange,
)
from tinvest_signal_engine.domain.text_utils import format_position_bar_html

_MARKETS = {
    "gold": "Золото · COMEX", "silver": "Серебро · COMEX",
    "platinum": "Платина · NYMEX", "palladium": "Палладий · NYMEX",
    "copper": "Медь · COMEX", "wti": "Нефть WTI · NYMEX",
    "natural_gas": "Газ Henry Hub · NYMEX", "wheat_srw": "Пшеница SRW · CBOT",
    "brent": "Нефть Brent · ICE",
}
_PREFERENCES = {
    "unchanged": "без сдвига", "flip_long": "перевес в лонг", "flip_short": "перевес в шорт",
    "long_strengthens": "перевес лонгов вырос", "long_weakens": "перевес лонгов снизился",
    "short_strengthens": "перевес шортов вырос", "short_weakens": "перевес шортов снизился", "flat": "баланс",
}


def context_payload(context: PositionContext) -> dict:
    markets = []
    for market in context.markets:
        row = asdict(market)
        row["trading_day"] = market.trading_day.isoformat()
        row["previous_day"] = market.previous_day.isoformat()
        row["unit"] = "contracts"
        row["scope"] = "futures_only_all_maturities"
        markets.append(row)
    return {"weekly_markets": markets, "unavailable_sources": list(context.unavailable_sources)}


def _fmt_signed_float(value: float, decimals: int) -> str:
    eps = 0.5 * (10 ** -decimals)
    if abs(value) < eps:
        return f"{0.0:.{decimals}f}"
    return f"{value:+.{decimals}f}"


def _quantity(value: int, *, signed: bool = False) -> str:
    # Round only presentation, never the stored observation or comparison.
    if abs(value) >= 1_000_000:
        number = _fmt_signed_float(value / 1_000_000, 2) if signed else f"{value / 1_000_000:.2f}"
        suffix = "млн"
    elif abs(value) >= 1000:
        number = _fmt_signed_float(value / 1000, 1) if signed else f"{value / 1000:.1f}"
        suffix = " тыс."
    else:
        number = f"{value:+}" if signed else str(value)
        suffix = ""
    return number.replace(".", ",").replace("-", "−") + suffix


def _funds(market: dict) -> dict:
    return next(row for row in market["groups"] if row["category"] == "managed_money")


def _net(row: dict) -> str:
    value = row["longs"] - row["shorts"]
    change = value - (row["previous_longs"] - row["previous_shorts"])
    return f"{_quantity(value, signed=True)} (Δ{_quantity(change, signed=True)})"


def render_commodity_positions_html(payload: dict) -> str:
    markets = payload["weekly_markets"]
    lines = ["<b>📊 Сырьё · позиции игроков</b>"]
    if markets:
        leaders = sorted(markets, key=lambda m: abs(
            _funds(m)["longs"] - _funds(m)["shorts"]
            - _funds(m)["previous_longs"] + _funds(m)["previous_shorts"]
        ) / m["open_interest"], reverse=True)[:3]
        lines.extend(("", "<b>🔥 Главные сдвиги фондов за неделю</b>"))
        for market in leaders:
            group = TraderPositionChange(**_funds(market))
            percent = _fmt_signed_float(
                group.net_change / market["open_interest"] * 100, 1
            ).replace("-", "−").replace(".", ",")
            commodity_name = _MARKETS[market["commodity"]].split(" · ")[0]
            lines.append(
                f"• <b>{commodity_name}:</b> {_PREFERENCES[group.preference]} · "
                f"Δнетто {percent}% ОИ"
            )
    lines.extend(("", f"<b>🇨🇳 День · SHFE</b> · <i>{payload['trading_day']} к {payload['previous_day']}</i>"))
    categories = {"broker_clients": "Через брокеров", "direct_members": "Напрямую на бирже"}
    for product in payload["products"]:
        lines.extend(("", "<b>" + {"au": "Золото", "ag": "Серебро"}[product["product"]] + "</b>"))
        for row in product["groups"]:
            net_val = row["longs"] - row["shorts"]
            net_chg = net_val - (row["previous_longs"] - row["previous_shorts"])
            bar = format_position_bar_html(row["longs"], row["shorts"], width=8)
            lines.append(f"{bar} · <b>{categories[row['category']]}</b>")
            lines.append(
                f"Л {_quantity(row['longs'])} (Δ{_quantity(row['long_change'], signed=True)}) · "
                f"Ш {_quantity(row['shorts'])} (Δ{_quantity(row['short_change'], signed=True)}) · "
                f"Нетто <b>{_quantity(net_val, signed=True)}</b> (Δ{_quantity(net_chg, signed=True)})"
            )
    if markets:
        pairs = {(m["trading_day"], m["previous_day"]) for m in markets}
        weekly_header = "<b>🌎 Неделя · CFTC / ICE</b>"
        if len(pairs) == 1:
            current, previous = next(iter(pairs))
            weekly_header += f" · <i>{current} к {previous} · недельные данные</i>"
        lines.extend(("", weekly_header))
        for market in markets:
            title = _MARKETS[market["commodity"]]
            if len(pairs) > 1:
                title += f" · {market['trading_day']} к {market['previous_day']}"
            lines.extend(("", f"<b>{title}</b>"))
            groups = {r["category"]: r for r in market["groups"]}
            funds = groups["managed_money"]
            f_net = funds["longs"] - funds["shorts"]
            f_chg = f_net - (funds["previous_longs"] - funds["previous_shorts"])
            bar = format_position_bar_html(funds["longs"], funds["shorts"], width=8)
            lines.append(
                f"{bar} · <b>Фонды</b> · Нетто <b>{_quantity(f_net, signed=True)}</b> "
                f"(Δ{_quantity(f_chg, signed=True)})"
            )
            lines.append(
                f"Л {_quantity(funds['longs'])} "
                f"(Δ{_quantity(funds['longs'] - funds['previous_longs'], signed=True)}) · "
                f"Ш {_quantity(funds['shorts'])} "
                f"(Δ{_quantity(funds['shorts'] - funds['previous_shorts'], signed=True)})"
            )
            prod = groups["producers_merchants"]
            p_net = prod["longs"] - prod["shorts"]
            p_chg = p_net - (prod["previous_longs"] - prod["previous_shorts"])
            lines.append(
                f"Производители/торговцы: {_quantity(p_net, signed=True)} "
                f"(Δ{_quantity(p_chg, signed=True)})"
            )
    if payload["unavailable_sources"]:
        unavailable = []
        for source in payload["unavailable_sources"]:
            name, _, commodity = source.partition(":")
            unavailable.append(name + (": " + _MARKETS[commodity].split(" · ")[0] if commodity in _MARKETS else ""))
        lines.extend(("", "⚠️ <i>Нет проверенных данных: " + html.escape(", ".join(unavailable)) + "</i>"))
    lines.extend((
        "",
        "<i>█/░ — доля Л/Ш; нетто = Л − Ш; Δ — к прошлой дате; ОИ — открытый интерес (контракты, рынки не суммируются). "
        "Фонды — управляющие деньгами; производители/торговцы включают потребителей (шорт может быть хеджем). "
        "Группы SHFE — способ доступа, не физики/юрики. Недельный блок — контекст с задержкой, не сигнал в реальном времени.</i>",
    ))
    links = [f'<a href="{html.escape(payload["source_url"], quote=True)}">SHFE</a>']
    for source in ("CFTC", "ICE"):
        match = next((m for m in markets if m["source"] == source), None)
        if match:
            links.append(f'<a href="{html.escape(match["source_url"], quote=True)}">{source}</a>')
    lines.append("🔗 Источники: " + " · ".join(links))
    message = "\n".join(lines)
    if len(message) > 4096:
        raise ValueError("commodity digest exceeds one Telegram message")
    return message
