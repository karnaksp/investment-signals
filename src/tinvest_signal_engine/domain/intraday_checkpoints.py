"""Pure domain specialized event-driven intraday checkpoints (10:15 post-open & 16:15 pre-US MSK)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.us_market_calendar import (
    is_us_market_trading_day,
    is_us_premarket_quote_fresh,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.global_venues import (
        CrossVenueSnapshot,
        ExternalVenueQuote,
    )
    from tinvest_signal_engine.domain.market_regime import (
        CalendarEvent,
        GlobalQuote,
        MarketRegimeSnapshot,
    )


@dataclass(frozen=True, slots=True)
class IntradayCheckpointMessage:
    slot: str  # "post_open" | "pre_us"
    classification: str  # GAP_FILL_RISK | TREND_DAY_OPEN | PRE_US_MACRO | GLOBAL_DIVERGENCE
    title_ru: str
    body_html: str


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def evaluate_post_open_checkpoint(
    snapshot: MarketRegimeSnapshot,
    *,
    global_quotes: Sequence[GlobalQuote] = (),
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
) -> IntradayCheckpointMessage | None:
    """10:15 MSK post-open check: gap-fill vs trend-day vs quiet (returns None when quiet)."""
    imoex_chg = snapshot.imoex_change_pct
    rub_chg = snapshot.rub_change_pct
    prices = moex_prices or {}

    # Estimate breadth across active TQBR equities
    adv = dec = 0
    for key, rec in prices.items():
        if not key.upper().endswith("_TQBR"):
            continue
        chg = float(rec.get("change_pct") or 0.0)
        if chg > 0.15:
            adv += 1
        elif chg < -0.15:
            dec += 1
    total_eq = adv + dec
    breadth_up_pct = (adv / total_eq) * 100.0 if total_eq >= 6 else 50.0

    # Max overnight commodity move
    cmd_moves = [
        (q.label_ru, q.change_pct)
        for q in global_quotes
        if q.symbol in {"GC=F", "SI=F", "BZ=F", "NG=F"}
        and not getattr(q, "market_closed", False)
        and q.change_pct is not None
    ]
    strongest_cmd = max(cmd_moves, key=lambda x: abs(x[1]), default=None)
    has_macro_flag = bool(
        {"CBR_RATE_DAY", "ROSSTAT_INFLATION_WED", "EXPIRATION_WEEK"} & set(snapshot.calendar_flags)
    )

    is_gap_significant = imoex_chg is not None and abs(imoex_chg) >= 0.6
    is_cmd_significant = strongest_cmd is not None and abs(strongest_cmd[1]) >= 1.2
    is_rub_significant = rub_chg is not None and abs(rub_chg) >= 0.6

    if not (is_gap_significant or is_cmd_significant or is_rub_significant or has_macro_flag):
        return None

    # Classify GAP_FILL_RISK vs TREND_DAY_OPEN
    if imoex_chg is not None and imoex_chg >= 0.6 and breadth_up_pct >= 62.0:
        cls = "TREND_DAY_OPEN"
        setup_line = "Синхронное сильное открытие с широким ростом — приоритет продолжения тренда на откатах."
    elif imoex_chg is not None and imoex_chg <= -0.6 and breadth_up_pct <= 38.0:
        cls = "TREND_DAY_OPEN"
        setup_line = "Широкое давление продавцов на открытии — осторожнее с ловлей отскоков против импульса."
    elif is_gap_significant:
        cls = "GAP_FILL_RISK"
        setup_line = "Гэп без полного подтверждения ширины рынка — повышен риск возврата (gap-fill) к закрытию пред. сессии."
    else:
        cls = "GLOBAL_DIVERGENCE"
        setup_line = "Фокус на догоняющих движениях в сырьевых и валютных контрактах."

    lines = [
        "<b>Открытие MOEX · 10:15 МСК</b>",
        f"• <b>Тип открытия:</b> {html.escape(cls)}",
    ]
    if imoex_chg is not None:
        lines.append(f"• <b>Индекс MOEX:</b> {_fmt_pct_2(imoex_chg)}")
    if total_eq >= 6:
        lines.append(f"• <b>Ширина TQBR:</b> ▲ {adv} / ▼ {dec} ({breadth_up_pct:.0f}% в плюсе)")
    if rub_chg is not None:
        lines.append(f"• <b>Рубль (Si/CR):</b> {_fmt_pct_2(rub_chg)}")
    if strongest_cmd is not None and abs(strongest_cmd[1]) >= 0.6:
        lines.append(f"• <b>Внешнее сырьё:</b> {html.escape(strongest_cmd[0])} {_fmt_pct_2(strongest_cmd[1])}")
    if has_macro_flag:
        lines.append(f"• <b>Флаги дня:</b> {html.escape(', '.join(snapshot.calendar_flags))}")
    lines.append(f"\n<i>{html.escape(setup_line)}</i>")
    return IntradayCheckpointMessage(
        slot="post_open",
        classification=cls,
        title_ru="Открытие MOEX · 10:15 МСК",
        body_html="\n".join(lines),
    )


def evaluate_pre_us_checkpoint(
    snapshot: MarketRegimeSnapshot,
    *,
    global_quotes: Sequence[GlobalQuote] = (),
    calendar_events: Sequence[CalendarEvent] = (),
    today_date_iso: str = "",
    external_quotes: Sequence[ExternalVenueQuote] = (),
    cross_venue_snapshot: CrossVenueSnapshot | None = None,
) -> IntradayCheckpointMessage | None:
    """16:15 MSK pre-US & evening check: silent when US markets are closed (holidays/weekends)."""
    if not is_us_market_trading_day(snapshot.captured_at):
        return None
    evening_events = [
        ev
        for ev in calendar_events
        if (not today_date_iso or ev.event_date == today_date_iso)
        and (ev.importance == "HIGH" or ev.category in {"CBR", "ROSSTAT", "EXPIRATION", "DIVIDEND"})
    ]
    cmd_moves = [
        (q.label_ru, q.change_pct)
        for q in global_quotes
        if q.symbol in {"GC=F", "SI=F", "BZ=F", "NG=F", "ES=F"}
        and not getattr(q, "market_closed", False)
        and q.change_pct is not None
        and abs(q.change_pct) >= 1.2
    ]
    premarket_movers: list[tuple[str, float]] = []
    for eq in external_quotes:
        if (
            eq.asset_group == "us_equity"
            and is_us_premarket_quote_fresh(eq, snapshot.captured_at)
            and eq.premarket_price is not None
            and eq.official_close is not None
        ):
            pm_pct = ((eq.premarket_price - eq.official_close) / eq.official_close) * 100.0
            if abs(pm_pct) >= 1.5:
                premarket_movers.append((eq.symbol.split(":", maxsplit=1)[-1], round(pm_pct, 2)))
    premarket_movers.sort(key=lambda x: abs(x[1]), reverse=True)

    neo_dislocations: list[str] = []
    if cross_venue_snapshot is not None:
        for c in cross_venue_snapshot.comparisons:
            if c.asset_group != "us_equity" or c.basis_bps is None:
                continue
            if c.basis_zscore is not None and abs(c.basis_zscore) >= 2.2:
                neo_dislocations.append(
                    f"{c.local_ticker} {signed_float(c.basis_bps, 0)} б.п. (Z={signed_float(c.basis_zscore, 1)})"
                )
            elif c.basis_zscore is None and abs(c.basis_bps) >= 150.0:
                neo_dislocations.append(f"{c.local_ticker} {signed_float(c.basis_bps, 0)} б.п.")

    has_macro_flag = bool(
        {"CBR_RATE_DAY", "ROSSTAT_INFLATION_WED", "EXPIRATION_WEEK"} & set(snapshot.calendar_flags)
    )
    is_rub_move = snapshot.rub_change_pct is not None and abs(snapshot.rub_change_pct) >= 0.7
    is_imoex_move = snapshot.imoex_change_pct is not None and abs(snapshot.imoex_change_pct) >= 0.9

    if not (
        evening_events
        or cmd_moves
        or has_macro_flag
        or is_rub_move
        or is_imoex_move
        or premarket_movers
        or neo_dislocations
    ):
        return None

    cls = "PRE_US_MACRO" if (evening_events or has_macro_flag) else "GLOBAL_DIVERGENCE"
    lines = ["<b>Перед США и вечеркой · 16:15 МСК</b>"]
    if snapshot.imoex_change_pct is not None:
        lines.append(f"• <b>MOEX к закрытию:</b> {_fmt_pct_2(snapshot.imoex_change_pct)}")
    if snapshot.rub_change_pct is not None:
        lines.append(f"• <b>Валютный контур (Si/CR):</b> {_fmt_pct_2(snapshot.rub_change_pct)}")
    if cmd_moves:
        parts = [f"{html.escape(lbl)} {_fmt_pct_2(chg)}" for lbl, chg in cmd_moves[:4]]
        lines.append("• <b>Глобальный фон:</b> " + " · ".join(parts))
    if premarket_movers or neo_dislocations:
        lines.append("• <b>Премаркет США и базис Neo:</b>")
        if premarket_movers:
            pm_txt = " · ".join(f"{html.escape(sym)} {_fmt_pct_2(pct)}" for sym, pct in premarket_movers[:4])
            lines.append(f"  — Премаркет: {pm_txt}")
        if neo_dislocations:
            neo_txt = " · ".join(html.escape(x) for x in neo_dislocations[:4])
            lines.append(f"  — Базис Neo: {neo_txt}")
    if evening_events:
        lines.append("• <b>События:</b>")
        for ev in evening_events[:4]:
            t_str = f" {ev.time_msk} МСК" if ev.time_msk else ""
            lines.append(f"  — {html.escape(ev.title_ru)}{html.escape(t_str)}")
    elif "ROSSTAT_INFLATION_WED" in snapshot.calendar_flags:
        lines.append("• <b>Событие:</b> данные Росстата по инфляции в 19:00 МСК — возможен резкий вынос стопов.")
    lines.append("\n<i>На тонкой вечерней сессии (19:00–23:50) пробои без объёма и без подтверждения новостей склонны к откату.</i>")
    return IntradayCheckpointMessage(
        slot="pre_us",
        classification=cls,
        title_ru="Перед США и вечеркой · 16:15 МСК",
        body_html="\n".join(lines),
    )
