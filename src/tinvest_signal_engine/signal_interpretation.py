"""Human-readable, structured interpretation for detector signals."""

from __future__ import annotations

import math
from datetime import datetime
from typing import TYPE_CHECKING, Any

from .domain.indicators.cross_venue_arbitrage import (
    ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES,
)
from .domain.shadow_live_bridge import SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES

if TYPE_CHECKING:
    from .models import TriggerSignal


_FUTURES_CURVE_TYPES = {
    "calendar_spread_dislocation",
    "roll_migration_anomaly",
    "futures_curve_kink",
    "term_premium_shock",
    "futures_basis_momentum",
}

_PROMOTED_SHADOW_TYPES = {
    "gold_miner_catchup_long",
    "gold_miner_catchup_short",
    "energy_fx_exporter_catchup_long",
    "energy_fx_exporter_catchup_short",
    "evening_thin_dislocation_short",
    "evening_thin_dislocation_long",
    "vwap_trend_pullback_short",
    "prev_day_dump_open_bounce_long",
    "prev_day_pump_open_fade_short",
    "oi_short_squeeze_fade_short",
} | ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES | SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES


def build_signal_interpretation(signal: TriggerSignal) -> dict[str, Any]:
    """Return a compact human-readable explanation and display facts.

    The detector emits numeric facts. This layer converts them into wording that
    is useful before opening a chart: direction, percent move, estimated money
    turnover, spread, book side, and similar context.
    """
    p = signal.payload or {}
    st = signal.signal_type

    if st in _FUTURES_CURVE_TYPES:
        return _futures_curve(signal, p)
    if st == "price_jump":
        return _price_jump(signal, p)
    if st in {"confirmed_impulse_long", "confirmed_impulse_short"}:
        return _confirmed_impulse(signal, p)
    if st == "bull_trap_short":
        return _bull_trap_short(signal, p)
    if st == "bear_trap_long":
        return _bear_trap_long(signal, p)
    if st in {"absorption_pinbar_long", "absorption_pinbar_short"}:
        return _absorption_pinbar(signal, p)
    if st in {"ib_sweep_long", "ib_sweep_short"}:
        return _ib_sweep_fade(signal, p)
    if st in {"impulse_shelf_long", "impulse_shelf_short"}:
        return _impulse_shelf(signal, p)
    if st in {"oi_squeeze_breakout_long", "oi_squeeze_breakout_short"}:
        return _oi_squeeze_breakout(signal, p)
    if st in {"pdl_sweep_long", "pdh_sweep_short"}:
        return _pdh_pdl_sweep(signal, p)
    if st in {"us_judas_long", "us_judas_short"}:
        return _us_judas_swing(signal, p)
    if st in {"trapped_aggressor_long", "trapped_aggressor_short"}:
        return _trapped_aggressor(signal, p)
    if st in {"fvg_retest_long", "fvg_retest_short"}:
        return _fvg_retest(signal, p)
    if st in {"cross_metal_lead_lag_long", "cross_metal_lead_lag_short"}:
        return _cross_metal_lead_lag(signal, p)
    if st in _PROMOTED_SHADOW_TYPES or p.get("signal_origin") == "shadow_promoted":
        return _promoted_shadow_signal(signal, p)
    if st == "bond_maturity_convergence":
        return _bond_maturity_convergence(signal, p)
    if st == "volume_spike":
        return _volume_spike(signal, p)
    if st == "trade_rate_spike":
        return _trade_rate_spike(signal, p)
    if st == "spread_widening":
        return _spread_widening(signal, p)
    if st == "liquidity_vacuum":
        return _liquidity_vacuum(signal, p)
    if st == "orderbook_imbalance":
        return _orderbook_imbalance(signal, p)
    if st == "obi_dynamics":
        return _obi_dynamics(signal, p)
    if st in {"microstructure_combo_long", "microstructure_combo_short"}:
        return _microstructure_combo(signal, p)
    if st in {"orderbook_spoofing_bid_pull", "orderbook_spoofing_ask_pull"}:
        return _spoofing_pull(signal, p)
    if st == "aggressive_trade_burst":
        return _aggressive_trade_burst(signal, p)
    if st == "lead_lag_divergence":
        return _lead_lag(signal, p)
    if st == "trading_status_changed":
        return _trading_status(signal, p)
    if st == "market_access_changed":
        return _market_access(signal, p)
    if st == "price_near_limit_band":
        return _price_near_limit(signal, p)
    if st == "open_interest_spike":
        return _open_interest(signal, p)
    if st == "futures_positioning":
        return _futures_positioning(signal, p)
    if st == "candle_range_spike":
        return _candle_range(signal, p)
    if st == "orderbook_snapshot_inconsistent":
        return _orderbook_inconsistent(signal, p)
    return _generic(signal)


def _price_jump(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    pct = _num(p.get("price_change_pct"))
    change = _num(p.get("price_change"))
    start = _num(p.get("start_price"))
    current = _num(p.get("current_price"))
    signed_bps = _num(p.get("price_change_bps"))
    if pct is None and signed_bps is not None:
        pct = signed_bps / 100.0
    if pct is None and start is not None and current is not None and start > 0:
        pct = (current - start) / start * 100.0
    if change is None and start is not None and current is not None:
        change = current - start

    direction_raw = str(p.get("price_direction") or "").lower()
    if direction_raw in {"up", "down"}:
        direction = direction_raw
    elif change is not None:
        direction = "up" if change >= 0 else "down"
    elif signed_bps is not None:
        direction = "up" if signed_bps >= 0 else "down"
    elif pct is not None and p.get("price_change_pct") is not None:
        direction = "up" if pct >= 0 else "down"
    else:
        direction = "unknown"

    if pct is None:
        abs_bps = _num(p.get("abs_price_change_bps"), signal.metric_value)
        pct = abs_bps / 100.0 if abs_bps is not None else None

    if direction == "up":
        headline = f"Цена выросла на {_signed_pct(pct)} за {signal.window_seconds} с"
        direction_label = "вверх"
        pct_label = _signed_pct(pct)
    elif direction == "down":
        headline = f"Цена снизилась на {_signed_pct(pct)} за {signal.window_seconds} с"
        direction_label = "вниз"
        pct_label = _signed_pct(pct)
    else:
        headline = (
            f"Цена изменилась примерно на {_pct(pct)} за {signal.window_seconds} с"
        )
        direction_label = "неизвестно"
        pct_label = _pct(pct)
    if start is not None and current is not None:
        headline += f": {_price(start)} → {_price(current)}"
    if change is not None:
        headline += f" ({_signed_price(change)})"
    headline += "."
    facts = [
        _fact("Направление", direction_label, "direction"),
        _fact("Изменение", pct_label, "price_change_pct"),
        _fact("Старт", _price(start), "start_price"),
        _fact("Сейчас", _price(current), "current_price"),
        _fact("Δ цены", _signed_price(change), "price_change"),
        _fact("|move|", _bps(signal.metric_value), "abs_price_change_bps"),
        _fact("База", _bps(signal.baseline_value), "baseline_bps"),
    ]
    return _pack(signal, headline, facts, direction=direction)


def _confirmed_impulse(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    direction = str(p.get("direction") or "unknown")
    direction_ru = "вверх" if direction == "long" else "вниз"
    move_bps = _num(p.get("price_change_bps"))
    delta = _num(p.get("signed_delta_qty"))
    score = _num(p.get("score"), signal.metric_value)
    max_score = _num(p.get("max_score"))
    headline = (
        f"Подтверждённый импульс {direction_ru}: цена {_bps(move_bps)}, "
        f"дельта {_qty(delta)} лотов."
    )
    facts = [
        _fact("Направление", direction, "direction"),
        _fact("Движение", _bps(move_bps), "price_change_bps"),
        _fact("Дельта", _qty(delta), "signed_delta_qty"),
        _fact("Score", f"{_qty(score)}/{_qty(max_score)}", "score"),
        _fact(
            "Стакан подтвердил",
            "да" if p.get("orderbook_confirmed") else "нет",
            "orderbook_confirmed",
        ),
    ]
    tp = _num(p.get("target_price"))
    inv = _num(p.get("invalidation_price"))
    if tp is not None and tp > 0:
        facts.append(_fact("Цель", _price(tp), "target_price"))
    if inv is not None and inv > 0:
        facts.append(_fact("Уровень отмены", _price(inv), "invalidation_price"))
    return _pack(signal, headline, facts, direction=direction)


def _bull_trap_short(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    cons_bars = int(_num(p.get("consolidation_bars"), 0.0) or 0)
    cons_min = _num(p.get("consolidation_minutes"))
    brk_bars = int(_num(p.get("breakout_bars"), 1.0) or 1)
    r_lo = _num(p.get("range_low"))
    r_hi = _num(p.get("range_high"))
    peak = _num(p.get("fakeout_peak"))
    stop = _num(p.get("invalidation_price"), peak)
    target = _num(p.get("target_price"))
    brk_bps = _num(p.get("breakout_bps"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    flush_bps = _num(p.get("flush_drop_bps"), signal.metric_value)
    flush_atr = _num(p.get("flush_atr_multiple"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    broke_low = bool(p.get("broke_consolidation_low"))

    cons_part = (
        f"Накопление {_fmt(cons_min, 0)} мин ({cons_bars}×5m) [{_fmt(r_lo, 4)} .. {_fmt(r_hi, 4)}]"
        if cons_min is not None and r_lo is not None and r_hi is not None
        else "Накопление на 5m"
    )
    sweep_part = (
        f"ложный вынос вверх до {_fmt(peak, 4)} (+{_bps(brk_bps)}, {brk_bars}×5m)"
        if peak is not None
        else "ложный вынос вверх"
    )
    flush_details: list[str] = []
    if flush_bps is not None:
        flush_details.append(f"−{_bps(flush_bps)} от пика")
    if flush_atr is not None:
        flush_details.append(f"{_fmt(flush_atr, 1)}×ATR")
    if vol_ratio is not None:
        flush_details.append(f"объём ×{_fmt(vol_ratio, 1)}")
    if delta is not None and delta != 0:
        flush_details.append(f"дельта {_signed_number(delta, 0)}")
    if notional is not None:
        flush_details.append(f"оборот {_money(notional, signal)}")
    flush_meta = f" ({', '.join(flush_details)})" if flush_details else ""

    tail = " Пробита и нижняя граница накопления." if broke_low else ""
    lvl_parts: list[str] = []
    if target is not None:
        lvl_parts.append(f"ориентир цели {_fmt(target, 4)}")
    if stop is not None:
        lvl_parts.append(f"отмена шорта выше {_fmt(stop, 4)}")
    invalidation = f" {' · '.join(lvl_parts).capitalize()}." if lvl_parts else ""
    headline = (
        f"{cons_part} → {sweep_part} и резкий слив с закрытием 5m на "
        f"{_fmt(trig_close, 4)}{flush_meta}.{tail}{invalidation}"
    )

    facts = [
        _fact("Направление", "вниз (шорт)", "direction"),
        _fact(
            "Диапазон накопления",
            f"{_fmt(r_lo, 4)} .. {_fmt(r_hi, 4)}" if r_lo is not None and r_hi is not None else None,
            "consolidation_range",
        ),
        _fact(
            "Длительность базы",
            f"{_fmt(cons_min, 0)} мин ({cons_bars} свечей)" if cons_min is not None else None,
            "consolidation_minutes",
        ),
        _fact("Пик выноса (стоп)", _fmt(peak, 4) if peak is not None else None, "fakeout_peak"),
        _fact("Вынос над базой", f"+{_bps(brk_bps)}" if brk_bps is not None else None, "breakout_bps"),
        _fact("Закрытие слива", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Импульс от пика", f"−{_bps(flush_bps)}" if flush_bps is not None else None, "flush_drop_bps"),
        _fact("Сила к ATR", f"{_fmt(flush_atr, 1)}×ATR" if flush_atr is not None else None, "flush_atr_multiple"),
        _fact("Объём к базе", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="down")


def _bear_trap_long(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    cons_bars = int(_num(p.get("consolidation_bars"), 0.0) or 0)
    cons_min = _num(p.get("consolidation_minutes"))
    brk_bars = int(_num(p.get("breakout_bars"), 1.0) or 1)
    r_lo = _num(p.get("range_low"))
    r_hi = _num(p.get("range_high"))
    spring_low = _num(p.get("spring_low"))
    stop = _num(p.get("invalidation_price"), spring_low)
    brk_bps = _num(p.get("breakdown_bps"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    reclaim_bps = _num(p.get("reclaim_rise_bps"), signal.metric_value)
    reclaim_atr = _num(p.get("reclaim_atr_multiple"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    target = _num(p.get("target_price"))
    broke_high = bool(p.get("broke_consolidation_high"))

    cons_part = (
        f"Накопление {_fmt(cons_min, 0)} мин ({cons_bars}×5m) [{_fmt(r_lo, 4)} .. {_fmt(r_hi, 4)}]"
        if cons_min is not None and r_lo is not None and r_hi is not None
        else "Накопление на 5m"
    )
    sweep_part = (
        f"ложный прокол дна до {_fmt(spring_low, 4)} (−{_bps(brk_bps)}, {brk_bars}×5m)"
        if spring_low is not None
        else "ложный пробой дна"
    )
    meta: list[str] = []
    if reclaim_bps is not None:
        meta.append(f"+{_bps(reclaim_bps)} от дна")
    if reclaim_atr is not None:
        meta.append(f"{_fmt(reclaim_atr, 1)}×ATR")
    if vol_ratio is not None:
        meta.append(f"объём ×{_fmt(vol_ratio, 1)}")
    if delta is not None and delta != 0:
        meta.append(f"дельта {_signed_number(delta, 0)}")
    if notional is not None:
        meta.append(f"оборот {_money(notional, signal)}")
    meta_str = f" ({', '.join(meta)})" if meta else ""
    tail = " Пробита и верхняя граница накопления." if broke_high else ""
    levels = []
    if target is not None:
        levels.append(f"ориентир цели {_fmt(target, 4)}")
    if stop is not None:
        levels.append(f"отмена ниже {_fmt(stop, 4)}")
    lvl_str = f" {' · '.join(levels).capitalize()}." if levels else ""

    headline = (
        f"{cons_part} → {sweep_part} и резкий выкуп с закрытием 5m на "
        f"{_fmt(trig_close, 4)}{meta_str}.{tail}{lvl_str}"
    )
    facts = [
        _fact("Направление", "вверх (лонг)", "direction"),
        _fact(
            "Диапазон базы",
            f"{_fmt(r_lo, 4)} .. {_fmt(r_hi, 4)}" if r_lo is not None and r_hi is not None else None,
            "consolidation_range",
        ),
        _fact("Минимум срыва (стоп)", _fmt(spring_low, 4) if spring_low is not None else None, "spring_low"),
        _fact("Закрытие выкупа", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Объём к базе", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up")


def _absorption_pinbar(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    ext = _num(p.get("extremum_price"))
    stretch = _num(p.get("stretch_bps"))
    wick = _num(p.get("wick_ratio"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    rng_atr = _num(p.get("range_atr_multiple"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"), ext)
    target = _num(p.get("target_price"))

    pole = "дна" if is_long else "пика"
    act = "выкуп в лонг" if is_long else "отбой в шорт"
    stop_cmp = "ниже" if is_long else "выше"
    wick_pct = _pct(wick * 100.0) if wick is not None else "—"
    headline = (
        f"После растяжки на {_bps(stretch)} лимитная плотность поглотила поток у {pole} "
        f"{_fmt(ext, 4)}: тень отбоя {wick_pct} ({_fmt(rng_atr, 1)}×ATR), объём ×{_fmt(vol_ratio, 1)}, "
        f"дельта перевернулась ({_signed_number(delta, 0)}), закрытие 5m {_fmt(trig_close, 4)} ({act}, "
        f"оборот {_money(notional, signal)}). Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", "вверх (лонг)" if is_long else "вниз (шорт)", "direction"),
        _fact("Экстремум поглощения", _fmt(ext, 4) if ext is not None else None, "extremum_price"),
        _fact("Тень отбоя", wick_pct, "wick_ratio"),
        _fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Закрытие 5m", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Стоп / отмена", _fmt(stop, 4) if stop is not None else None, "invalidation_price"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _ib_sweep_fade(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    ib_lo = _num(p.get("ib_low"))
    ib_hi = _num(p.get("ib_high"))
    ib_mid = _num(p.get("ib_mid"))
    sweep_ext = _num(p.get("sweep_extreme"))
    sweep_bps = _num(p.get("sweep_bps"))
    rej_atr = _num(p.get("rejection_atr_multiple"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    target = _num(p.get("target_price"), ib_mid)

    edge_ru = "нижней границы" if is_long else "верхней границы"
    stop_cmp = "ниже" if is_long else "выше"
    headline = (
        f"Баланс первого часа 10:00–11:00 МСК [{_fmt(ib_lo, 4)} .. {_fmt(ib_hi, 4)}] → "
        f"ложный вынос {edge_ru} до {_fmt(sweep_ext, 4)} ({_bps(sweep_bps)}) и резкий возврат внутрь "
        f"на {_fmt(trig_close, 4)} ({_fmt(rej_atr, 1)}×ATR, объём ×{_fmt(vol_ratio, 1)}, "
        f"дельта {_signed_number(delta, 0)}, оборот {_money(notional, signal)}). "
        f"Цель возврата {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(sweep_ext, 4)}."
    )
    facts = [
        _fact("Направление", "вверх к IB-mid (лонг)" if is_long else "вниз к IB-mid (шорт)", "direction"),
        _fact(
            "Утренний баланс (IB)",
            f"{_fmt(ib_lo, 4)} .. {_fmt(ib_hi, 4)}" if ib_lo is not None and ib_hi is not None else None,
            "ib_range",
        ),
        _fact("Экстремум выноса (стоп)", _fmt(sweep_ext, 4) if sweep_ext is not None else None, "sweep_extreme"),
        _fact("Закрытие возврата", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Цель (середина IB)", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _impulse_shelf(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    imp_bps = _num(p.get("impulse_bps"))
    sh_bars = int(_num(p.get("shelf_bars"), 0.0) or 0)
    sh_min = _num(p.get("shelf_minutes"))
    sh_lo = _num(p.get("shelf_low"))
    sh_hi = _num(p.get("shelf_high"))
    retrace = _num(p.get("retracement_fraction"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"))
    target = _num(p.get("target_price"))

    dir_word = "вверх" if is_long else "вниз"
    stop_cmp = "ниже" if is_long else "выше"
    retrace_str = _pct(retrace * 100.0) if retrace is not None else "—"
    headline = (
        f"Импульс {dir_word} на {_bps(imp_bps)} → плоская «сухая» полка {_fmt(sh_min, 0)} мин "
        f"({sh_bars}×5m) [{_fmt(sh_lo, 4)} .. {_fmt(sh_hi, 4)}] без глубокого отката "
        f"(возврат всего {retrace_str}) и пробой продолжения на {_fmt(trig_close, 4)} "
        f"(объём ×{_fmt(vol_ratio, 1)} к полке, дельта {_signed_number(delta, 0)}, "
        f"оборот {_money(notional, signal)}). Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", f"добой {dir_word}", "direction"),
        _fact("Первый импульс", _bps(imp_bps), "impulse_bps"),
        _fact(
            "Границы полки",
            f"{_fmt(sh_lo, 4)} .. {_fmt(sh_hi, 4)}" if sh_lo is not None and sh_hi is not None else None,
            "shelf_range",
        ),
        _fact("Глубина отката", retrace_str, "retracement_fraction"),
        _fact("Закрытие пробоя", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Цель (2-я нога)", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Стоп за полкой", _fmt(stop, 4) if stop is not None else None, "invalidation_price"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _oi_squeeze_breakout(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    box_lo = _num(p.get("box_low"))
    box_hi = _num(p.get("box_high"))
    comp = _num(p.get("atr_compression_ratio"))
    oi_delta = _num(p.get("open_interest_delta"))
    body_atr = _num(p.get("body_atr_multiple"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"))
    target = _num(p.get("target_price"))

    dir_word = "вверх (лонг)" if is_long else "вниз (шорт)"
    stop_cmp = "ниже" if is_long else "выше"
    comp_pct = _pct(comp * 100.0) if comp is not None else "—"
    headline = (
        f"Сжатие 5m-волатильности [{_fmt(box_lo, 4)} .. {_fmt(box_hi, 4)}] (ATR сжался до {comp_pct}) → "
        f"истинный пробой {dir_word} с закрытием на {_fmt(trig_close, 4)} ({_fmt(body_atr, 1)}×ATR) "
        f"при наборе новых позиций ΔOI {_signed_number(oi_delta, 0)}, объёме ×{_fmt(vol_ratio, 1)} "
        f"и дельте {_signed_number(delta, 0)} (оборот {_money(notional, signal)}). "
        f"Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", dir_word, "direction"),
        _fact(
            "Коридор сжатия",
            f"{_fmt(box_lo, 4)} .. {_fmt(box_hi, 4)}" if box_lo is not None and box_hi is not None else None,
            "squeeze_box",
        ),
        _fact("Прирост ОИ (ΔOI)", _signed_number(oi_delta, 0) if oi_delta is not None else None, "open_interest_delta"),
        _fact("Закрытие пробоя", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Сила свечи", f"{_fmt(body_atr, 1)}×ATR" if body_atr is not None else None, "body_atr_multiple"),
        _fact("Объём к базе", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Стоп / отмена", _fmt(stop, 4) if stop is not None else None, "invalidation_price"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _pdh_pdl_sweep(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type == "pdl_sweep_long" or str(p.get("direction")) == "long"
    pdh = _num(p.get("prev_day_high"))
    pdl = _num(p.get("prev_day_low"))
    swept = _num(p.get("swept_level"), pdl if is_long else pdh)
    sweep_ext = _num(p.get("sweep_extreme"))
    sweep_bps = _num(p.get("sweep_bps"))
    rej_atr = _num(p.get("rejection_atr_multiple"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"), sweep_ext)
    target = _num(p.get("target_price"))

    lvl_name = "минимума предыдущего дня PDL" if is_long else "максимума предыдущего дня PDH"
    act_ru = "возврат в лонг" if is_long else "возврат в шорт"
    stop_cmp = "ниже" if is_long else "выше"
    headline = (
        f"Первое за день снятие стопов за уровнем {lvl_name} ({_fmt(swept, 4)}) до "
        f"{_fmt(sweep_ext, 4)} ({_bps(sweep_bps)}) и резкий {act_ru} с закрытием 5m на "
        f"{_fmt(trig_close, 4)} ({_fmt(rej_atr, 1)}×ATR, объём ×{_fmt(vol_ratio, 1)}, "
        f"дельта {_signed_number(delta, 0)}, оборот {_money(notional, signal)}). "
        f"Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", "вверх от PDL (лонг)" if is_long else "вниз от PDH (шорт)", "direction"),
        _fact("Уровень PDL / PDH", _fmt(swept, 4) if swept is not None else None, "swept_level"),
        _fact(
            "Диапазон предыдущего дня",
            f"{_fmt(pdl, 4)} .. {_fmt(pdh, 4)}" if pdl is not None and pdh is not None else None,
            "prev_day_range",
        ),
        _fact("Экстремум выноса (стоп)", _fmt(sweep_ext, 4) if sweep_ext is not None else None, "sweep_extreme"),
        _fact("Закрытие возврата", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _us_judas_swing(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    eu_lo = _num(p.get("eu_low"))
    eu_hi = _num(p.get("eu_high"))
    sweep_ext = _num(p.get("sweep_extreme"))
    sweep_bps = _num(p.get("sweep_bps"))
    rej_atr = _num(p.get("rejection_atr_multiple"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"), sweep_ext)
    target = _num(p.get("target_price"), _num(p.get("eu_mid")))

    edge_ru = "дна премаркета США" if is_long else "верха премаркета США"
    stop_cmp = "ниже" if is_long else "выше"
    headline = (
        f"Коридор 13:30–16:25 МСК [{_fmt(eu_lo, 4)} .. {_fmt(eu_hi, 4)}] → на открытии Америки "
        f"(Judas Swing) ложный вынос {edge_ru} до {_fmt(sweep_ext, 4)} ({_bps(sweep_bps)}) и возврат "
        f"внутрь диапазона на {_fmt(trig_close, 4)} ({_fmt(rej_atr, 1)}×ATR, объём ×{_fmt(vol_ratio, 1)}, "
        f"дельта {_signed_number(delta, 0)}, оборот {_money(notional, signal)}). "
        f"Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", "вверх в диапазон (лонг)" if is_long else "вниз в диапазон (шорт)", "direction"),
        _fact(
            "Коридор 13:30–16:25 МСК",
            f"{_fmt(eu_lo, 4)} .. {_fmt(eu_hi, 4)}" if eu_lo is not None and eu_hi is not None else None,
            "eu_range",
        ),
        _fact("Экстремум выноса (стоп)", _fmt(sweep_ext, 4) if sweep_ext is not None else None, "sweep_extreme"),
        _fact("Закрытие возврата", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _trapped_aggressor(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    ext = _num(p.get("extremum_price"))
    trap_delta = _num(p.get("trapped_delta_qty"))
    trap_share = _num(p.get("trapped_delta_share"))
    rev_atr = _num(p.get("reversal_atr_multiple"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"), ext)
    target = _num(p.get("target_price"))

    who_ru = "рыночный продавец на низах" if is_long else "рыночный покупатель на хаях"
    dir_ru = "вверх (лонг)" if is_long else "вниз (шорт)"
    stop_cmp = "ниже" if is_long else "выше"
    share_str = _signed_pct(trap_share * 100.0) if trap_share is not None else "—"
    headline = (
        f"На прошлой 5m свече у {_fmt(ext, 4)} застрял крупный {who_ru} "
        f"(дельта ловушки {_signed_number(trap_delta, 0)}, {share_str} объёма), и текущая свеча "
        f"полностью поглотила его тело в сторону {dir_ru} с закрытием {_fmt(trig_close, 4)} "
        f"({_fmt(rev_atr, 1)}×ATR, объём ×{_fmt(vol_ratio, 1)}, дельта разворота {_signed_number(delta, 0)}, "
        f"оборот {_money(notional, signal)}). Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", dir_ru, "direction"),
        _fact("Экстремум ловушки (стоп)", _fmt(ext, 4) if ext is not None else None, "extremum_price"),
        _fact("Запертая дельта (пред. 5m)", _signed_number(trap_delta, 0) if trap_delta is not None else None, "trapped_delta_qty"),
        _fact("Перекос дельты ловушки", share_str, "trapped_delta_share"),
        _fact("Закрытие поглощения", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Дельта поглощения", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}" if vol_ratio is not None else None, "volume_ratio"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _fvg_retest(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    fvg_lo = _num(p.get("fvg_low"))
    fvg_hi = _num(p.get("fvg_high"))
    gap_bps = _num(p.get("fvg_gap_bps"))
    disp_atr = _num(p.get("displacement_body_atr"))
    bars_ago = int(_num(p.get("bars_since_displacement"), 0.0) or 0)
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"))
    target = _num(p.get("target_price"))

    dir_ru = "вверх (лонг)" if is_long else "вниз (шорт)"
    stop_cmp = "ниже" if is_long else "выше"
    headline = (
        f"Импульсный имбаланс FVG [{_fmt(fvg_lo, 4)} .. {_fmt(fvg_hi, 4)}] ({_bps(gap_bps)}, "
        f"свеча разрыва {_fmt(disp_atr, 1)}×ATR {bars_ago}×5m назад) протестирован впервые и дал отбой "
        f"{dir_ru} с закрытием на {_fmt(trig_close, 4)} (объём ×{_fmt(vol_ratio, 1)}, "
        f"дельта {_signed_number(delta, 0)}, оборот {_money(notional, signal)}). "
        f"Цель {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", dir_ru, "direction"),
        _fact(
            "Зона FVG (имбаланс)",
            f"{_fmt(fvg_lo, 4)} .. {_fmt(fvg_hi, 4)}" if fvg_lo is not None and fvg_hi is not None else None,
            "fvg_zone",
        ),
        _fact("Ширина FVG", _bps(gap_bps), "fvg_gap_bps"),
        _fact("Импульс разрыва", f"{_fmt(disp_atr, 1)}×ATR" if disp_atr is not None else None, "displacement_body_atr"),
        _fact("Закрытие ретеста", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Ориентир цели", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Стоп за FVG", _fmt(stop, 4) if stop is not None else None, "invalidation_price"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _cross_metal_lead_lag(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    is_long = signal.signal_type.endswith("_long") or str(p.get("direction")) == "long"
    leader = str(p.get("leader_ticker") or "GD")
    beta = _num(p.get("beta"))
    lead_bps = _num(p.get("leader_move_bps"))
    foll_bps = _num(p.get("follower_move_bps"))
    lag_bps = _num(p.get("lag_bps"))
    trig_close = _num(p.get("trigger_close"), p.get("last_price"))
    vol_ratio = _num(p.get("volume_ratio"))
    delta = _num(p.get("signed_delta_qty"))
    notional = _num(p.get("window_notional"))
    stop = _num(p.get("invalidation_price"))
    target = _num(p.get("target_price"))

    dir_ru = "вверх (лонг)" if is_long else "вниз (шорт)"
    stop_cmp = "ниже" if is_long else "выше"
    lead_pct = lead_bps / 100.0 if lead_bps is not None else None
    foll_pct = foll_bps / 100.0 if foll_bps is not None else None
    lag_abs = abs(lag_bps) if lag_bps is not None else None
    headline = (
        f"Поводырь {leader} за 15 мин прошёл {_signed_pct(lead_pct)}, тогда как {signal.ticker} "
        f"сдвинулся лишь на {_signed_pct(foll_pct)} (отставание с учётом β={_fmt(beta, 2)} составляет "
        f"{_bps(lag_abs)}) и начал старт догона {dir_ru} на {_fmt(trig_close, 4)} "
        f"(дельта {_signed_number(delta, 0)}, объём ×{_fmt(vol_ratio, 1)}, оборот {_money(notional, signal)}). "
        f"Цель догона {_fmt(target, 4)}, отмена {stop_cmp} {_fmt(stop, 4)}."
    )
    facts = [
        _fact("Направление", f"догон {dir_ru}", "direction"),
        _fact("Поводырь (Золото)", leader, "leader_ticker"),
        _fact("Импульс золота (15m)", _signed_pct(lead_pct), "leader_move_bps"),
        _fact("Движение инструмента (15m)", _signed_pct(foll_pct), "follower_move_bps"),
        _fact("Отставание по бете", _bps(lag_abs), "lag_bps"),
        _fact("Текущая цена", _fmt(trig_close, 4) if trig_close is not None else None, "trigger_close"),
        _fact("Цель догона", _fmt(target, 4) if target is not None else None, "target_price"),
        _fact("Стоп / отмена", _fmt(stop, 4) if stop is not None else None, "invalidation_price"),
        _fact("Дельта 5m", _signed_number(delta, 0) if delta is not None else None, "signed_delta_qty"),
        _fact("Оборот 5m", _money(notional, signal), "window_notional"),
    ]
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _bond_maturity_convergence(
    signal: TriggerSignal, p: dict[str, Any]
) -> dict[str, Any]:
    direction = str(p.get("price_direction") or "unknown")
    direction_ru = (
        "рост к номиналу"
        if direction == "up"
        else "снижение к номиналу"
        if direction == "down"
        else "направление не определено"
    )
    clean_price = _num(p.get("clean_price"))
    target = _num(p.get("target_clean_price"), 100.0)
    sessions = int(_num(p.get("sessions_to_maturity"), 0.0) or 0)
    success_rate = _num(p.get("historical_success_rate"))
    headline = (
        f"Ожидается {direction_ru}: чистая цена {_price(clean_price)} → "
        f"{_price(target)} примерно за {sessions} торговых сессий."
    )
    facts = [
        _fact("Направление", direction_ru, "direction"),
        _fact("Чистая цена", _price(clean_price), "clean_price"),
        _fact("Номинал", _price(target), "target_clean_price"),
        _fact("До погашения", f"{sessions} торговых сессий", "sessions"),
        _fact(
            "Подтверждено историей",
            _pct(success_rate * 100.0 if success_rate is not None else None),
            "historical_success_rate",
        ),
    ]
    return _pack(signal, headline, facts, direction=direction)


def _volume_spike(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    lots = _num(p.get("window_lots"), signal.metric_value)
    units = _num(p.get("window_units"))
    notional = _num(p.get("window_notional"))
    last_price = _num(p.get("last_price"))
    ratio = _ratio(signal.metric_value, signal.baseline_value)
    headline = f"Объём за {signal.window_seconds} с: {_qty(lots)} лотов"
    if notional is not None:
        headline += f", оборот {_money(notional, signal)}"
    if ratio is not None:
        headline += f" ({ratio} к базе)"
    headline += "."
    facts = [
        _fact("Лоты", _qty(lots), "window_lots"),
        _fact("Штуки/контракты", _qty(units), "window_units"),
        _fact("Оборот", _money(notional, signal), "window_notional"),
        _fact("Последняя цена", _price(last_price), "last_price"),
        _fact("База объёма", _qty(signal.baseline_value), "baseline_lots"),
        _fact("К базе", ratio, "ratio_to_baseline"),
    ]
    signed_delta = _num(p.get("signed_delta_qty"))
    price_change_bps = _num(p.get("price_change_bps"))
    direction = "activity"
    if signed_delta is not None and signed_delta != 0:
        facts.append(_fact("Дельта", _qty(signed_delta), "signed_delta_qty"))
    if price_change_bps is not None and price_change_bps != 0:
        facts.append(_fact("Изм. цены", _bps(price_change_bps), "price_change_bps"))
        if price_change_bps > 10:
            direction = "up"
        elif price_change_bps < -10:
            direction = "down"
    elif signed_delta is not None:
        if signed_delta > 0:
            direction = "up"
        elif signed_delta < 0:
            direction = "down"
    return _pack(signal, headline, facts, direction=direction)


def _trade_rate_spike(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    count = _num(p.get("trade_count"), signal.metric_value)
    notional = _num(p.get("window_notional"))
    avg = _num(p.get("avg_trade_notional"))
    ratio = _ratio(signal.metric_value, signal.baseline_value)
    headline = f"Частота сделок: {_qty(count)} принтов за {signal.window_seconds} с"
    if notional is not None:
        headline += f", оборот {_money(notional, signal)}"
    if ratio is not None:
        headline += f" ({ratio} к базе)"
    headline += "."
    facts = [
        _fact("Сделки", _qty(count), "trade_count"),
        _fact("Оборот", _money(notional, signal), "window_notional"),
        _fact("Средний чек", _money(avg, signal), "avg_trade_notional"),
        _fact("Лоты", _qty(_num(p.get("window_lots"))), "window_lots"),
        _fact("К базе", ratio, "ratio_to_baseline"),
    ]
    signed_delta = _num(p.get("signed_delta_qty"))
    price_change_bps = _num(p.get("price_change_bps"))
    direction = "activity"
    if signed_delta is not None and signed_delta != 0:
        facts.append(_fact("Дельта", _qty(signed_delta), "signed_delta_qty"))
    if price_change_bps is not None and price_change_bps != 0:
        facts.append(_fact("Изм. цены", _bps(price_change_bps), "price_change_bps"))
        if price_change_bps > 10:
            direction = "up"
        elif price_change_bps < -10:
            direction = "down"
    elif signed_delta is not None:
        if signed_delta > 0:
            direction = "up"
        elif signed_delta < 0:
            direction = "down"
    return _pack(signal, headline, facts, direction=direction)


def _spread_widening(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    bid = _num(p.get("best_bid"))
    ask = _num(p.get("best_ask"))
    spread_price = _num(p.get("spread_price"))
    spread_bps = _num(p.get("spread_bps"), signal.metric_value)
    headline = f"Спред расширился до {_bps(spread_bps)}"
    if spread_price is not None:
        headline += f" ({_price(spread_price)})"
    if bid is not None and ask is not None:
        headline += f": bid {_price(bid)}, ask {_price(ask)}"
    headline += "."
    facts = [
        _fact("Спред", _bps(spread_bps), "spread_bps"),
        _fact("Спред в цене", _price(spread_price), "spread_price"),
        _fact("Bid", _price(bid), "best_bid"),
        _fact("Ask", _price(ask), "best_ask"),
        _fact("Bid объём", _qty(_num(p.get("top_bid_qty"))), "top_bid_qty"),
        _fact("Ask объём", _qty(_num(p.get("top_ask_qty"))), "top_ask_qty"),
    ]
    return _pack(signal, headline, facts, direction="liquidity")


def _liquidity_vacuum(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    drop = _num(p.get("depth_drop_ratio"), signal.metric_value)
    spread = _num(p.get("spread_bps"))
    side = str(p.get("weaker_side") or "both")
    headline = (
        f"Глубина стакана сократилась на {_pct(drop * 100 if drop is not None else None)}, "
        f"спред расширился до {_bps(spread)}."
    )
    facts = [
        _fact(
            "Падение глубины",
            _pct(drop * 100 if drop is not None else None),
            "depth_drop_ratio",
        ),
        _fact("Спред", _bps(spread), "spread_bps"),
        _fact("Слабая сторона", side, "weaker_side"),
        _fact("Bid сейчас", _qty(_num(p.get("current_bid_qty"))), "current_bid_qty"),
        _fact("Ask сейчас", _qty(_num(p.get("current_ask_qty"))), "current_ask_qty"),
    ]
    return _pack(signal, headline, facts, direction="liquidity")


def _orderbook_imbalance(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    ratio = _num(p.get("imbalance_ratio"))
    bid_qty = _num(p.get("top_bid_qty"))
    ask_qty = _num(p.get("top_ask_qty"))
    side = str(p.get("dominant_side") or ("bid" if (ratio or 0.5) >= 0.5 else "ask"))
    side_ru = "покупателей bid" if side == "bid" else "продавцов ask"
    share = ratio if side == "bid" else (1.0 - ratio if ratio is not None else None)
    headline = f"В стакане перекос в сторону {side_ru}"
    if share is not None:
        headline += f": {_pct(share * 100)} верхней глубины"
    if bid_qty is not None and ask_qty is not None:
        headline += f" (bid {_qty(bid_qty)} / ask {_qty(ask_qty)})"
    headline += "."
    facts = [
        _fact("Сторона", side, "dominant_side"),
        _fact(
            "Bid share",
            _pct((ratio or 0) * 100) if ratio is not None else None,
            "imbalance_ratio",
        ),
        _fact("Bid объём", _qty(bid_qty), "top_bid_qty"),
        _fact("Ask объём", _qty(ask_qty), "top_ask_qty"),
        _fact(
            "Дисбаланс",
            _pct(_num(p.get("imbalance_abs"), signal.metric_value) * 100),
            "imbalance_abs",
        ),
    ]
    return _pack(signal, headline, facts, direction=side)


def _obi_dynamics(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    delta = _num(p.get("delta_obi"))
    obi = _num(p.get("obi"))
    direction = "bid" if (delta or 0) > 0 else "ask"
    headline = (
        f"OBI быстро сместился в сторону {direction}: Δ={_signed_number(delta, 3)}"
    )
    if obi is not None:
        headline += f", текущий OBI={_signed_number(obi, 3)}"
    headline += "."
    facts = [
        _fact("OBI", _signed_number(obi, 3), "obi"),
        _fact("Δ OBI", _signed_number(delta, 3), "delta_obi"),
        _fact("Bid объём", _qty(_num(p.get("top_bid_qty"))), "top_bid_qty"),
        _fact("Ask объём", _qty(_num(p.get("top_ask_qty"))), "top_ask_qty"),
    ]
    return _pack(signal, headline, facts, direction=direction)


def _microstructure_combo(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    score = _num(p.get("score"), signal.metric_value)
    min_score = _num(p.get("min_score"), signal.baseline_value)
    detail = p.get("combo_detail") if isinstance(p.get("combo_detail"), dict) else {}
    points = (
        detail.get("points_awarded")
        if isinstance(detail.get("points_awarded"), dict)
        else {}
    )
    matched = []
    if points.get("spread"):
        matched.append("спред")
    if points.get("tick_rate"):
        matched.append("частота сделок")
    if points.get("imbalance_long") or points.get("imbalance_short"):
        matched.append("перекос стакана")
    if points.get("delta_long") or points.get("delta_short"):
        matched.append("агрессивная дельта")
    side = "long" if "long" in signal.signal_type else "short"
    headline = f"Комбо {side}: score {_fmt(score, 0)}/{_fmt(min_score, 0)}"
    if matched:
        headline += " за счёт: " + ", ".join(matched)
    headline += "."
    facts = [
        _fact("Score", f"{_fmt(score, 0)}/{_fmt(min_score, 0)}", "score"),
        _fact("Imbalance", _fmt(_num(p.get("imbalance_ratio")), 2), "imbalance_ratio"),
        _fact(
            "Signed delta", _qty(_num(p.get("signed_delta_qty"))), "signed_delta_qty"
        ),
        _fact("Matched", ", ".join(matched), "matched_components"),
    ]
    return _pack(signal, headline, facts, direction=side)


def _spoofing_pull(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    side = str(
        p.get("wall_side") or ("ask" if "ask_pull" in signal.signal_type else "bid")
    )
    side_ru = "аска" if side == "ask" else "бида" if side == "bid" else side
    prev = _num(p.get("prev_wall_qty"))
    cur = _num(p.get("cur_wall_qty"))
    drop = None
    if prev and prev > 0 and cur is not None:
        drop = (prev - cur) / prev * 100.0
    headline = f"Снятие крупной стены {side_ru}: объём упал на {_pct(drop)}"
    if prev is not None and cur is not None:
        headline += f" ({_qty(prev)} → {_qty(cur)} лотов)"
    headline += f", mid сдвинулся всего на {_bps(_num(p.get('mid_move_bps')))}."
    facts = [
        _fact("Сторона", side, "wall_side"),
        _fact("Drop", _pct(drop), "drop_pct"),
        _fact("Было", _qty(prev), "prev_wall_qty"),
        _fact("Стало", _qty(cur), "cur_wall_qty"),
        _fact("Mid move", _bps(_num(p.get("mid_move_bps"))), "mid_move_bps"),
    ]
    return _pack(signal, headline, facts, direction=side)


def _aggressive_trade_burst(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    direction = str(p.get("direction") or "")
    direction_ru = (
        "покупок"
        if direction == "buy"
        else "продаж"
        if direction == "sell"
        else "сделок"
    )
    prints = _num(p.get("print_count"), signal.metric_value)
    qty = _num(p.get("abs_qty_sum"))
    units = _num(p.get("abs_units_sum"))
    notional = _num(p.get("estimated_notional"))
    window_ms = _num(p.get("window_ms"))
    headline = f"Пачка агрессивных {direction_ru}: {_qty(prints)} принтов"
    if window_ms is not None:
        headline += f" за {_fmt(window_ms, 0)} мс"
    if notional is not None:
        headline += f", оценочный оборот {_money(notional, signal)}"
    headline += "."
    facts = [
        _fact("Направление", direction, "direction"),
        _fact("Принты", _qty(prints), "print_count"),
        _fact("Лоты", _qty(qty), "abs_qty_sum"),
        _fact("Штуки/контракты", _qty(units), "abs_units_sum"),
        _fact("Оборот", _money(notional, signal), "estimated_notional"),
    ]
    return _pack(signal, headline, facts, direction=direction)


def _promoted_shadow_signal(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    st = signal.signal_type
    is_long = st.endswith("_long") or str(p.get("direction") or "") == "long"
    dir_ru = "вверх (лонг)" if is_long else "вниз (шорт)"
    entry = _num(p.get("trigger_close"), p.get("last_price"))
    target = _num(p.get("target_price"))
    stop = _num(p.get("invalidation_price"))
    notional = _num(p.get("window_notional"))
    vol_ratio = _num(p.get("volume_ratio"))
    stop_cmp = "ниже" if is_long else "выше"

    facts: list[dict[str, str]] = [_fact("Направление", dir_ru, "direction")]
    base_reason = str(p.get("reason_ru") or "").strip()
    if not base_reason:
        if st.startswith(("gold_miner_catchup_", "energy_fx_exporter_catchup_")):
            leader = str(p.get("leader_ticker") or "лидер")
            l_mv = _num(p.get("leader_move_bps"))
            lag = _num(p.get("lag_bps"))
            base_reason = f"Расхождение с лидером {leader} ({_bps(l_mv)}), отставание {_bps(lag)}."
        elif st.startswith("evening_thin_dislocation_"):
            vwap = _num(p.get("main_session_vwap"))
            dev = _num(p.get("deviation_bps"))
            base_reason = f"Отклонение цены на тонкой вечерней сессии ({_bps(dev)}) от VWAP основной сессии {_fmt(vwap, 4)}."
        elif st == "vwap_trend_pullback_short":
            vwap = _num(p.get("session_vwap"))
            base_reason = f"Откат фьючерса к VWAP {_fmt(vwap, 4)} внутри нисходящего тренда."
        elif st.startswith("prev_day_"):
            ret = _num(p.get("prev_day_return_bps"))
            base_reason = f"Контртрендовая реакция на открытии после движения пред. дня ({_bps(ret)})."
        elif st == "oi_short_squeeze_fade_short":
            mv = _num(p.get("price_move_30m_bps"))
            oi = _num(p.get("oi_change_30m_pct"))
            base_reason = f"Выдыхание шорт-сквиза: цена {_bps(mv)}, ОИ {_signed_pct(oi)} за 30 мин."
        else:
            base_reason = "Статистически подтверждённый паттерн."

    plan_bits: list[str] = []
    if entry is not None:
        plan_bits.append(f"вход около {_fmt(entry, 4)}")
        facts.append(_fact("Ориентир входа", _fmt(entry, 4), "trigger_close"))
    if target is not None:
        plan_bits.append(f"цель {_fmt(target, 4)}")
        facts.append(_fact("Ориентир цели", _fmt(target, 4), "target_price"))
    if stop is not None:
        plan_bits.append(f"отмена {stop_cmp} {_fmt(stop, 4)}")
        facts.append(_fact("Отмена (стоп)", _fmt(stop, 4), "invalidation_price"))

    if p.get("leader_ticker"):
        facts.append(_fact("Лидер", str(p["leader_ticker"]), "leader_ticker"))
    if _num(p.get("lag_bps")) is not None:
        facts.append(_fact("Отставание", _bps(_num(p.get("lag_bps"))), "lag_bps"))
    if _num(p.get("main_session_vwap")) is not None:
        facts.append(_fact("VWAP основной сессии", _fmt(_num(p.get("main_session_vwap")), 4), "main_session_vwap"))
    if _num(p.get("session_vwap")) is not None:
        facts.append(_fact("VWAP сессии", _fmt(_num(p.get("session_vwap")), 4), "session_vwap"))
    if _num(p.get("oi_change_30m_pct")) is not None:
        facts.append(_fact("ΔОИ за 30м", _signed_pct(_num(p.get("oi_change_30m_pct"))), "oi_change_30m_pct"))
    if vol_ratio is not None and vol_ratio > 0:
        facts.append(_fact("Объём к норме", f"×{_fmt(vol_ratio, 1)}", "volume_ratio"))
    if notional is not None and notional > 0:
        facts.append(_fact("Оборот 5m", _money(notional, signal), "window_notional"))

    headline = base_reason.rstrip(".") + "."
    if plan_bits:
        headline += " " + ", ".join(plan_bits).capitalize() + "."
    return _pack(signal, headline, facts, direction="up" if is_long else "down")


def _lead_lag(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    leader = _num(p.get("leader_range_bps"), signal.metric_value)
    follower = _num(p.get("follower_range_bps"), signal.z_score)
    leader_id = str(p.get("leader_instrument_id") or "")
    headline = (
        f"Lead-lag: лидер прошёл {_bps(leader)}, а этот инструмент только {_bps(follower)} "
        f"за {signal.window_seconds} с."
    )
    facts = [
        _fact("Лидер", leader_id, "leader_instrument_id"),
        _fact("Leader range", _bps(leader), "leader_range_bps"),
        _fact("Follower range", _bps(follower), "follower_range_bps"),
    ]
    return _pack(signal, headline, facts, direction="lag")


def _trading_status(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    prev = str(p.get("previous_status", "—"))
    cur = str(p.get("current_status", "—"))
    return _pack(
        signal,
        f"Торговый статус изменился: {prev} → {cur}.",
        [_fact("Было", prev, "previous_status"), _fact("Стало", cur, "current_status")],
        direction="status",
    )


def _market_access(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    changes = p.get("changes") if isinstance(p.get("changes"), list) else []
    headline = (
        "Изменился доступ к заявкам: "
        + (", ".join(map(str, changes)) or "см. payload")
        + "."
    )
    facts = [
        _fact(
            "Limit orders",
            str(p.get("limit_order_available_flag")),
            "limit_order_available_flag",
        ),
        _fact(
            "Market orders",
            str(p.get("market_order_available_flag")),
            "market_order_available_flag",
        ),
    ]
    return _pack(signal, headline, facts, direction="status")


def _price_near_limit(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    side = str(p.get("nearest_limit_side") or "")
    side_ru = "верхнего" if side == "upper" else "нижнего"
    dist = _num(p.get("nearest_limit_distance_bps"), signal.metric_value)
    headline = f"Цена рядом с {side_ru} дневным лимитом: расстояние {_bps(dist)}."
    facts = [
        _fact("Сторона лимита", side, "nearest_limit_side"),
        _fact("Расстояние", _bps(dist), "nearest_limit_distance_bps"),
        _fact("Mid", _price(_num(p.get("mid"))), "mid"),
        _fact("Limit up", _price(_num(p.get("limit_up"))), "limit_up"),
        _fact("Limit down", _price(_num(p.get("limit_down"))), "limit_down"),
    ]
    return _pack(signal, headline, facts, direction=side)


def _open_interest(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    oi = _num(p.get("open_interest"), signal.metric_value)
    ratio = _ratio(signal.metric_value, signal.baseline_value)
    headline = f"Открытый интерес: {_qty(oi)}"
    if ratio is not None:
        headline += f" ({ratio} к базе)"
    headline += "."
    facts = [
        _fact("Open interest", _qty(oi), "open_interest"),
        _fact("База", _qty(signal.baseline_value), "baseline_open_interest"),
        _fact("К базе", ratio, "ratio_to_baseline"),
    ]
    return _pack(signal, headline, facts, direction="activity")


def _futures_positioning(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    regime = str(p.get("regime") or "unknown")
    direction = str(p.get("direction") or "unknown")
    labels = {
        "long_build": "набор длинных позиций",
        "short_build": "набор коротких позиций",
        "short_covering": "закрытие коротких позиций",
        "long_liquidation": "закрытие длинных позиций",
    }
    delta = _num(p.get("open_interest_delta"))
    move = _num(p.get("price_change_bps"))
    headline = (
        f"Фьючерс: {labels.get(regime, 'смена позиционирования')}; "
        f"OI {_signed_number(delta, 0)}, цена {_bps(move)}."
    )
    facts = [
        _fact("Режим", regime, "regime"),
        _fact("Δ OI", _signed_number(delta, 0), "open_interest_delta"),
        _fact("Движение цены", _bps(move), "price_change_bps"),
        _fact("Open interest", _qty(_num(p.get("open_interest"))), "open_interest"),
    ]
    return _pack(signal, headline, facts, direction=direction)


def _futures_curve(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    raw_legs = p.get("legs")
    legs = (
        [leg for leg in raw_legs if isinstance(leg, dict)][:3]
        if isinstance(raw_legs, list)
        else []
    )
    pair = " / ".join(_curve_leg_label(leg) for leg in legs)
    if not pair:
        pair = str(p.get("chain_id") or signal.ticker)
    direction = str(p.get("direction") or "unknown")
    deviation = _num(p.get("deviation_bps"))
    facts: list[dict[str, Any] | None] = []

    if signal.signal_type == "roll_migration_anomaly":
        oi_change = _num(p.get("oi_share_change"))
        volume_change = _num(p.get("volume_share_change"))
        detail = (
            "перенос в дальний срок; доля дальнего в OI "
            f"{_curve_percentage_points(oi_change)}, "
            f"в объёме {_curve_percentage_points(volume_change)}"
        )
        facts.extend(
            [
                _fact(
                    "Δ доли OI дальнего",
                    _curve_percentage_points(oi_change),
                    "oi_share_change",
                ),
                _fact(
                    "Δ доли объёма дальнего",
                    _curve_percentage_points(volume_change),
                    "volume_share_change",
                ),
            ]
        )
    elif signal.signal_type == "futures_curve_kink":
        middle = {
            "middle_rich": "средний срок дороже соседних",
            "middle_cheap": "средний срок дешевле соседних",
        }.get(direction, "средний срок отклонился от соседних")
        detail = f"{middle}; отклонение {_curve_signed_bps(deviation)}"
    elif signal.signal_type == "term_premium_shock":
        annual_change = _num(p.get("annual_premium_change"))
        detail = (
            "премия за срок изменилась на "
            f"{_curve_percentage_points(annual_change)} годовых"
        )
        facts.append(
            _fact(
                "Δ годовой премии",
                _curve_percentage_points(annual_change),
                "annual_premium_change",
            )
        )
    elif signal.signal_type == "futures_basis_momentum":
        difference = _num(p.get("momentum_difference_bps"), deviation)
        horizon = _num(p.get("horizon_seconds"))
        horizon_label = (
            f" за {_fmt(horizon / 60, 0)} мин" if horizon is not None else ""
        )
        detail = f"разница динамики сроков{horizon_label} {_curve_signed_bps(difference)}"
        facts.extend(
            [
                _fact(
                    "Разница динамики",
                    _curve_signed_bps(difference),
                    "momentum_difference_bps",
                ),
                _fact(
                    "Горизонт",
                    f"{_fmt(horizon, 0)} с" if horizon is not None else None,
                    "horizon_seconds",
                ),
                _fact("Метод", "внутридневная исследовательская адаптация", "method"),
            ]
        )
    else:
        movement = {
            "widening": "спред расширился",
            "narrowing": "спред сузился",
        }.get(direction, "календарный спред изменился")
        detail = f"{movement}; отклонение {_curve_signed_bps(deviation)}"

    score = _num(p.get("score"), signal.z_score)
    notional = _num(p.get("window_notional"))
    absolute_score = abs(score) if score is not None else None
    headline = f"{pair}: {detail}; |z|={_fmt(absolute_score, 1)}"
    if notional is not None:
        headline += f", оборот ног {_money(notional, signal)}"
    headline += ". Наблюдаемая аномалия, без прогноза направления цены."

    facts.extend(
        [
            _fact("Контракты и исполнение", pair, "legs"),
            _fact("Отклонение", _curve_signed_bps(deviation), "deviation_bps"),
            _fact("Сила отклонения |z|", _fmt(absolute_score, 2), "score"),
            _fact("Оборот ног", _money(notional, signal), "window_notional"),
            _fact("Точек базы", _qty(_num(p.get("baseline_points"))), "baseline_points"),
            _fact(
                "Подтверждение",
                f"{_fmt(_num(p.get('persistence_seconds')), 0)} с",
                "persistence_seconds",
            ),
            _fact(
                "Возраст котировок",
                f"{_fmt(_num(p.get('quote_age_seconds')), 1)} с",
                "quote_age_seconds",
            ),
            _fact(
                "Разница времени котировок",
                f"{_fmt(_num(p.get('quote_skew_seconds')), 1)} с",
                "quote_skew_seconds",
            ),
            _fact("Статус", "экспериментальное наблюдение", "evidence_status"),
        ]
    )
    for index, leg in enumerate(legs, 1):
        facts.extend(
            [
                _fact(f"Срок {index}", _curve_leg_label(leg), f"leg_{index}"),
                _fact(
                    f"Цена срока {index}",
                    _fmt(_num(leg.get("mid")), 4),
                    f"leg_{index}_mid",
                ),
                _fact(
                    f"Оборот срока {index}",
                    _money(_num(leg.get("notional_rub")), signal),
                    f"leg_{index}_notional_rub",
                ),
                _fact(
                    f"OI срока {index}",
                    _qty(_num(leg.get("open_interest"))),
                    f"leg_{index}_open_interest",
                ),
            ]
        )
    return _pack(signal, headline, facts, direction=direction)


def _curve_leg_label(leg: dict[str, Any]) -> str:
    ticker = str(leg.get("ticker") or "неизвестный контракт")
    raw_expiration = leg.get("expiration_at")
    try:
        expiration = (
            raw_expiration
            if isinstance(raw_expiration, datetime)
            else datetime.fromisoformat(str(raw_expiration))
        )
    except (TypeError, ValueError, OverflowError):
        return f"{ticker} (исполнение —)"
    return f"{ticker} ({expiration:%d.%m.%Y})"


def _curve_signed_bps(value: Any) -> str:
    number = _num(value)
    return f"{_signed_number(number, 1)} б.п." if number is not None else "—"


def _curve_percentage_points(value: Any) -> str:
    number = _num(value)
    return f"{_signed_number(number * 100, 2)} п.п." if number is not None else "—"


def _candle_range(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    range_pct = _num(p.get("range_pct"), signal.metric_value / 100.0)
    headline = f"Свеча с широким диапазоном: {_pct(range_pct)} за интервал."
    facts = [
        _fact("Range", _pct(range_pct), "range_pct"),
        _fact("Open", _price(_num(p.get("open"))), "open"),
        _fact("High", _price(_num(p.get("high"))), "high"),
        _fact("Low", _price(_num(p.get("low"))), "low"),
        _fact("Close", _price(_num(p.get("close"))), "close"),
    ]
    return _pack(signal, headline, facts, direction="volatility")


def _orderbook_inconsistent(signal: TriggerSignal, p: dict[str, Any]) -> dict[str, Any]:
    headline = f"Биржа пометила снимок стакана как несогласованный; mid={_price(_num(p.get('mid'), signal.metric_value))}."
    return _pack(
        signal,
        headline,
        [_fact("Mid", _price(_num(p.get("mid"), signal.metric_value)), "mid")],
        direction="data_quality",
    )


def _generic(signal: TriggerSignal) -> dict[str, Any]:
    ratio = _ratio(signal.metric_value, signal.baseline_value)
    headline = (
        f"Метрика {signal.signal_type}: {_fmt(signal.metric_value, 4)} "
        f"против базы {_fmt(signal.baseline_value, 4)}"
    )
    if ratio is not None:
        headline += f" ({ratio})"
    headline += "."
    return _pack(
        signal,
        headline,
        [
            _fact("Metric", _fmt(signal.metric_value, 4), "metric_value"),
            _fact("Baseline", _fmt(signal.baseline_value, 4), "baseline_value"),
            _fact("z-score", _fmt(signal.z_score, 2), "z_score"),
        ],
        direction="unknown",
    )


def _pack(
    signal: TriggerSignal,
    headline: str,
    facts: list[dict[str, Any] | None],
    *,
    direction: str,
) -> dict[str, Any]:
    clean_facts = [fact for fact in facts if fact and fact.get("value")]
    return {
        "version": "signal_interpretation_v1",
        "headline_ru": headline,
        "direction": direction,
        "window_seconds": signal.window_seconds,
        "facts": clean_facts,
    }


def _fact(label: str, value: Any, key: str) -> dict[str, Any] | None:
    if value is None or value == "":
        return None
    return {"label": label, "value": str(value), "key": key}


def _num(*values: Any) -> float | None:
    for value in values:
        if value is None or value == "":
            continue
        try:
            out = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(out):
            return out
    return None


def _ratio(value: Any, baseline: Any) -> str | None:
    v = _num(value)
    b = _num(baseline)
    if v is None or b is None or abs(b) < 1e-12:
        return None
    return f"x{_fmt(v / b, 2)}"


def _fmt(value: Any, digits: int = 2) -> str:
    v = _num(value)
    if v is None:
        return "—"
    if abs(v) >= 1_000_000_000:
        return _decimal(v / 1_000_000_000, 2) + " млрд"
    if abs(v) >= 1_000_000:
        return _decimal(v / 1_000_000, 2) + " млн"
    if abs(v) >= 10_000:
        return _decimal(v / 1_000, 1) + " тыс"
    return _decimal(v, digits)


def _decimal(value: float, digits: int) -> str:
    if digits <= 0:
        text = f"{value:.0f}"
    else:
        text = f"{value:.{digits}f}".rstrip("0").rstrip(".")
    return text.replace(".", ",")


def _signed_number(value: Any, digits: int = 2) -> str:
    v = _num(value)
    if v is None:
        return "—"
    sign = "+" if v > 0 else ""
    return sign + _decimal(v, digits)


def _pct(value: Any) -> str:
    v = _num(value)
    if v is None:
        return "—"
    return _decimal(v, 2) + "%"


def _signed_pct(value: Any) -> str:
    v = _num(value)
    if v is None:
        return "—"
    sign = "+" if v > 0 else ""
    return sign + _decimal(v, 2) + "%"


def _bps(value: Any) -> str:
    v = _num(value)
    if v is None:
        return "—"
    return _decimal(v, 1) + " б.п."


def _qty(value: Any) -> str:
    return _fmt(value, 0)


def _price(value: Any) -> str:
    v = _num(value)
    if v is None:
        return "—"
    return _decimal(v, 4) + " ₽"


def _signed_price(value: Any) -> str:
    v = _num(value)
    if v is None:
        return "—"
    sign = "+" if v > 0 else ""
    return sign + _decimal(v, 4) + " ₽"


def _money(value: Any, signal: TriggerSignal) -> str:
    v = _num(value)
    if v is None:
        return "—"
    suffix = "₽" if signal.class_code.upper() else "в валюте цены"
    return "≈ " + _fmt(v, 2) + " " + suffix
