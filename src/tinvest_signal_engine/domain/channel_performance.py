"""Domain models and pure calculations for the Telegram channel performance card."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from statistics import median
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

_MSK_TZ = timezone(timedelta(hours=3))


EVALUATION_HORIZONS_SECONDS: tuple[int, ...] = (
    60,
    300,
    900,
    1800,
    3600,
    7200,
    14400,
)

BOT_SCENARIO_FEE_PCT: float = 0.08

SIGNAL_TYPE_LABELS_RU: dict[str, str] = {
    "price_jump": "Импульс цены",
    "aggressive_trade_burst": "Крупные сделки",
    "confirmed_impulse_long": "Подтверждённый импульс",
    "confirmed_impulse_short": "Подтверждённый импульс",
    "bull_trap_short": "Ложный пробой вверх",
    "bear_trap_long": "Ложный пробой вниз",
    "absorption_pinbar_long": "Поглощение покупателем",
    "absorption_pinbar_short": "Поглощение продавцом",
    "ib_sweep_long": "Снятие стопов снизу",
    "ib_sweep_short": "Снятие стопов сверху",
    "impulse_shelf_long": "Пробой полки вверх",
    "impulse_shelf_short": "Пробой полки вниз",
    "oi_squeeze_breakout_long": "Шорт-сквиз",
    "oi_squeeze_breakout_short": "Лонг-сквиз",
    "cross_metal_lead_lag_long": "Импульс по металлам",
    "cross_metal_lead_lag_short": "Импульс по металлам",
    "us_judas_long": "Ложный вынос на открытии США",
    "us_judas_short": "Ложный вынос на открытии США",
    "pdl_sweep_long": "Снятие минимума дня",
    "pdh_sweep_short": "Снятие максимума дня",
    "trapped_aggressor_long": "Ловушка продавцов",
    "trapped_aggressor_short": "Ловушка покупателей",
    "fvg_retest_long": "Ре-тест имбаланса",
    "fvg_retest_short": "Ре-тест имбаланса",
    "futures_positioning": "Позиционирование",
    "sweep_high": "Снятие стопов сверху",
    "sweep_low": "Снятие стопов снизу",
    "pdh_sweep_long": "Пробой максимума дня",
    "pdl_sweep_short": "Пробой минимума дня",
    "clearing_trap_rebound_long": "Ловушка у клиринга",
    "clearing_trap_rebound_short": "Ловушка у клиринга",
    "clearing_momentum_long": "Импульс после клиринга",
    "clearing_momentum_short": "Импульс после клиринга",
    "morning_open_gap_play_long": "Отыгрыш утреннего гэпа",
    "morning_open_gap_play_short": "Отыгрыш утреннего гэпа",
    "morning_gap_continuation_long": "Продолжение утреннего гэпа",
    "morning_gap_continuation_short": "Продолжение утреннего гэпа",
    "evening_thin_dislocation_long": "Перекос на вечерней сессии",
    "evening_thin_dislocation_short": "Перекос на вечерней сессии",
    "gold_miner_catchup_long": "Догон золотодобытчиков",
    "gold_miner_catchup_short": "Догон золотодобытчиков",
    "energy_fx_exporter_catchup_long": "Догон экспортёров (нефть/FX)",
    "energy_fx_exporter_catchup_short": "Догон экспортёров (нефть/FX)",
    "contour_premium_dislocation_long": "Перекос контура РФ",
    "contour_premium_dislocation_short": "Перекос контура РФ",
    "global_commodity_lead_moex_lag_long": "Лаг сырья Global → MOEX",
    "global_commodity_lead_moex_lag_short": "Лаг сырья Global → MOEX",
    "global_crypto_lead_lag_long": "Крипто OKX → MOEX/Neo: догон",
    "global_crypto_lead_lag_short": "Крипто OKX → MOEX/Neo: догон",
    "us_close_anchor_reversion_long": "Возврат Neo к якорю США",
    "us_close_anchor_reversion_short": "Возврат Neo к якорю США",
    "global_metal_anchor_divergence_long": "Расхождение металла Global → MOEX",
    "global_metal_anchor_divergence_short": "Расхождение металла Global → MOEX",
    "neo_basis_zscore_reversion_long": "Отклонение базиса Neo Z-score",
    "neo_basis_zscore_reversion_short": "Отклонение базиса Neo Z-score",
    "local_crypto_venue_spread_long": "Тройной спред OKX/Neo/MOEX крипто",
    "local_crypto_venue_spread_short": "Тройной спред OKX/Neo/MOEX крипто",
    "okx_funding_crowding_fade_long": "Разгрузка OKX по фандингу",
    "okx_funding_crowding_fade_short": "Разгрузка OKX по фандингу",
    "synthetic_rub_metal_parity_long": "Синтетика рублёвого золота/серебра",
    "synthetic_rub_metal_parity_short": "Синтетика рублёвого золота/серебра",
    "us_premarket_neo_lead_lag_long": "Премаркет США → Neo: догон",
    "us_premarket_neo_lead_lag_short": "Премаркет США → Neo: догон",
    "us_cash_open_convergence_long": "Открытие США: сведение к VWAP/кэшу",
    "us_cash_open_convergence_short": "Открытие США: сведение к VWAP/кэшу",
    "asia_eu_handover_long": "Эстафета Азия/ЕС → MOEX",
    "asia_eu_handover_short": "Эстафета Азия/ЕС → MOEX",
    "post_clearing_us_catchup_long": "После клиринга: догон за миром",
    "post_clearing_us_catchup_short": "После клиринга: догон за миром",
    "weekend_neo_anchor_fade_long": "Выходной дрейф Neo от якоря США",
    "weekend_neo_anchor_fade_short": "Выходной дрейф Neo от якоря США",
    "spot_perp_basis_dislocation_long": "Перекос базиса вечного фьюча",
    "spot_perp_basis_dislocation_short": "Перекос базиса вечного фьюча",
    "perpetual_funding_extreme_long": "Экстремум фандинга",
    "perpetual_funding_extreme_short": "Экстремум фандинга",
    "sector_leader_follower_lag_long": "Секторный догон лидера",
    "sector_leader_follower_lag_short": "Секторный догон лидера",
    "cross_asset_catchup_long": "Кросс-активный догон",
    "cross_asset_catchup_short": "Кросс-активный догон",
    "microstructure_combo_long": "Комбо микроструктуры",
    "microstructure_combo_short": "Комбо микроструктуры",
    "price_volume_range_combo_long": "Импульс цены и объёма",
    "price_volume_range_combo_short": "Импульс цены и объёма",
    "volume_spike": "Всплеск объёма",
    "trade_rate_spike": "Всплеск частоты сделок",
    "candle_range_spike": "Расширение диапазона свечи",
    "orderbook_imbalance": "Дисбаланс стакана",
    "obi_dynamics": "Скачок дисбаланса (OBI)",
    "liquidity_vacuum": "Вакуум ликвидности",
    "spread_widening": "Расширение спреда",
    "orderbook_spoofing_ask_pull": "Снятие крупного оффера",
    "orderbook_spoofing_bid_pull": "Снятие крупного бида",
    "price_near_limit_band": "Цена у планки биржи",
    "futures_basis_momentum": "Импульс базиса фьючерса",
    "futures_curve_kink": "Излом кривой фьючерсов",
    "calendar_spread_dislocation": "Перекос календарного спреда",
    "lead_lag_divergence": "Дивергенция лидер–ведомый",
    "roll_migration_anomaly": "Аномалия перекладки ОИ",
    "term_premium_shock": "Шок срочной премии",
    "bond_maturity_convergence": "Сближение ОФЗ к погашению",
}


def display_signal_label(signal_type: str) -> str:
    """Return a trader-friendly Russian label for a directional signal type."""
    key = (signal_type or "").strip().lower()
    if key in SIGNAL_TYPE_LABELS_RU:
        return SIGNAL_TYPE_LABELS_RU[key]
    if key.endswith("_long"):
        return "Сигнал вверх"
    if key.endswith("_short"):
        return "Сигнал вниз"
    return key.replace("_", " ").capitalize()


def resolve_signal_direction(
    signal_type: str,
    payload: dict[str, Any] | None = None,
    metric_value: float | None = None,
) -> str | None:
    """Resolve 'long' or 'short' for directional signals; None for non-directional."""
    if signal_type.endswith("_long"):
        return "long"
    if signal_type.endswith("_short"):
        return "short"
    if payload:
        raw = str(payload.get("direction") or payload.get("side") or "").strip().lower()
        if raw in {"long", "buy", "up", "bull", "bullish"}:
            return "long"
        if raw in {"short", "sell", "down", "bear", "bearish"}:
            return "short"
    if signal_type in {"price_jump", "aggressive_trade_burst", "futures_positioning"}:
        if payload:
            for key in ("signed_return_bps", "price_change_pct", "return_pct", "delta_pct"):
                val = payload.get(key)
                if isinstance(val, (int, float)) and val != 0:
                    return "long" if val > 0 else "short"
        if metric_value is not None and metric_value != 0:
            return "long" if metric_value > 0 else "short"
    return None


def compute_best_horizon_outcome(
    *,
    direction: str,
    entry_price: float,
    horizon_prices: Sequence[tuple[int, float]],
) -> tuple[float, int] | None:
    """Return (max directional return pct, horizon_seconds) across available horizons."""
    if entry_price <= 0 or not horizon_prices:
        return None
    if direction not in {"long", "short"}:
        raise ValueError(f"Unsupported direction: {direction}")
    best: tuple[float, int] | None = None
    for horizon_seconds, price in horizon_prices:
        if price <= 0:
            continue
        pct = (
            (price - entry_price) / entry_price * 100.0
            if direction == "long"
            else (entry_price - price) / entry_price * 100.0
        )
        if best is None or pct > best[0]:
            best = (pct, horizon_seconds)
    return best


def compute_best_horizon_return_pct(
    *,
    direction: str,
    entry_price: float,
    horizon_prices: Sequence[float],
) -> float | None:
    """Return the maximum directional percentage return across available horizons."""
    outcome = compute_best_horizon_outcome(
        direction=direction,
        entry_price=entry_price,
        horizon_prices=tuple((0, price) for price in horizon_prices),
    )
    return outcome[0] if outcome is not None else None


def simulate_bot_scenario_trade(
    *,
    direction: str,
    entry_price: float,
    target_price: float,
    stop_price: float,
    forward_prices: Sequence[float],
    is_window_closed: bool = True,
    fee_pct: float = BOT_SCENARIO_FEE_PCT,
    recovery_mode: bool = True,
    recovery_bars: int = 45,
    cap_multiplier: float = 1.8,
    max_cap_pct: float = 1.5,
) -> tuple[str, float] | None:
    """Chronologically simulate explicit bot TP/SL levels net of round-trip fee."""
    if direction not in {"long", "short"}:
        return None
    if entry_price <= 0 or target_price <= 0 or stop_price <= 0 or not forward_prices:
        return None
    if direction == "long" and not (stop_price < entry_price < target_price):
        return None
    if direction == "short" and not (target_price < entry_price < stop_price):
        return None

    sign = 1.0 if direction == "long" else -1.0
    if not recovery_mode:
        for price in forward_prices:
            if price <= 0:
                continue
            hit_stop = price <= stop_price if direction == "long" else price >= stop_price
            if hit_stop:
                gross = (stop_price - entry_price) / entry_price * 100.0 * sign
                return "STOP", gross - fee_pct
            hit_tp = price >= target_price if direction == "long" else price <= target_price
            if hit_tp:
                gross = (target_price - entry_price) / entry_price * 100.0 * sign
                return "TP", gross - fee_pct
    else:
        cap_dist = min(
            entry_price * (max_cap_pct / 100.0),
            abs(entry_price - stop_price) * cap_multiplier,
        )
        cap_price = entry_price - sign * cap_dist
        be_price = entry_price * (1.0 + sign * fee_pct / 100.0)
        in_recovery = False
        rec_age = 0
        for price in forward_prices:
            if price <= 0:
                continue
            hit_cap = price <= cap_price if direction == "long" else price >= cap_price
            if hit_cap:
                gross = (cap_price - entry_price) / entry_price * 100.0 * sign
                return "STOP", gross - fee_pct
            if not in_recovery:
                hit_tp = price >= target_price if direction == "long" else price <= target_price
                if hit_tp:
                    gross = (target_price - entry_price) / entry_price * 100.0 * sign
                    return "TP", gross - fee_pct
                hit_soft_sl = price <= stop_price if direction == "long" else price >= stop_price
                if hit_soft_sl:
                    in_recovery = True
                    rec_age = 0
            else:
                rec_age += 1
                hit_be = price >= be_price if direction == "long" else price <= be_price
                if hit_be:
                    return "BE", 0.0
                if rec_age >= recovery_bars:
                    gross = (price - entry_price) / entry_price * 100.0 * sign
                    net = gross - fee_pct
                    return ("TIME" if net > 0 else "STOP"), net

    if not is_window_closed:
        return "OPEN", 0.0
    valid_prices = [p for p in forward_prices if p > 0]
    if not valid_prices:
        return None
    gross = (valid_prices[-1] - entry_price) / entry_price * 100.0 * sign
    return "TIME", gross - fee_pct


def simulate_dynamic_bot_trade(
    *,
    direction: str,
    entry_price: float,
    forward_prices: Sequence[float],
    is_window_closed: bool = True,
    fee_pct: float = BOT_SCENARIO_FEE_PCT,
    early_min: int = 5,
    early_cut_pct: float = -0.15,
    early_max_peak_pct: float = 0.12,
    be_trigger_pct: float = 0.18,
    trail_trigger_pct: float = 0.35,
    trail_distance_pct: float = 0.20,
    sl_pct: float = 0.50,
) -> tuple[str, float] | None:
    """Simulate walk-forward C5 dynamic exit: 5m early cancel + BE@+0.18% + trailing runner."""
    if direction not in {"long", "short"} or entry_price <= 0 or not forward_prices:
        return None
    sign = 1.0 if direction == "long" else -1.0
    best = 0.0
    cur_sl = -abs(sl_pct)
    valid_rets = [((p - entry_price) / entry_price) * 100.0 * sign for p in forward_prices if p > 0]
    if not valid_rets:
        return None
    for idx, r in enumerate(valid_rets, start=1):
        best = max(best, r)
        if r <= cur_sl:
            if abs(cur_sl - fee_pct) < 1e-6:
                return "BE", 0.0
            return ("TRAIL" if cur_sl > fee_pct else "STOP"), cur_sl - fee_pct
        if idx == early_min and r <= early_cut_pct and best < early_max_peak_pct:
            return "EARLY_5M", r - fee_pct
        if best >= be_trigger_pct:
            cur_sl = max(cur_sl, fee_pct)
        if best >= trail_trigger_pct:
            cur_sl = max(cur_sl, best - trail_distance_pct)
    if not is_window_closed:
        return "OPEN", 0.0
    return "TIME", valid_rets[-1] - fee_pct


@dataclass(frozen=True, slots=True)
class SignalOutcomeObservation:
    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    direction: str
    detected_at: datetime
    entry_price: float
    best_return_pct: float
    best_horizon_seconds: int = 0
    bot_outcome: str | None = None
    bot_net_return_pct: float | None = None


@dataclass(frozen=True, slots=True)
class BotScenarioSummary:
    total_count: int
    tp_count: int
    stop_count: int
    time_count: int
    open_count: int
    win_count: int
    total_net_return_pct: float
    avg_win_pct: float
    avg_loss_pct: float
    worst_stop_pct: float
    be_count: int = 0
    early_cancel_count: int = 0

    @property
    def win_rate_pct(self) -> float:
        return (self.win_count / self.total_count * 100.0) if self.total_count else 0.0


@dataclass(frozen=True, slots=True)
class SignalTypeSummary:
    label: str
    total_count: int
    positive_count: int
    total_return_pct: float
    best_return_pct: float
    best_ticker: str = ""

    @property
    def positive_share_pct(self) -> float:
        return (self.positive_count / self.total_count * 100.0) if self.total_count else 0.0


@dataclass(frozen=True, slots=True)
class HorizonBucketSummary:
    horizon_seconds: int
    label: str
    total_count: int
    positive_count: int
    total_return_pct: float
    avg_return_pct: float


@dataclass(frozen=True, slots=True)
class ChannelPerformanceReport:
    period_start: date
    period_end: date
    total_evaluated: int
    positive_count: int
    negative_count: int
    total_return_pct: float
    avg_positive_return_pct: float
    avg_negative_return_pct: float
    median_realization_minutes: float
    equity_curve: tuple[float, ...]
    by_horizon: tuple[HorizonBucketSummary, ...]
    best_signal: SignalOutcomeObservation | None
    top_signals: tuple[SignalOutcomeObservation, ...]
    by_type: tuple[SignalTypeSummary, ...]
    observations: tuple[SignalOutcomeObservation, ...] = ()
    bot_scenario: BotScenarioSummary | None = None

    @property
    def win_rate_pct(self) -> float:
        return (self.positive_count / self.total_evaluated * 100.0) if self.total_evaluated else 0.0


def build_channel_performance_report(
    observations: Sequence[SignalOutcomeObservation],
    *,
    period_start: date,
    period_end: date,
    top_limit: int = 5,
    type_limit: int = 4,
) -> ChannelPerformanceReport:
    """Aggregate evaluated delivered signals into a subscriber-facing summary."""
    total_evaluated = len(observations)
    positives = [obs for obs in observations if obs.best_return_pct > 0]
    negatives = [obs for obs in observations if obs.best_return_pct <= 0]
    positive_count = len(positives)
    negative_count = len(negatives)
    total_return_pct = sum(obs.best_return_pct for obs in observations)
    avg_positive_return_pct = (
        sum(obs.best_return_pct for obs in positives) / positive_count
        if positive_count
        else 0.0
    )
    avg_negative_return_pct = (
        sum(obs.best_return_pct for obs in negatives) / negative_count
        if negative_count
        else 0.0
    )
    realization_minutes = [
        obs.best_horizon_seconds / 60.0
        for obs in observations
        if obs.best_horizon_seconds > 0
    ]
    median_realization_minutes = (
        float(median(realization_minutes)) if realization_minutes else 0.0
    )
    chronological = sorted(observations, key=lambda item: item.detected_at)
    curve: list[float] = [0.0]
    running = 0.0
    for item in chronological:
        running += item.best_return_pct
        curve.append(running)
    ranked = sorted(positives, key=lambda item: item.best_return_pct, reverse=True)
    best_signal = ranked[0] if ranked else None
    top_signals = tuple(ranked[:top_limit])

    grouped: dict[str, list[SignalOutcomeObservation]] = {}
    for obs in observations:
        grouped.setdefault(display_signal_label(obs.signal_type), []).append(obs)

    type_rows: list[SignalTypeSummary] = []
    for label, items in grouped.items():
        pos_items = [x for x in items if x.best_return_pct > 0]
        best_item = max(items, key=lambda x: x.best_return_pct)
        type_rows.append(
            SignalTypeSummary(
                label=label,
                total_count=len(items),
                positive_count=len(pos_items),
                total_return_pct=sum(x.best_return_pct for x in items),
                best_return_pct=best_item.best_return_pct,
                best_ticker=best_item.ticker,
            )
        )
    type_rows.sort(key=lambda row: (row.total_return_pct, row.positive_count, row.total_count), reverse=True)

    horizon_groups: dict[int, list[SignalOutcomeObservation]] = {}
    for obs in observations:
        if obs.best_horizon_seconds > 0:
            horizon_groups.setdefault(obs.best_horizon_seconds, []).append(obs)
    by_horizon: list[HorizonBucketSummary] = []
    for sec in EVALUATION_HORIZONS_SECONDS:
        items = horizon_groups.get(sec, [])
        if not items and not horizon_groups:
            continue
        mins = sec // 60
        lbl = f"{mins}м" if mins < 60 else f"{mins // 60}ч"
        cnt = len(items)
        pos_cnt = sum(1 for x in items if x.best_return_pct > 0)
        tot_ret = sum(x.best_return_pct for x in items)
        by_horizon.append(
            HorizonBucketSummary(
                horizon_seconds=sec,
                label=lbl,
                total_count=cnt,
                positive_count=pos_cnt,
                total_return_pct=tot_ret,
                avg_return_pct=(tot_ret / cnt) if cnt else 0.0,
            )
        )

    closed_bot = [
        obs
        for obs in observations
        if obs.bot_outcome in {"TP", "TRAIL", "BE", "EARLY_5M", "STOP", "TIME"}
        and obs.bot_net_return_pct is not None
    ]
    open_bot_count = sum(1 for obs in observations if obs.bot_outcome == "OPEN")
    bot_scenario: BotScenarioSummary | None = None
    if closed_bot or open_bot_count > 0:
        bot_returns = [float(obs.bot_net_return_pct or 0.0) for obs in closed_bot]
        bot_wins = [r for r in bot_returns if r > 0]
        bot_losses = [r for r in bot_returns if r < 0]
        stop_returns = [
            float(obs.bot_net_return_pct or 0.0)
            for obs in closed_bot
            if obs.bot_outcome in {"STOP", "EARLY_5M"}
        ]
        bot_scenario = BotScenarioSummary(
            total_count=len(closed_bot),
            tp_count=sum(1 for obs in closed_bot if obs.bot_outcome in {"TP", "TRAIL"}),
            stop_count=sum(1 for obs in closed_bot if obs.bot_outcome == "STOP"),
            time_count=sum(1 for obs in closed_bot if obs.bot_outcome == "TIME"),
            open_count=open_bot_count,
            win_count=len(bot_wins),
            total_net_return_pct=sum(bot_returns),
            avg_win_pct=(sum(bot_wins) / len(bot_wins)) if bot_wins else 0.0,
            avg_loss_pct=(sum(bot_losses) / len(bot_losses)) if bot_losses else 0.0,
            worst_stop_pct=min(stop_returns) if stop_returns else 0.0,
            be_count=sum(1 for obs in closed_bot if obs.bot_outcome == "BE"),
            early_cancel_count=sum(1 for obs in closed_bot if obs.bot_outcome == "EARLY_5M"),
        )

    return ChannelPerformanceReport(
        period_start=period_start,
        period_end=period_end,
        total_evaluated=total_evaluated,
        positive_count=positive_count,
        negative_count=negative_count,
        total_return_pct=total_return_pct,
        avg_positive_return_pct=avg_positive_return_pct,
        avg_negative_return_pct=avg_negative_return_pct,
        median_realization_minutes=median_realization_minutes,
        equity_curve=tuple(curve),
        by_horizon=tuple(by_horizon),
        best_signal=best_signal,
        top_signals=top_signals,
        by_type=tuple(type_rows[:type_limit]),
        observations=tuple(chronological),
        bot_scenario=bot_scenario,
    )


def aggregate_observations_by_hour(
    observations: Sequence[SignalOutcomeObservation],
) -> list[tuple[int, int, float, float]]:
    """Group observations by MSK hour -> sorted list of (hour_msk, count, win_rate_pct, avg_return_pct)."""
    buckets: dict[int, list[float]] = {}
    for obs in observations:
        dt = obs.detected_at
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        hr = dt.astimezone(_MSK_TZ).hour
        buckets.setdefault(hr, []).append(obs.best_return_pct)
    out: list[tuple[int, int, float, float]] = []
    for hr in sorted(buckets):
        vals = buckets[hr]
        cnt = len(vals)
        pos = sum(1 for v in vals if v > 0)
        out.append((hr, cnt, (pos / cnt) * 100.0 if cnt else 0.0, sum(vals) / cnt if cnt else 0.0))
    return out


def aggregate_observations_by_weekday(
    observations: Sequence[SignalOutcomeObservation],
) -> list[tuple[int, int, float, float]]:
    """Group observations by MSK ISO weekday (1..7) -> sorted list of (isodow, count, win_rate_pct, avg_return_pct)."""
    buckets: dict[int, list[float]] = {}
    for obs in observations:
        dt = obs.detected_at
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        dow = dt.astimezone(_MSK_TZ).isoweekday()
        buckets.setdefault(dow, []).append(obs.best_return_pct)
    out: list[tuple[int, int, float, float]] = []
    for dow in sorted(buckets):
        vals = buckets[dow]
        cnt = len(vals)
        pos = sum(1 for v in vals if v > 0)
        out.append((dow, cnt, (pos / cnt) * 100.0 if cnt else 0.0, sum(vals) / cnt if cnt else 0.0))
    return out


def aggregate_observations_by_ticker(
    observations: Sequence[SignalOutcomeObservation],
    *,
    min_signals: int = 3,
    limit: int = 20,
) -> list[tuple[str, int, float, float, float]]:
    """Group observations by ticker -> top (ticker, count, win_rate_pct, avg_return_pct, best_return_pct)."""
    buckets: dict[str, list[float]] = {}
    for obs in observations:
        tkr = (obs.ticker or "").upper().strip()
        if not tkr:
            continue
        buckets.setdefault(tkr, []).append(obs.best_return_pct)
    floor = max(1, int(min_signals))
    rows: list[tuple[str, int, float, float, float]] = []
    for tkr, vals in buckets.items():
        cnt = len(vals)
        if cnt < floor:
            continue
        pos = sum(1 for v in vals if v > 0)
        wr = (pos / cnt) * 100.0
        avg_r = sum(vals) / cnt
        rows.append((tkr, cnt, wr, avg_r, max(vals)))
    rows.sort(key=lambda r: (r[2], r[3], r[1]), reverse=True)
    return rows[: max(1, int(limit))]


def aggregate_observations_by_type(
    observations: Sequence[SignalOutcomeObservation],
) -> list[tuple[str, int, int, float, float, float, str]]:
    """Group by Russian label -> sorted (label_ru, count, pos_count, win_rate_pct, avg_ret, best_ret, best_ticker)."""
    grouped: dict[str, list[SignalOutcomeObservation]] = {}
    for obs in observations:
        grouped.setdefault(display_signal_label(obs.signal_type), []).append(obs)
    rows: list[tuple[float, int, int, str, float, float, str]] = []
    for label, items in grouped.items():
        cnt = len(items)
        pos = sum(1 for x in items if x.best_return_pct > 0)
        tot = sum(x.best_return_pct for x in items)
        best_item = max(items, key=lambda x: x.best_return_pct)
        rows.append((tot, pos, cnt, label, (pos / cnt) * 100.0 if cnt else 0.0, best_item.best_return_pct, best_item.ticker))
    rows.sort(key=lambda r: (r[0], r[1], r[2]), reverse=True)
    return [
        (label, cnt, pos, wr, (tot / cnt) if cnt else 0.0, best_r, best_t)
        for tot, pos, cnt, label, wr, best_r, best_t in rows
    ]
