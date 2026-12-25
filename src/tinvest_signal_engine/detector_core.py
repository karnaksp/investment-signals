"""Скользящие окна, z-score и генерация ``TriggerSignal`` (см. ``models``)."""

from __future__ import annotations

import contextlib
import math
import os
from collections import defaultdict, deque
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from itertools import pairwise
from statistics import fmean
from typing import TYPE_CHECKING, Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from .domain.bond_convergence import (
    HISTORICAL_EVIDENCE,
    PAR_PRICE,
    BondConvergenceSnapshot,
    evaluate_bond_convergence,
)
from .domain.bond_convergence import (
    POLICY_VERSION as BOND_CONVERGENCE_POLICY_VERSION,
)
from .domain.detector_observations import (
    HISTORY_SAMPLING_POLICY_VERSION,
    DetectorObservation,
    deterministic_observation_id,
)
from .domain.indicators import (
    AbsorptionPinbarConfig,
    ActiveFiveMinuteBar,
    BearTrapLongConfig,
    BullTrapShortConfig,
    CrossMetalLeadLagConfig,
    FiveMinuteBar,
    FvgRetestConfig,
    ImpulseShelfConfig,
    InitialBalanceSweepConfig,
    OiSqueezeBreakoutConfig,
    PdhPdlSweepConfig,
    TrappedAggressorConfig,
    UsOpenJudasConfig,
    advance_five_minute_bar,
    align_bar_bucket,
    classify_futures_positioning,
    detect_absorption_pinbar,
    detect_bear_trap_long,
    detect_bull_trap_short,
    detect_confirmed_impulse,
    detect_cross_metal_lead_lag,
    detect_fvg_displacement_retest,
    detect_ib_sweep_fade,
    detect_impulse_shelf_continuation,
    detect_liquidity_vacuum,
    detect_oi_squeeze_breakout,
    detect_pdh_pdl_sweep,
    detect_trapped_aggressor_engulfing,
    detect_us_open_judas_swing,
    moscow_date_str,
)
from .domain.indicators.cross_venue_arbitrage import (
    FROZEN_REF_GUARD_SIGNAL_TYPES,
    build_cross_venue_ref_signature,
    collect_cross_venue_shadow_signals,
    is_cross_venue_local_ticker,
)
from .domain.indicators.microstructure import compute_confirmed_impulse_levels
from .domain.indicators.moex_relative_value import (
    ENERGY_FX_EXPORTER_PAIRS,
    GOLD_MINER_CATCHUP_PAIRS,
    detect_energy_fx_exporter_catchup,
    detect_gold_miner_catchup,
)
from .domain.indicators.moex_session_patterns import detect_evening_thin_dislocation
from .domain.indicators.moex_wave2_patterns import (
    detect_oi_short_squeeze_fade,
    detect_prev_day_open_reversion,
    detect_vwap_trend_pullback_short,
)
from .domain.indicators.wave2_patterns import is_us_session_linked_ticker
from .domain.market_regime import (
    MoexSessionPhase,
    classify_moex_session_phase,
)
from .domain.shadow_calibration import (
    ENERGY_FX_CATCHUP_CAL,
    EVENING_DISLOCATION_CAL,
    GOLD_MINER_CATCHUP_CAL,
    OI_SQUEEZE_FADE_CAL,
    PREV_DAY_OPEN_REV_CAL,
    VWAP_PULLBACK_SHORT_CAL,
    is_main_session_msk,
)
from .domain.signal_identity import deterministic_signal_id
from .models import NormalizedEvent, TriggerSignal
from .serialization import quotation_to_float, utc_now

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from .config import DetectorSettings

_MSK = ZoneInfo("Europe/Moscow")


@dataclass
class TradePoint:
    ts: datetime
    quantity: float
    notional: float


@dataclass
class SignedTradePoint:
    ts: datetime
    signed_quantity: float


@dataclass
class PricePoint:
    ts: datetime
    price: float


@dataclass
class OrderBookDepthSnapshot:
    ts: datetime
    bid_l3_qty: float
    ask_l3_qty: float
    mid: float
    best_bid: float
    best_ask: float


@dataclass
class InstrumentState:
    trade_points: deque[TradePoint] = field(default_factory=deque)
    signed_trade_points: deque[SignedTradePoint] = field(default_factory=deque)
    price_points: deque[PricePoint] = field(default_factory=deque)
    volume_history: deque[float] = field(default_factory=deque)
    trade_count_history: deque[float] = field(default_factory=deque)
    return_history: deque[float] = field(default_factory=deque)
    spread_history: deque[float] = field(default_factory=deque)
    imbalance_history: deque[float] = field(default_factory=deque)
    last_sample_at: dict[str, datetime] = field(default_factory=dict)
    last_alert_at: dict[str, datetime] = field(default_factory=dict)
    last_active_at: dict[str, datetime] = field(default_factory=dict)
    last_trading_status: str | None = None
    last_orderbook_imbalance_ratio: float | None = None
    orderbook_depth_snapshots: deque[OrderBookDepthSnapshot] = field(
        default_factory=lambda: deque(maxlen=96)
    )
    microburst_ticks: deque[tuple[datetime, float]] = field(
        default_factory=lambda: deque(maxlen=512)
    )
    obi_delta_history: deque[float] = field(default_factory=deque)
    last_sampled_obi: float | None = None
    open_interest_history: deque[float] = field(default_factory=deque)
    last_open_interest: float | None = None
    candle_range_history: deque[float] = field(default_factory=deque)
    last_limit_order_available: bool | None = None
    last_market_order_available: bool | None = None
    five_minute_bars: deque[FiveMinuteBar] = field(
        default_factory=lambda: deque(maxlen=320)
    )
    active_five_minute_bar: ActiveFiveMinuteBar | None = None
    latest_stream_open_interest: float | None = None
    prev_session_date_msk: str | None = None
    prev_session_high: float | None = None
    prev_session_low: float | None = None
    cur_session_date_msk: str | None = None
    cur_session_high: float | None = None
    cur_session_low: float | None = None
    cur_session_open: float | None = None
    cur_session_close: float | None = None
    prev_session_close: float | None = None
    prev_session_return_bps: float | None = None
    main_vwap_notional: float = 0.0
    main_vwap_volume: float = 0.0


class SignalDetector:
    """Обновляет состояние по инструменту и возвращает список новых сигналов."""

    def __init__(
        self,
        settings: DetectorSettings,
        per_instrument: dict[str, DetectorSettings] | None = None,
        *,
        lead_lag_pairs: tuple[tuple[str, str], ...] = (),
        expectation_catalog_version: str | None = None,
        detector_config_version: str | None = None,
        delivery_config_version: str | None = None,
        cost_model_version: str | None = None,
        cross_venue_context_provider: Callable[..., Any] | None = None,
    ):
        self._default_settings = settings
        self._per_instrument = per_instrument or {}
        self._states: dict[str, InstrumentState] = defaultdict(InstrumentState)
        self._lead_lag_pairs = lead_lag_pairs
        self._expectation_catalog_version = expectation_catalog_version
        self._detector_config_version = detector_config_version
        self._delivery_config_version = delivery_config_version
        self._cost_model_version = cost_model_version
        self._cross_venue_provider = cross_venue_context_provider
        self._cross_venue_provider_initialized = cross_venue_context_provider is not None
        self._mid_track: dict[str, deque[tuple[datetime, float]]] = defaultdict(
            lambda: deque(maxlen=4000)
        )
        # Последние unary-снимки по instrument_id (не сериализуем в Redis).
        self._unary_context: dict[str, dict[str, Any]] = {}
        self._last_cross_venue_ref: dict[tuple[str, str], tuple[str, str, float]] = {}
        self._pending_observations: list[DetectorObservation] = []

    @property
    def instrument_states(self) -> dict[str, InstrumentState]:
        return self._states

    @property
    def mid_track(self) -> dict[str, deque[tuple[datetime, float]]]:
        return self._mid_track

    def _settings_for(self, instrument_id: str) -> DetectorSettings:
        return self._per_instrument.get(instrument_id, self._default_settings)

    def process(
        self,
        event: NormalizedEvent,
        *,
        emit_signals: bool = True,
    ) -> list[TriggerSignal]:
        self._pending_observations = []
        cfg = self._settings_for(event.instrument_id)
        state = self._states[event.instrument_id]
        alert_state_before = (
            {
                instrument_id: dict(instrument_state.last_alert_at)
                for instrument_id, instrument_state in self._states.items()
            }
            if not emit_signals
            else None
        )
        if event.event_type == "trade":
            signals = self._process_trade_event(event, state, cfg)
        elif event.event_type == "last_price":
            signals = self._process_last_price_event(event, state, cfg)
        elif event.event_type == "orderbook":
            signals = self._process_orderbook_event(event, state, cfg)
        elif event.event_type == "trading_status":
            signals = self._process_trading_status_event(event, state, cfg)
        elif event.event_type == "open_interest":
            signals = self._process_open_interest_event(event, state, cfg)
        elif event.event_type == "candle":
            signals = self._process_candle_event(event, state, cfg)
        elif event.event_type in {"market_values", "tech_analysis"}:
            signals = self._process_unary_snapshot_event(event)
        elif event.event_type == "bond_convergence_observation":
            signals = self._process_bond_convergence_event(event)
        else:
            signals = []
        signals = list(signals)
        signals.extend(self._maybe_lead_lag(event, cfg))
        if not emit_signals:
            for instrument_id, instrument_state in self._states.items():
                instrument_state.last_alert_at.clear()
                instrument_state.last_alert_at.update(
                    (alert_state_before or {}).get(instrument_id, {})
                )
            self._pending_observations = []
            return []
        return [self._attach_provenance(signal, event) for signal in signals]

    def drain_observations(self) -> tuple[DetectorObservation, ...]:
        """Return observations from the latest event exactly once."""
        observations = tuple(self._pending_observations)
        self._pending_observations = []
        return observations

    def _attach_provenance(
        self,
        signal: TriggerSignal,
        event: NormalizedEvent,
    ) -> TriggerSignal:
        payload = dict(signal.payload)
        if "window_notional" not in payload:
            cfg = self._settings_for(signal.instrument_id)
            state = self._states.get(signal.instrument_id)
            cutoff = event.source_time - timedelta(seconds=cfg.trade_window_seconds)
            payload["window_notional"] = sum(
                point.notional
                for point in (() if state is None else state.trade_points)
                if cutoff <= point.ts <= event.source_time
            )
            payload["window_notional_currency"] = "price_units"
            payload["window_notional_window_seconds"] = cfg.trade_window_seconds
            payload["window_notional_source"] = "rolling_trade_window"
        return replace(
            signal,
            payload=payload,
            signal_id=deterministic_signal_id(event.event_id, signal.signal_type),
            source_event_id=event.event_id,
            source_event_at=event.source_time,
            signal_schema_version="1.0.0",
            expectation_catalog_version=self._expectation_catalog_version,
            detector_config_version=self._detector_config_version,
            delivery_config_version=self._delivery_config_version,
            cost_model_version=self._cost_model_version,
            provenance_status=(
                "complete"
                if all(
                    (
                        self._expectation_catalog_version,
                        self._detector_config_version,
                        self._delivery_config_version,
                        self._cost_model_version,
                    )
                )
                else "legacy"
            ),
        )

    @staticmethod
    def _truncate_unary_payload(payload: dict[str, Any]) -> dict[str, Any]:
        """Ограничивает размер unary-payload для Postgres/Kafka."""
        p = deepcopy(payload)
        resp = p.get("response")
        if isinstance(resp, dict):
            ind = resp.get("technical_indicators")
            if isinstance(ind, list) and len(ind) > 80:
                resp = {**resp, "technical_indicators": ind[:80], "_truncated": True}
                p["response"] = resp
        vals = p.get("values")
        if isinstance(vals, list) and len(vals) > 40:
            p["values"] = vals[:40]
            p["_values_truncated"] = True
        return p

    def _process_unary_snapshot_event(
        self, event: NormalizedEvent
    ) -> list[TriggerSignal]:
        slot = self._unary_context.setdefault(event.instrument_id, {})
        slot[event.event_type] = {
            "event_id": event.event_id,
            "source_time": event.source_time.isoformat(),
            "received_at": event.received_at.isoformat(),
            "payload": self._truncate_unary_payload(dict(event.payload)),
        }
        return []

    @staticmethod
    def _process_bond_convergence_event(
        event: NormalizedEvent,
    ) -> list[TriggerSignal]:
        payload = event.payload
        try:
            snapshot = BondConvergenceSnapshot(
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                figi=event.figi,
                uid=event.uid,
                lot=event.lot,
                source_time=event.source_time,
                maturity_date=date.fromisoformat(str(payload["maturity_date"])),
                clean_price=Decimal(str(payload["clean_price"])),
                sessions_to_maturity=int(payload["sessions_to_maturity"]),
                currency=str(payload["currency"]),
                country_of_risk=str(payload["country_of_risk"]),
                risk_level=str(payload["risk_level"]),
                amortization=bool(payload["amortization"]),
                subordinated=bool(payload["subordinated"]),
                perpetual=bool(payload["perpetual"]),
                api_trade_available=bool(payload["api_trade_available"]),
                buy_available=bool(payload["buy_available"]),
                sell_available=bool(payload["sell_available"]),
            )
        except (KeyError, TypeError, ValueError, InvalidOperation):
            return []
        decision = evaluate_bond_convergence(snapshot)
        if not decision.eligible or decision.direction is None:
            return []

        evidence = HISTORICAL_EVIDENCE
        direction_ru = "рост" if decision.direction == "up" else "снижение"
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type=event.event_type,
                signal_type="bond_maturity_convergence",
                severity=2,
                metric_value=float(decision.expected_net_distance_bps),
                baseline_value=float(evidence.mean_net_return_bps),
                z_score=0.0,
                window_seconds=0,
                summary=(
                    f"Ожидается {direction_ru} чистой цены {event.ticker} "
                    f"к номиналу {PAR_PRICE}% к погашению."
                ),
                payload={
                    **payload,
                    "price_direction": decision.direction,
                    "direction_sign": decision.direction_sign,
                    "target_clean_price": float(PAR_PRICE),
                    "gross_distance_bps": float(decision.gross_distance_bps),
                    "expected_net_distance_bps": float(
                        decision.expected_net_distance_bps
                    ),
                    "bond_convergence_policy_version": (
                        BOND_CONVERGENCE_POLICY_VERSION
                    ),
                    "historical_evidence_version": evidence.version,
                    "historical_eligible_observations": (
                        evidence.eligible_observations
                    ),
                    "historical_successful_observations": (
                        evidence.successful_observations
                    ),
                    "historical_distinct_maturities": evidence.distinct_maturities,
                    "historical_success_rate": float(evidence.success_rate),
                    "historical_wilson_lower_bound": float(evidence.wilson_lower_bound),
                    "historical_mean_net_return_bps": float(
                        evidence.mean_net_return_bps
                    ),
                    "assumed_round_trip_cost_bps": float(
                        evidence.assumed_round_trip_cost_bps
                    ),
                    "outcome_schedule": "maturity_only",
                    "quality_score": 94,
                },
            )
        ]

    def enrich_signals_with_unary(
        self, signals: list[TriggerSignal]
    ) -> list[TriggerSignal]:
        """Добавляет ``unary_context`` в payload сигналов (если включено в настройках)."""
        out: list[TriggerSignal] = []
        for s in signals:
            cfg = self._settings_for(s.instrument_id)
            if not cfg.attach_unary_context_to_signals:
                out.append(s)
                continue
            ctx = self._unary_context.get(s.instrument_id)
            if not ctx:
                out.append(s)
                continue
            out.append(replace(s, payload={**s.payload, "unary_context": dict(ctx)}))
        return out

    def export_alert_state(self) -> dict[str, dict[str, str]]:
        """Сериализует ``last_alert_at`` по инструментам (ISO 8601) для Redis/файла."""
        out: dict[str, dict[str, str]] = {}
        for iid, st in self._states.items():
            if st.last_alert_at:
                out[iid] = {k: v.isoformat() for k, v in st.last_alert_at.items()}
        return out

    def hydrate_alert_state(self, data: dict[str, dict[str, str]]) -> None:
        """Восстанавливает cooldown из :meth:`export_alert_state`; берёт более позднее время."""
        for iid, type_map in data.items():
            state = self._states[iid]
            for sig_type, iso in type_map.items():
                try:
                    dt = datetime.fromisoformat(iso)
                except (ValueError, TypeError):
                    continue
                prev = state.last_alert_at.get(sig_type)
                if prev is None or dt > prev:
                    state.last_alert_at[sig_type] = dt

    def _process_trade_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        quantity = float(event.payload.get("quantity", 0.0))
        price = quotation_to_float(event.payload.get("price"))
        signals: list[TriggerSignal] = []
        if price is None or quantity <= 0:
            return signals

        lot = max(1, int(event.lot or 0))
        trade_notional = price * quantity * lot
        state.trade_points.append(
            TradePoint(
                ts=event.source_time,
                quantity=quantity,
                notional=trade_notional,
            )
        )
        signed_qty = _signed_quantity_from_trade_payload(
            event.payload,
            quantity=quantity,
        )
        if signed_qty != 0:
            state.signed_trade_points.append(
                SignedTradePoint(
                    ts=event.source_time,
                    signed_quantity=signed_qty,
                )
            )
        state.price_points.append(PricePoint(ts=event.source_time, price=price))
        self._prune_trade_points(state, event.source_time, cfg)
        self._prune_price_points(state, event.source_time, cfg)
        self._push_mid(event.instrument_id, event.source_time, price, cfg)

        if (
            self._any_five_minute_pattern_enabled(cfg)
            or event.class_code.strip().upper() in cfg.bull_trap_allowed_classes
        ):
            state.active_five_minute_bar, closed_bar = advance_five_minute_bar(
                state.active_five_minute_bar,
                ts=event.source_time,
                price=price,
                quantity=quantity,
                notional=trade_notional,
                signed_qty=signed_qty,
                bar_seconds=cfg.bull_trap_bar_seconds,
                current_open_interest=state.latest_stream_open_interest,
            )
            if closed_bar is not None:
                self._record_closed_five_minute_bar(state, closed_bar)
                signals.extend(
                    self._evaluate_five_minute_patterns(
                        event, state, cfg, source_event_type="trade"
                    )
                )

        if signed_qty != 0:
            signals.extend(
                self._maybe_emit_trade_burst(event, state, cfg, signed_qty=signed_qty)
            )

        signals.extend(self._sample_trade_windows(event, state, cfg))
        signals.extend(self._sample_price_move(event, state, cfg, current_price=price))
        return signals

    def _process_last_price_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        price = quotation_to_float(event.payload.get("price"))
        if price is None or price <= 0:
            return []
        state.price_points.append(PricePoint(ts=event.source_time, price=price))
        self._prune_price_points(state, event.source_time, cfg)
        self._push_mid(event.instrument_id, event.source_time, price, cfg)
        return self._sample_price_move(event, state, cfg, current_price=price)

    def _process_orderbook_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        bids = event.payload.get("bids") or []
        asks = event.payload.get("asks") or []
        if not bids or not asks:
            return []

        best_bid = quotation_to_float((bids[0] or {}).get("price"))
        best_ask = quotation_to_float((asks[0] or {}).get("price"))
        if best_bid is None or best_ask is None or best_bid <= 0 or best_ask <= 0:
            return []

        depth = max(1, min(20, cfg.order_book_depth_levels))
        top_bids_qty = _sum_orderbook_depth(bids, depth)
        top_asks_qty = _sum_orderbook_depth(asks, depth)
        total_qty = top_bids_qty + top_asks_qty
        if total_qty <= 0:
            return []

        mid = (best_bid + best_ask) / 2.0
        self._push_mid(event.instrument_id, event.source_time, mid, cfg)
        liquidity_reference = self._liquidity_reference(
            state,
            event.source_time,
            cfg,
        )
        self._record_orderbook_snapshot(
            state,
            OrderBookDepthSnapshot(
                ts=event.source_time,
                bid_l3_qty=top_bids_qty,
                ask_l3_qty=top_asks_qty,
                mid=mid,
                best_bid=best_bid,
                best_ask=best_ask,
            ),
            cfg,
        )
        signals: list[TriggerSignal] = list(
            self._maybe_emit_orderbook_spoofing(event, state, cfg)
        )

        if cfg.signal_orderbook_inconsistent and (
            event.payload.get("is_consistent") is False
        ):
            signals.extend(
                self._emit_orderbook_inconsistent(event, state, cfg, mid=mid)
            )

        if cfg.limit_band_warning_bps > 0:
            signals.extend(
                self._maybe_emit_price_near_limit_band(event, state, cfg, mid=mid)
            )

        if not self._should_sample(state, "orderbook", event.source_time, cfg):
            return signals

        spread_bps = ((best_ask - best_bid) / mid) * 10_000
        spread_baseline, spread_z_score = (
            _z_score(state.spread_history, spread_bps)
            if state.spread_history
            else (0.0, 0.0)
        )
        imbalance_abs = abs((top_bids_qty - top_asks_qty) / total_qty)
        imbalance_ratio = top_bids_qty / total_qty
        volatility_context = self._baseline_volatility_context(event, cfg)

        signals.extend(
            self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="spread_widening",
                source_event_type="orderbook",
                history=state.spread_history,
                threshold=cfg.spread_zscore_threshold,
                value=spread_bps,
                baseline_label="spread",
                window_seconds=cfg.orderbook_window_seconds,
                summary_template=(
                    "{ticker} spread widened to {metric:.2f} bps "
                    "vs baseline {baseline:.2f} (z={z_score:.2f})."
                ),
                payload_extra={
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "mid": mid,
                    "spread_price": best_ask - best_bid,
                    "spread_bps": spread_bps,
                    "depth_levels": depth,
                    "top_bid_qty": top_bids_qty,
                    "top_ask_qty": top_asks_qty,
                    **volatility_context,
                },
            )
        )

        signals.extend(
            self._maybe_emit_liquidity_vacuum(
                event=event,
                state=state,
                cfg=cfg,
                reference=liquidity_reference,
                current_bid_qty=top_bids_qty,
                current_ask_qty=top_asks_qty,
                best_bid=best_bid,
                best_ask=best_ask,
                mid=mid,
                spread_bps=spread_bps,
                spread_baseline=spread_baseline,
                spread_z_score=spread_z_score,
                volatility_context=volatility_context,
            )
        )

        signals.extend(
            self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="orderbook_imbalance",
                source_event_type="orderbook",
                history=state.imbalance_history,
                threshold=cfg.imbalance_zscore_threshold,
                value=imbalance_abs,
                baseline_label="imbalance",
                window_seconds=cfg.orderbook_window_seconds,
                summary_template=(
                    "{ticker} order book imbalance reached {metric:.2f} "
                    "vs baseline {baseline:.2f} (z={z_score:.2f})."
                ),
                payload_extra={
                    "imbalance_abs": imbalance_abs,
                    "imbalance_ratio": imbalance_ratio,
                    "dominant_side": ("bid" if top_bids_qty >= top_asks_qty else "ask"),
                    "depth_levels": depth,
                    "top_bid_qty": top_bids_qty,
                    "top_ask_qty": top_asks_qty,
                    "total_book_qty": total_qty,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "mid": mid,
                    **volatility_context,
                },
                absolute_gate_passed=(
                    imbalance_abs >= cfg.imbalance_absolute_threshold
                ),
            )
        )

        state.spread_history.append(spread_bps)
        state.imbalance_history.append(imbalance_abs)
        state.last_orderbook_imbalance_ratio = imbalance_ratio

        if cfg.obi_dynamics_enabled:
            obi = (top_bids_qty - top_asks_qty) / total_qty
            if state.last_sampled_obi is not None:
                delta_obi = obi - state.last_sampled_obi
                tmpl = (
                    "{ticker} L" + str(depth) + " OBI jump |Δ|={metric:.3f} "
                    "vs baseline {baseline:.3f} (z={z_score:.2f})."
                )
                signals.extend(
                    self._maybe_emit_from_history(
                        event=event,
                        state=state,
                        cfg=cfg,
                        signal_type="obi_dynamics",
                        source_event_type="orderbook",
                        history=state.obi_delta_history,
                        threshold=cfg.obi_delta_zscore_threshold,
                        value=abs(delta_obi),
                        baseline_label="obi delta",
                        window_seconds=cfg.orderbook_window_seconds,
                        summary_template=tmpl,
                        payload_extra={
                            "obi": obi,
                            "previous_obi": state.last_sampled_obi,
                            "delta_obi": delta_obi,
                            "abs_delta_obi": abs(delta_obi),
                            "depth_levels": depth,
                            "top_bid_qty": top_bids_qty,
                            "top_ask_qty": top_asks_qty,
                            **volatility_context,
                        },
                        absolute_gate_passed=(
                            abs(delta_obi) >= cfg.obi_delta_absolute_threshold
                        ),
                    )
                )
                state.obi_delta_history.append(abs(delta_obi))
            state.last_sampled_obi = obi

        state.last_sample_at["orderbook"] = event.source_time
        self._trim_histories(state, cfg)
        signals.extend(self._evaluate_combo(event, state, cfg))
        return signals

    def _process_trading_status_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        status = str(event.payload.get("trading_status", "")).strip()
        if not status:
            return []
        signals: list[TriggerSignal] = []
        if cfg.track_market_access_flags:
            signals.extend(self._maybe_emit_market_access_change(event, state, cfg))

        previous_status = state.last_trading_status
        state.last_trading_status = status
        if previous_status is None or previous_status == status:
            return signals
        if not self._is_alert_ready(
            state, "trading_status_changed", event.source_time, cfg
        ):
            return signals
        state.last_alert_at["trading_status_changed"] = event.source_time
        signals.append(
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="trading_status",
                signal_type="trading_status_changed",
                severity=2,
                metric_value=1.0,
                baseline_value=0.0,
                z_score=0.0,
                window_seconds=0,
                summary=(
                    f"{event.ticker} trading status changed "
                    f"from {previous_status} to {status}."
                ),
                payload={
                    "previous_status": previous_status,
                    "current_status": status,
                    "event_payload": event.payload,
                },
            )
        )
        return signals

    def _sample_trade_windows(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        if not self._should_sample(state, "trade_window", event.source_time, cfg):
            return []
        total_qty = sum(point.quantity for point in state.trade_points)
        total_notional = sum(point.notional for point in state.trade_points)
        trade_count = float(len(state.trade_points))
        lot = max(1, int(event.lot or 0))
        current_price = quotation_to_float(event.payload.get("price"))
        volatility_context = self._baseline_volatility_context(event, cfg)
        signals: list[TriggerSignal] = []

        signed_delta_qty = sum(
            point.signed_quantity for point in state.signed_trade_points
        )
        oldest_price = (
            state.price_points[0].price
            if state.price_points
            else current_price
        )
        price_change_bps = (
            ((current_price - oldest_price) / oldest_price) * 10000.0
            if current_price is not None and oldest_price is not None and oldest_price > 0
            else None
        )
        delta_ratio = (signed_delta_qty / total_qty) if total_qty > 0 else 0.0

        trade_extra: dict[str, Any] = {
            "window_lots": total_qty,
            "window_units": total_qty * lot,
            "window_notional": total_notional,
            "window_notional_currency": "price_units",
            "last_price": current_price,
            "lot": lot,
            "signed_delta_qty": signed_delta_qty,
            "delta_ratio": round(delta_ratio, 4),
            "orderbook_imbalance_ratio": state.last_orderbook_imbalance_ratio,
            **volatility_context,
        }
        if price_change_bps is not None:
            trade_extra["price_change_bps"] = round(price_change_bps, 2)
            trade_extra["price_change_pct"] = round(price_change_bps / 100.0, 4)

        signals.extend(
            self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="volume_spike",
                source_event_type="trade",
                history=state.volume_history,
                threshold=cfg.volume_zscore_threshold,
                value=total_qty,
                baseline_label="rolling volume",
                window_seconds=cfg.trade_window_seconds,
                summary_template=(
                    "{ticker} rolling volume hit {metric:.2f} lots "
                    "vs baseline {baseline:.2f} (z={z_score:.2f})."
                ),
                payload_extra=trade_extra,
            )
        )

        signals.extend(
            self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="trade_rate_spike",
                source_event_type="trade",
                history=state.trade_count_history,
                threshold=cfg.trade_count_zscore_threshold,
                value=trade_count,
                baseline_label="trade count",
                window_seconds=cfg.trade_window_seconds,
                summary_template=(
                    "{ticker} trade count reached {metric:.2f} "
                    "vs baseline {baseline:.2f} (z={z_score:.2f})."
                ),
                payload_extra={
                    "trade_count": trade_count,
                    "avg_trade_notional": (
                        total_notional / trade_count if trade_count > 0 else None
                    ),
                    **trade_extra,
                },
            )
        )

        state.volume_history.append(total_qty)
        state.trade_count_history.append(trade_count)
        state.last_sample_at["trade_window"] = event.source_time
        self._trim_histories(state, cfg)
        signals.extend(self._evaluate_combo(event, state, cfg))
        return signals

    def _sample_price_move(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        current_price: float,
    ) -> list[TriggerSignal]:
        if not self._should_sample(state, "price_window", event.source_time, cfg):
            return []
        if len(state.price_points) < 2:
            return []

        oldest_price = state.price_points[0].price
        if oldest_price <= 0:
            return []
        signed_move_bps = ((current_price - oldest_price) / oldest_price) * 10_000
        move_bps = abs(signed_move_bps)
        absolute_gate_passed = (
            cfg.price_move_absolute_threshold_bps <= 0
            or move_bps >= cfg.price_move_absolute_threshold_bps
        )
        volatility_context = self._baseline_volatility_context(event, cfg)
        price_baseline, price_z_score = (
            _z_score(state.return_history, move_bps)
            if state.return_history
            else (0.0, 0.0)
        )
        signals = self._maybe_emit_from_history(
            event=event,
            state=state,
            cfg=cfg,
            signal_type="price_jump",
            source_event_type=event.event_type,
            history=state.return_history,
            threshold=cfg.price_return_zscore_threshold,
            value=move_bps,
            baseline_label="price move",
            window_seconds=cfg.price_window_seconds,
            summary_template=(
                "{ticker} moved {metric:.2f} bps in {window}s "
                "vs baseline {baseline:.2f} (z={z_score:.2f})."
            ),
            payload_extra={
                "start_price": oldest_price,
                "current_price": current_price,
                "price_change": current_price - oldest_price,
                "price_change_bps": signed_move_bps,
                "price_change_pct": signed_move_bps / 100.0,
                "abs_price_change_bps": move_bps,
                "price_direction": "up" if signed_move_bps > 0 else "down",
                **volatility_context,
            },
            absolute_gate_passed=absolute_gate_passed,
        )

        if (
            cfg.confirmed_impulse_enabled
            and state.last_active_at.get("price_jump") == event.source_time
        ):
            freshness_cutoff = event.source_time - timedelta(
                seconds=cfg.confirmed_impulse_freshness_seconds
            )

            def is_fresh(signal_type: str) -> bool:
                observed = state.last_active_at.get(signal_type)
                return observed is not None and observed >= freshness_cutoff

            signed_delta_qty = sum(
                point.signed_quantity for point in state.signed_trade_points
            )
            impulse = detect_confirmed_impulse(
                signed_move_bps=signed_move_bps,
                signed_delta_qty=signed_delta_qty,
                volume_active=is_fresh("volume_spike"),
                trade_rate_active=is_fresh("trade_rate_spike"),
                orderbook_imbalance_ratio=state.last_orderbook_imbalance_ratio,
                min_move_bps=cfg.confirmed_impulse_min_move_bps,
                min_abs_delta_qty=cfg.confirmed_impulse_min_abs_delta_qty,
            )
            if impulse is not None:
                signal_type = f"confirmed_impulse_{impulse.direction}"
                state.last_active_at[signal_type] = event.source_time
                if self._is_alert_ready(state, signal_type, event.source_time, cfg):
                    state.last_alert_at[signal_type] = event.source_time
                    raw_atr = volatility_context.get("atr_bps") or price_baseline
                    atr_bps = float(raw_atr) if isinstance(raw_atr, (int, float)) and raw_atr > 0 else None
                    imp_levels = compute_confirmed_impulse_levels(
                        entry_price=float(current_price),
                        direction=impulse.direction,
                        atr_bps=atr_bps,
                    )
                    level_fields: dict[str, Any] = (
                        {"target_price": imp_levels[0], "invalidation_price": imp_levels[1]}
                        if imp_levels is not None
                        else {}
                    )
                    signals.append(
                        TriggerSignal(
                            signal_id=str(uuid4()),
                            detected_at=utc_now(),
                            instrument_id=event.instrument_id,
                            ticker=event.ticker,
                            class_code=event.class_code,
                            alias=event.alias,
                            source_event_type=event.event_type,
                            signal_type=signal_type,
                            severity=3 if impulse.score >= 6 else 2,
                            metric_value=float(impulse.score),
                            baseline_value=5.0,
                            z_score=price_z_score,
                            window_seconds=cfg.price_window_seconds,
                            summary=(
                                f"{event.ticker} confirmed {impulse.direction} impulse: "
                                f"{signed_move_bps:.2f} bps, delta "
                                f"{signed_delta_qty:.2f}, score "
                                f"{impulse.score}/{impulse.max_score}."
                            ),
                            payload={
                                "direction": impulse.direction,
                                "score": impulse.score,
                                "max_score": impulse.max_score,
                                "activity_sources": list(impulse.activity_sources),
                                "orderbook_confirmed": impulse.orderbook_confirmed,
                                "orderbook_imbalance_ratio": state.last_orderbook_imbalance_ratio,
                                "signed_delta_qty": signed_delta_qty,
                                "start_price": oldest_price,
                                "current_price": current_price,
                                "price_change_bps": signed_move_bps,
                                "abs_price_change_bps": move_bps,
                                "price_baseline_bps": price_baseline,
                                **volatility_context,
                                **level_fields,
                            },
                        )
                    )

        state.return_history.append(move_bps)
        state.last_sample_at["price_window"] = event.source_time
        self._trim_histories(state, cfg)
        return signals

    def _evaluate_combo(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        if not cfg.combo_enabled:
            return []
        if not self._should_sample(state, "combo", event.source_time, cfg):
            return []
        state.last_sample_at["combo"] = event.source_time

        freshness_cutoff = event.source_time - timedelta(
            seconds=cfg.combo_freshness_seconds
        )

        def is_fresh(signal_type: str) -> bool:
            ts = state.last_active_at.get(signal_type)
            return ts is not None and ts >= freshness_cutoff

        spread_active = is_fresh("spread_widening")
        tick_rate_active = is_fresh("trade_rate_spike")
        imbalance_active = is_fresh("orderbook_imbalance")
        imbalance_ratio = state.last_orderbook_imbalance_ratio
        imbalance_display = (
            f"{imbalance_ratio:.2f}" if imbalance_ratio is not None else "n/a"
        )
        signed_delta_qty = sum(
            point.signed_quantity for point in state.signed_trade_points
        )

        long_score = 0
        short_score = 0
        if spread_active:
            long_score += cfg.combo_spread_points
            short_score += cfg.combo_spread_points
        if tick_rate_active:
            long_score += cfg.combo_tick_rate_points
            short_score += cfg.combo_tick_rate_points
        if (
            imbalance_active
            and imbalance_ratio is not None
            and imbalance_ratio >= cfg.combo_imbalance_long_threshold
        ):
            long_score += cfg.combo_imbalance_points
        if (
            imbalance_active
            and imbalance_ratio is not None
            and imbalance_ratio <= cfg.combo_imbalance_short_threshold
        ):
            short_score += cfg.combo_imbalance_points
        if signed_delta_qty >= cfg.combo_delta_min_abs_qty:
            long_score += cfg.combo_delta_points
        if signed_delta_qty <= -cfg.combo_delta_min_abs_qty:
            short_score += cfg.combo_delta_points

        imb_long_zone = (
            imbalance_active
            and imbalance_ratio is not None
            and imbalance_ratio >= cfg.combo_imbalance_long_threshold
        )
        imb_short_zone = (
            imbalance_active
            and imbalance_ratio is not None
            and imbalance_ratio <= cfg.combo_imbalance_short_threshold
        )
        delta_long_ok = signed_delta_qty >= cfg.combo_delta_min_abs_qty
        delta_short_ok = signed_delta_qty <= -cfg.combo_delta_min_abs_qty
        combo_detail = {
            "freshness_seconds": cfg.combo_freshness_seconds,
            "flags": {
                "spread_active": spread_active,
                "tick_rate_active": tick_rate_active,
                "imbalance_active": imbalance_active,
                "imbalance_long_zone": imb_long_zone,
                "imbalance_short_zone": imb_short_zone,
                "delta_long": delta_long_ok,
                "delta_short": delta_short_ok,
            },
            "points_awarded": {
                "spread": cfg.combo_spread_points if spread_active else 0,
                "tick_rate": cfg.combo_tick_rate_points if tick_rate_active else 0,
                "imbalance_long": cfg.combo_imbalance_points if imb_long_zone else 0,
                "imbalance_short": cfg.combo_imbalance_points if imb_short_zone else 0,
                "delta_long": cfg.combo_delta_points if delta_long_ok else 0,
                "delta_short": cfg.combo_delta_points if delta_short_ok else 0,
            },
            "scores": {"long": long_score, "short": short_score},
            "thresholds": {
                "min_score": cfg.combo_min_score,
                "imbalance_long_ge": cfg.combo_imbalance_long_threshold,
                "imbalance_short_le": cfg.combo_imbalance_short_threshold,
                "delta_min_abs_qty": cfg.combo_delta_min_abs_qty,
            },
            "imbalance_ratio": imbalance_ratio,
            "signed_delta_qty": signed_delta_qty,
        }

        signals: list[TriggerSignal] = []
        if long_score >= cfg.combo_min_score and self._is_alert_ready_for(
            state=state,
            signal_type="microstructure_combo_long",
            now=event.source_time,
            cooldown_seconds=cfg.combo_alert_cooldown_seconds,
        ):
            state.last_alert_at["microstructure_combo_long"] = event.source_time
            signals.append(
                TriggerSignal(
                    signal_id=str(uuid4()),
                    detected_at=utc_now(),
                    instrument_id=event.instrument_id,
                    ticker=event.ticker,
                    class_code=event.class_code,
                    alias=event.alias,
                    source_event_type=event.event_type,
                    signal_type="microstructure_combo_long",
                    severity=3 if long_score >= cfg.combo_min_score + 2 else 2,
                    metric_value=float(long_score),
                    baseline_value=float(cfg.combo_min_score),
                    z_score=0.0,
                    window_seconds=cfg.combo_freshness_seconds,
                    summary=(
                        f"{event.ticker} combo-long score={long_score} "
                        f"(spread={spread_active}, imbalance={imbalance_display} "
                        f"tick_rate={tick_rate_active}, delta={signed_delta_qty:.2f})."
                    ),
                    payload={
                        "score": long_score,
                        "min_score": cfg.combo_min_score,
                        "spread_active": spread_active,
                        "tick_rate_active": tick_rate_active,
                        "imbalance_ratio": imbalance_ratio,
                        "signed_delta_qty": signed_delta_qty,
                        "combo_detail": combo_detail,
                        **self._baseline_volatility_context(event, cfg),
                    },
                )
            )
        if short_score >= cfg.combo_min_score and self._is_alert_ready_for(
            state=state,
            signal_type="microstructure_combo_short",
            now=event.source_time,
            cooldown_seconds=cfg.combo_alert_cooldown_seconds,
        ):
            state.last_alert_at["microstructure_combo_short"] = event.source_time
            signals.append(
                TriggerSignal(
                    signal_id=str(uuid4()),
                    detected_at=utc_now(),
                    instrument_id=event.instrument_id,
                    ticker=event.ticker,
                    class_code=event.class_code,
                    alias=event.alias,
                    source_event_type=event.event_type,
                    signal_type="microstructure_combo_short",
                    severity=3 if short_score >= cfg.combo_min_score + 2 else 2,
                    metric_value=float(short_score),
                    baseline_value=float(cfg.combo_min_score),
                    z_score=0.0,
                    window_seconds=cfg.combo_freshness_seconds,
                    summary=(
                        f"{event.ticker} combo-short score={short_score} "
                        f"(spread={spread_active}, imbalance={imbalance_display} "
                        f"tick_rate={tick_rate_active}, delta={signed_delta_qty:.2f})."
                    ),
                    payload={
                        "score": short_score,
                        "min_score": cfg.combo_min_score,
                        "spread_active": spread_active,
                        "tick_rate_active": tick_rate_active,
                        "imbalance_ratio": imbalance_ratio,
                        "signed_delta_qty": signed_delta_qty,
                        "combo_detail": combo_detail,
                        **self._baseline_volatility_context(event, cfg),
                    },
                )
            )
        return signals

    def _record_orderbook_snapshot(
        self,
        state: InstrumentState,
        snapshot: OrderBookDepthSnapshot,
        cfg: DetectorSettings,
    ) -> None:
        dq = state.orderbook_depth_snapshots
        cutoff = snapshot.ts - timedelta(
            seconds=max(
                cfg.spoofing_lookback_seconds,
                cfg.liquidity_vacuum_lookback_seconds,
            )
        )
        while dq and dq[0].ts < cutoff:
            dq.popleft()
        dq.append(snapshot)

    @staticmethod
    def _liquidity_reference(
        state: InstrumentState,
        now: datetime,
        cfg: DetectorSettings,
    ) -> tuple[float, float] | None:
        if not cfg.liquidity_vacuum_enabled:
            return None
        cutoff = now - timedelta(seconds=cfg.liquidity_vacuum_lookback_seconds)
        snapshots = [
            snap for snap in state.orderbook_depth_snapshots if snap.ts >= cutoff
        ]
        if len(snapshots) < 2:
            return None
        return (
            fmean(snap.bid_l3_qty for snap in snapshots),
            fmean(snap.ask_l3_qty for snap in snapshots),
        )

    def _maybe_emit_liquidity_vacuum(
        self,
        *,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        reference: tuple[float, float] | None,
        current_bid_qty: float,
        current_ask_qty: float,
        best_bid: float,
        best_ask: float,
        mid: float,
        spread_bps: float,
        spread_baseline: float,
        spread_z_score: float,
        volatility_context: dict[str, Any],
    ) -> list[TriggerSignal]:
        if not cfg.liquidity_vacuum_enabled or reference is None:
            return []
        decision = detect_liquidity_vacuum(
            current_bid_qty=current_bid_qty,
            current_ask_qty=current_ask_qty,
            reference_bid_qty=reference[0],
            reference_ask_qty=reference[1],
            spread_z_score=spread_z_score,
            min_spread_z_score=cfg.liquidity_vacuum_min_spread_zscore,
            min_depth_drop_ratio=cfg.liquidity_vacuum_min_depth_drop_ratio,
            min_reference_qty=cfg.liquidity_vacuum_min_reference_qty,
        )
        if decision is None:
            return []
        state.last_active_at["liquidity_vacuum"] = event.source_time
        if not self._is_alert_ready(state, "liquidity_vacuum", event.source_time, cfg):
            return []
        state.last_alert_at["liquidity_vacuum"] = event.source_time
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="orderbook",
                signal_type="liquidity_vacuum",
                severity=3 if decision.depth_drop_ratio >= 0.70 else 2,
                metric_value=decision.depth_drop_ratio,
                baseline_value=cfg.liquidity_vacuum_min_depth_drop_ratio,
                z_score=spread_z_score,
                window_seconds=cfg.liquidity_vacuum_lookback_seconds,
                summary=(
                    f"{event.ticker} liquidity depth fell "
                    f"{decision.depth_drop_ratio:.0%} while spread reached "
                    f"{spread_bps:.2f} bps (z={spread_z_score:.2f})."
                ),
                payload={
                    "depth_drop_ratio": decision.depth_drop_ratio,
                    "bid_drop_ratio": decision.bid_drop_ratio,
                    "ask_drop_ratio": decision.ask_drop_ratio,
                    "weaker_side": decision.weaker_side,
                    "reference_bid_qty": reference[0],
                    "reference_ask_qty": reference[1],
                    "current_bid_qty": current_bid_qty,
                    "current_ask_qty": current_ask_qty,
                    "spread_bps": spread_bps,
                    "spread_baseline_bps": spread_baseline,
                    "spread_z_score": spread_z_score,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "mid": mid,
                    **volatility_context,
                },
            )
        ]

    def _maybe_emit_orderbook_spoofing(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        if not cfg.spoofing_enabled:
            return []
        dq = state.orderbook_depth_snapshots
        if len(dq) < 2:
            return []
        prev, cur = dq[-2], dq[-1]
        gap = (cur.ts - prev.ts).total_seconds()
        if gap <= 0 or gap > cfg.spoofing_max_gap_seconds:
            return []
        signals: list[TriggerSignal] = []
        signals.extend(
            self._spoofing_pull_signal(
                event=event,
                state=state,
                cfg=cfg,
                prev=prev,
                cur=cur,
                side="bid",
            )
        )
        signals.extend(
            self._spoofing_pull_signal(
                event=event,
                state=state,
                cfg=cfg,
                prev=prev,
                cur=cur,
                side="ask",
            )
        )
        return signals

    def _spoofing_pull_signal(
        self,
        *,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        prev: OrderBookDepthSnapshot,
        cur: OrderBookDepthSnapshot,
        side: str,
    ) -> list[TriggerSignal]:
        if side == "bid":
            prev_wall = prev.bid_l3_qty
            prev_other = prev.ask_l3_qty
            cur_wall = cur.bid_l3_qty
            signal_type = "orderbook_spoofing_bid_pull"
            wall_label = "bid"
            other_label = "ask"
        else:
            prev_wall = prev.ask_l3_qty
            prev_other = prev.bid_l3_qty
            cur_wall = cur.ask_l3_qty
            signal_type = "orderbook_spoofing_ask_pull"
            wall_label = "ask"
            other_label = "bid"

        if prev_wall < cfg.spoofing_min_wall_qty:
            return []
        if prev_wall < cfg.spoofing_wall_ratio * max(1e-12, prev_other):
            return []
        drop = (prev_wall - cur_wall) / prev_wall
        if prev.mid <= 0:
            return []
        mid_move_bps = abs(cur.mid - prev.mid) / prev.mid * 10_000
        if drop < cfg.spoofing_qty_drop_ratio:
            return []
        if mid_move_bps > cfg.spoofing_max_mid_move_bps:
            return []
        if not self._is_alert_ready(state, signal_type, event.source_time, cfg):
            return []
        state.last_alert_at[signal_type] = event.source_time
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="orderbook",
                signal_type=signal_type,
                severity=2,
                metric_value=float(drop),
                baseline_value=float(cfg.spoofing_qty_drop_ratio),
                z_score=0.0,
                window_seconds=int(cfg.spoofing_max_gap_seconds),
                summary=(
                    f"{event.ticker} {wall_label} wall thinned by {drop * 100:.1f}% "
                    f"within {cfg.spoofing_max_gap_seconds:.1f}s while mid moved "
                    f"{mid_move_bps:.2f} bps (watch {other_label}-side liquidity)."
                ),
                payload={
                    "wall_side": wall_label,
                    "prev_wall_qty": prev_wall,
                    "cur_wall_qty": cur_wall,
                    "prev_other_qty": prev_other,
                    "cur_other_qty": (
                        cur.ask_l3_qty if side == "bid" else cur.bid_l3_qty
                    ),
                    "mid_move_bps": mid_move_bps,
                    "gap_seconds": (cur.ts - prev.ts).total_seconds(),
                    **self._baseline_volatility_context(event, cfg),
                    "event_payload": event.payload,
                },
            )
        ]

    def _maybe_emit_from_history(
        self,
        *,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        signal_type: str,
        source_event_type: str,
        history: deque[float],
        threshold: float,
        value: float,
        baseline_label: str,
        window_seconds: int,
        summary_template: str,
        payload_extra: dict[str, Any] | None = None,
        absolute_gate_passed: bool = True,
    ) -> list[TriggerSignal]:
        if len(history) < cfg.min_baseline_points:
            return []
        baseline, z_score = _z_score(history, value)
        threshold_passed = z_score >= threshold
        relative_gate_passed = True
        if cfg.min_relative_metric_excursion > 0.0:
            b = float(baseline)
            if abs(b) >= 1e-9:
                rel = abs(float(value) - b) / max(abs(b), 1e-12)
                if rel < cfg.min_relative_metric_excursion:
                    relative_gate_passed = False
        detector_passed = (
            threshold_passed and relative_gate_passed and absolute_gate_passed
        )
        signal_emitted = detector_passed and self._is_alert_ready(
            state, signal_type, event.source_time, cfg
        )
        detector_config_version = self._detector_config_version or "unversioned"
        self._pending_observations.append(
            DetectorObservation(
                observation_id=deterministic_observation_id(
                    source_event_id=event.event_id,
                    signal_type=signal_type,
                    detector_config_version=detector_config_version,
                ),
                source_event_id=event.event_id,
                observed_at=event.source_time,
                instrument_id=event.instrument_id,
                source_event_type=source_event_type,
                signal_type=signal_type,
                metric_value=float(value),
                baseline_value=float(baseline),
                z_score=float(z_score),
                threshold_value=float(threshold),
                threshold_passed=threshold_passed,
                detector_passed=detector_passed,
                signal_emitted=signal_emitted,
                window_seconds=window_seconds,
                sampling_policy_version=HISTORY_SAMPLING_POLICY_VERSION,
                detector_config_version=detector_config_version,
                expectation_catalog_version=self._expectation_catalog_version,
                provenance_status=(
                    "complete"
                    if self._detector_config_version
                    and self._expectation_catalog_version
                    else "legacy"
                ),
            )
        )
        if detector_passed:
            state.last_active_at[signal_type] = event.source_time
        if not signal_emitted:
            return []
        state.last_alert_at[signal_type] = event.source_time
        payload = {
            "baseline_label": baseline_label,
            "event_payload": event.payload,
        }
        if payload_extra:
            payload.update(payload_extra)
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type=source_event_type,
                signal_type=signal_type,
                severity=_severity_from_z_score(z_score),
                metric_value=value,
                baseline_value=baseline,
                z_score=z_score,
                window_seconds=window_seconds,
                summary=summary_template.format(
                    ticker=event.ticker,
                    metric=value,
                    baseline=baseline,
                    z_score=z_score,
                    window=window_seconds,
                ),
                payload=payload,
            )
        ]

    def _prune_trade_points(
        self, state: InstrumentState, now: datetime, cfg: DetectorSettings
    ) -> None:
        cutoff = now - timedelta(seconds=cfg.trade_window_seconds)
        while state.trade_points and state.trade_points[0].ts < cutoff:
            state.trade_points.popleft()
        while state.signed_trade_points and state.signed_trade_points[0].ts < cutoff:
            state.signed_trade_points.popleft()

    def _prune_price_points(
        self, state: InstrumentState, now: datetime, cfg: DetectorSettings
    ) -> None:
        cutoff = now - timedelta(seconds=cfg.price_window_seconds)
        while state.price_points and state.price_points[0].ts < cutoff:
            state.price_points.popleft()

    def _should_sample(
        self,
        state: InstrumentState,
        sample_key: str,
        now: datetime,
        cfg: DetectorSettings,
    ) -> bool:
        last_sample_at = state.last_sample_at.get(sample_key)
        if last_sample_at is None:
            return True
        elapsed = (now - last_sample_at).total_seconds()
        return elapsed >= cfg.sample_every_seconds

    def _is_alert_ready(
        self,
        state: InstrumentState,
        signal_type: str,
        now: datetime,
        cfg: DetectorSettings,
    ) -> bool:
        last_alert_at = state.last_alert_at.get(signal_type)
        if last_alert_at is None:
            return True
        elapsed = (now - last_alert_at).total_seconds()
        return elapsed >= cfg.alert_cooldown_seconds

    def _is_alert_ready_for(
        self,
        *,
        state: InstrumentState,
        signal_type: str,
        now: datetime,
        cooldown_seconds: int,
    ) -> bool:
        last_alert_at = state.last_alert_at.get(signal_type)
        if last_alert_at is None:
            return True
        elapsed = (now - last_alert_at).total_seconds()
        return elapsed >= cooldown_seconds

    def _trim_histories(self, state: InstrumentState, cfg: DetectorSettings) -> None:
        maxlen = cfg.baseline_points
        for history in (
            state.volume_history,
            state.trade_count_history,
            state.return_history,
            state.spread_history,
            state.imbalance_history,
            state.obi_delta_history,
            state.open_interest_history,
            state.candle_range_history,
        ):
            while len(history) > maxlen:
                history.popleft()

    def _push_mid(
        self,
        instrument_id: str,
        ts: datetime,
        px: float,
        cfg: DetectorSettings,
    ) -> None:
        if px <= 0 or not math.isfinite(px):
            return
        dq = self._mid_track[instrument_id]
        dq.append((ts, float(px)))
        cutoff = ts - timedelta(
            seconds=max(
                5,
                cfg.lead_lag_window_seconds,
                cfg.baseline_volatility_window_seconds,
            )
        )
        while dq and dq[0][0] < cutoff:
            dq.popleft()

    def _baseline_volatility_context(
        self,
        event: NormalizedEvent,
        cfg: DetectorSettings,
    ) -> dict[str, Any]:
        return {
            "baseline_volatility_bps": _realized_volatility_bps(
                self._mid_track[event.instrument_id]
            ),
            "baseline_volatility_horizon_seconds": (
                cfg.baseline_volatility_window_seconds
            ),
            "baseline_volatility_observed_until": event.source_time.isoformat(),
            "baseline_volatility_estimator": "tick_realized_rv",
            "baseline_volatility_estimator_version": "2.0.0",
        }

    def _maybe_emit_trade_burst(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        signed_qty: float,
    ) -> list[TriggerSignal]:
        if not cfg.trade_burst_enabled or signed_qty == 0.0:
            return []
        dq = state.microburst_ticks
        window = timedelta(milliseconds=max(10, cfg.trade_burst_window_ms))
        dq.append((event.source_time, signed_qty))
        while dq and event.source_time - dq[0][0] > window:
            dq.popleft()
        if len(dq) < cfg.trade_burst_min_trades:
            return []
        signs = [s for _, s in dq if s != 0.0]
        if not signs:
            return []
        same = all(s > 0 for s in signs) or all(s < 0 for s in signs)
        if not same:
            return []
        total_abs = sum(abs(s) for s in signs)
        if total_abs < cfg.trade_burst_min_abs_qty:
            return []
        if not self._is_alert_ready(
            state, "aggressive_trade_burst", event.source_time, cfg
        ):
            return []
        state.last_alert_at["aggressive_trade_burst"] = event.source_time
        direction = "buy" if signs[0] > 0 else "sell"
        price = quotation_to_float(event.payload.get("price"))
        lot = max(1, int(event.lot or 0))
        notional = price * total_abs * lot if price is not None else None
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="trade",
                signal_type="aggressive_trade_burst",
                severity=2,
                metric_value=float(len(dq)),
                baseline_value=float(cfg.trade_burst_min_trades),
                z_score=0.0,
                window_seconds=cfg.trade_burst_window_ms // 1000 or 1,
                summary=(
                    f"{event.ticker} {direction} burst: {len(dq)} prints in "
                    f"{cfg.trade_burst_window_ms}ms, |Σqty|={total_abs:.2f}."
                ),
                payload={
                    "direction": direction,
                    "print_count": len(dq),
                    "window_ms": cfg.trade_burst_window_ms,
                    "abs_qty_sum": total_abs,
                    "abs_units_sum": total_abs * lot,
                    "last_price": price,
                    "estimated_notional": notional,
                    "estimated_notional_currency": "price_units",
                    "lot": lot,
                },
            )
        ]

    def _emit_orderbook_inconsistent(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        mid: float,
    ) -> list[TriggerSignal]:
        if not self._is_alert_ready(
            state, "orderbook_snapshot_inconsistent", event.source_time, cfg
        ):
            return []
        state.last_alert_at["orderbook_snapshot_inconsistent"] = event.source_time
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="orderbook",
                signal_type="orderbook_snapshot_inconsistent",
                severity=2,
                metric_value=float(mid),
                baseline_value=0.0,
                z_score=0.0,
                window_seconds=cfg.orderbook_window_seconds,
                summary=(
                    f"{event.ticker} order book snapshot marked inconsistent "
                    f"(mid={mid:.6g})."
                ),
                payload={"mid": mid, "event_payload": event.payload},
            )
        ]

    def _maybe_emit_price_near_limit_band(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        mid: float,
    ) -> list[TriggerSignal]:
        lim_up = quotation_to_float(event.payload.get("limit_up"))
        lim_dn = quotation_to_float(event.payload.get("limit_down"))
        if lim_up is None or lim_dn is None or lim_up <= 0 or lim_dn <= 0 or mid <= 0:
            return []
        dist_up = (lim_up - mid) / mid * 10_000.0
        dist_dn = (mid - lim_dn) / mid * 10_000.0
        nearest = min(dist_up, dist_dn)
        nearest_side = "upper" if dist_up <= dist_dn else "lower"
        if nearest > cfg.limit_band_warning_bps:
            return []
        if not self._is_alert_ready(
            state, "price_near_limit_band", event.source_time, cfg
        ):
            return []
        state.last_alert_at["price_near_limit_band"] = event.source_time
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="orderbook",
                signal_type="price_near_limit_band",
                severity=2 if nearest <= cfg.limit_band_warning_bps * 0.5 else 1,
                metric_value=float(nearest),
                baseline_value=float(cfg.limit_band_warning_bps),
                z_score=0.0,
                window_seconds=cfg.orderbook_window_seconds,
                summary=(
                    f"{event.ticker} mid within {nearest:.1f} bps of daily "
                    f"limit band (warn≤{cfg.limit_band_warning_bps:.0f} bps)."
                ),
                payload={
                    "nearest_limit_distance_bps": nearest,
                    "nearest_limit_side": nearest_side,
                    "limit_up": lim_up,
                    "limit_down": lim_dn,
                    "mid": mid,
                    "event_payload": event.payload,
                },
            )
        ]

    def _maybe_emit_market_access_change(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        lo = _optional_bool(event.payload.get("limit_order_available_flag"))
        mo = _optional_bool(event.payload.get("market_order_available_flag"))
        if lo is None and mo is None:
            return []
        parts: list[str] = []
        if lo is not None:
            prev = state.last_limit_order_available
            if prev is not None and prev != lo:
                parts.append(f"limit_orders {'on' if lo else 'off'}")
            state.last_limit_order_available = lo
        if mo is not None:
            prev_m = state.last_market_order_available
            if prev_m is not None and prev_m != mo:
                parts.append(f"market_orders {'on' if mo else 'off'}")
            state.last_market_order_available = mo
        if not parts:
            return []
        if not self._is_alert_ready(
            state, "market_access_changed", event.source_time, cfg
        ):
            return []
        state.last_alert_at["market_access_changed"] = event.source_time
        detail = "; ".join(parts)
        return [
            TriggerSignal(
                signal_id=str(uuid4()),
                detected_at=utc_now(),
                instrument_id=event.instrument_id,
                ticker=event.ticker,
                class_code=event.class_code,
                alias=event.alias,
                source_event_type="trading_status",
                signal_type="market_access_changed",
                severity=2,
                metric_value=1.0,
                baseline_value=0.0,
                z_score=0.0,
                window_seconds=0,
                summary=f"{event.ticker} market access changed: {detail}.",
                payload={
                    "changes": parts,
                    "limit_order_available_flag": lo,
                    "market_order_available_flag": mo,
                    "event_payload": event.payload,
                },
            )
        ]

    def _process_open_interest_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        try:
            oi = float(int(event.payload.get("open_interest", 0)))
        except (TypeError, ValueError):
            return []
        if oi > 0 and math.isfinite(oi):
            state.latest_stream_open_interest = oi
            if state.active_five_minute_bar is not None:
                if state.active_five_minute_bar.open_interest_open is None:
                    state.active_five_minute_bar.open_interest_open = oi
                state.active_five_minute_bar.open_interest_close = oi

        if cfg.open_interest_zscore_threshold <= 0:
            return []
        if not self._should_sample(state, "open_interest", event.source_time, cfg):
            return []
        previous = state.last_open_interest
        state.last_open_interest = oi
        state.last_sample_at["open_interest"] = event.source_time
        if previous is None:
            return []
        delta = oi - previous
        abs_delta = abs(delta)
        signed_price_move_bps = 0.0
        if len(state.price_points) >= 2 and state.price_points[0].price > 0:
            signed_price_move_bps = (
                (state.price_points[-1].price - state.price_points[0].price)
                / state.price_points[0].price
                * 10_000
            )
        positioning = classify_futures_positioning(
            open_interest_delta=delta,
            signed_price_move_bps=signed_price_move_bps,
            min_price_move_bps=cfg.open_interest_min_price_move_bps,
        )
        signals: list[TriggerSignal] = []
        if positioning is not None:
            signals = self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="futures_positioning",
                source_event_type="open_interest",
                history=state.open_interest_history,
                threshold=cfg.open_interest_zscore_threshold,
                value=abs_delta,
                baseline_label="absolute open interest change",
                window_seconds=cfg.price_window_seconds,
                summary_template=(
                    "{ticker} futures positioning change {metric:.0f} vs "
                    "baseline {baseline:.0f} (z={z_score:.2f})."
                ),
                payload_extra={
                    "open_interest": oi,
                    "previous_open_interest": previous,
                    "open_interest_delta": delta,
                    "abs_open_interest_delta": abs_delta,
                    "price_change_bps": signed_price_move_bps,
                    "regime": positioning.regime,
                    "direction": positioning.direction,
                    **self._baseline_volatility_context(event, cfg),
                },
            )
        state.open_interest_history.append(abs_delta)
        self._trim_histories(state, cfg)
        return signals

    @staticmethod
    def _any_five_minute_pattern_enabled(cfg: DetectorSettings) -> bool:
        return any(
            (
                cfg.bull_trap_enabled,
                cfg.bear_trap_enabled,
                cfg.absorption_pinbar_enabled,
                cfg.ib_sweep_enabled,
                cfg.impulse_shelf_enabled,
                cfg.oi_squeeze_breakout_enabled,
                cfg.cross_metal_lead_lag_enabled,
                cfg.us_judas_swing_enabled,
                cfg.pdh_pdl_sweep_enabled,
                cfg.trapped_aggressor_enabled,
                cfg.fvg_retest_enabled,
            )
        )

    @staticmethod
    def _record_closed_five_minute_bar(
        state: InstrumentState, bar: FiveMinuteBar
    ) -> None:
        state.five_minute_bars.append(bar)
        d_str = moscow_date_str(bar)
        if state.cur_session_date_msk is None:
            state.cur_session_date_msk = d_str
            state.cur_session_high = bar.high
            state.cur_session_low = bar.low
            state.cur_session_open = bar.open
            state.cur_session_close = bar.close
            state.main_vwap_notional = 0.0
            state.main_vwap_volume = 0.0
        elif d_str == state.cur_session_date_msk:
            state.cur_session_high = max(state.cur_session_high or bar.high, bar.high)
            state.cur_session_low = min(state.cur_session_low or bar.low, bar.low)
            if state.cur_session_open is None:
                state.cur_session_open = bar.open
            state.cur_session_close = bar.close
        elif d_str > state.cur_session_date_msk:
            state.prev_session_date_msk = state.cur_session_date_msk
            state.prev_session_high = state.cur_session_high
            state.prev_session_low = state.cur_session_low
            state.prev_session_close = state.cur_session_close
            if (
                state.cur_session_open is not None
                and state.cur_session_close is not None
                and state.cur_session_open > 0
            ):
                state.prev_session_return_bps = (
                    (state.cur_session_close - state.cur_session_open)
                    / state.cur_session_open
                ) * 10_000.0
            state.cur_session_date_msk = d_str
            state.cur_session_high = bar.high
            state.cur_session_low = bar.low
            state.cur_session_open = bar.open
            state.cur_session_close = bar.close
            state.main_vwap_notional = 0.0
            state.main_vwap_volume = 0.0

        bar_local = bar.bucket_start.astimezone(_MSK)
        if (
            bar_local.weekday() < 5
            and time(10, 0) <= bar_local.time() < time(18, 45)
            and bar.volume > 0
        ):
            typical = (bar.high + bar.low + bar.close) / 3.0
            state.main_vwap_notional += typical * bar.volume
            state.main_vwap_volume += bar.volume

    def _bull_trap_config(self, cfg: DetectorSettings) -> BullTrapShortConfig:
        return BullTrapShortConfig(
            bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
            min_consolidation_bars=max(6, int(cfg.bull_trap_min_consolidation_bars)),
            max_consolidation_bars=max(
                int(cfg.bull_trap_min_consolidation_bars),
                int(cfg.bull_trap_max_consolidation_bars),
            ),
            max_breakout_bars=max(1, int(cfg.bull_trap_max_breakout_bars)),
            min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            max_box_atr_multiple=float(cfg.bull_trap_max_box_atr_multiple),
            max_efficiency_ratio=float(cfg.bull_trap_max_efficiency_ratio),
            min_breakout_bps=float(cfg.bull_trap_min_breakout_bps),
            min_flush_drop_bps=float(cfg.bull_trap_min_flush_drop_bps),
            min_flush_atr_multiple=float(cfg.bull_trap_min_flush_atr_multiple),
            max_flush_atr_multiple=float(cfg.bull_trap_max_flush_atr_multiple),
            min_reentry_box_fraction=float(cfg.bull_trap_min_reentry_box_fraction),
            min_flush_volume_ratio=float(cfg.bull_trap_min_flush_volume_ratio),
        )

    def _bear_trap_config(self, cfg: DetectorSettings) -> BearTrapLongConfig:
        return BearTrapLongConfig(
            bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
            min_consolidation_bars=max(6, int(cfg.bull_trap_min_consolidation_bars)),
            max_consolidation_bars=max(
                int(cfg.bull_trap_min_consolidation_bars),
                int(cfg.bull_trap_max_consolidation_bars),
            ),
            max_breakout_bars=max(1, int(cfg.bull_trap_max_breakout_bars)),
            min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            max_box_atr_multiple=float(cfg.bull_trap_max_box_atr_multiple),
            max_efficiency_ratio=float(cfg.bull_trap_max_efficiency_ratio),
            min_breakdown_bps=float(cfg.bull_trap_min_breakout_bps),
            min_reclaim_rise_bps=float(cfg.bull_trap_min_flush_drop_bps),
            min_reclaim_atr_multiple=float(cfg.bull_trap_min_flush_atr_multiple),
            max_reclaim_atr_multiple=float(cfg.bull_trap_max_flush_atr_multiple),
            min_reentry_box_fraction=float(cfg.bull_trap_min_reentry_box_fraction),
            min_reclaim_volume_ratio=float(cfg.bull_trap_min_flush_volume_ratio),
        )

    def _evaluate_five_minute_patterns(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> list[TriggerSignal]:
        # Order candidates from most specific structural confirmation to broad trap:
        candidates: list[TriggerSignal] = []
        allow_core_5m = (
            not cfg.bull_trap_allowed_classes
            or event.class_code.strip().upper() in cfg.bull_trap_allowed_classes
        )
        if allow_core_5m:
            for builder in (
                self._candidate_cross_metal_lead_lag,
                self._candidate_oi_squeeze_breakout,
                self._candidate_pdh_pdl_sweep,
                self._candidate_us_judas_swing,
                self._candidate_ib_sweep_fade,
                self._candidate_trapped_aggressor,
                self._candidate_absorption_pinbar,
                self._candidate_impulse_shelf,
                self._candidate_fvg_retest,
                self._candidate_bull_trap_short,
                self._candidate_bear_trap_long,
            ):
                sig = builder(event, state, cfg, source_event_type=source_event_type)
                if sig is not None:
                    candidates.append(sig)

        for builder in (
            self._candidate_cross_asset_catchup,
            self._candidate_evening_thin_dislocation,
            self._candidate_vwap_trend_pullback_short,
            self._candidate_prev_day_open_reversion,
            self._candidate_oi_short_squeeze_fade,
            self._candidate_cross_venue_arbitrage,
        ):
            sig = builder(event, state, cfg, source_event_type=source_event_type)
            if sig is not None:
                candidates.append(sig)

        if not candidates:
            return []

        # Deduplicate overlapping 5m patterns firing on the exact same candle per direction,
        # attaching any secondary confirmations into ``confluence_signals``.
        by_dir: dict[str, list[TriggerSignal]] = defaultdict(list)
        for sig in candidates:
            d = str(sig.payload.get("direction") or "unknown")
            by_dir[d].append(sig)

        emitted: list[TriggerSignal] = []
        for group in by_dir.values():
            winner = group[0]
            state.last_alert_at[winner.signal_type] = event.source_time
            if len(group) > 1:
                confluence = [s.signal_type for s in group[1:]]
                winner = replace(
                    winner,
                    payload={**winner.payload, "confluence_signals": confluence},
                )
            emitted.append(winner)
        return emitted

    def _common_five_minute_payload(
        self,
        *,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        direction: str,
        bar_seconds: int,
        trigger_open: float,
        trigger_high: float,
        trigger_low: float,
        trigger_close: float,
        trigger_volume: float,
        trigger_notional: float,
        signed_delta_qty: float,
        trade_count: int,
        volume_ratio: float,
        signed_move_bps: float,
        invalidation_price: float,
        target_price: float | None = None,
    ) -> dict[str, Any]:
        lot = max(1, int(event.lot or 0))
        rolling_notional = sum(point.notional for point in state.trade_points)
        effective_notional = max(trigger_notional, rolling_notional)
        delta_ratio = signed_delta_qty / trigger_volume if trigger_volume > 0 else 0.0
        is_long = direction == "long"
        base: dict[str, Any] = {
            "direction": direction,
            "price_direction": "up" if is_long else "down",
            "trade_direction": "вверх" if is_long else "вниз",
            "bar_seconds": bar_seconds,
            "trigger_open": trigger_open,
            "trigger_high": trigger_high,
            "trigger_low": trigger_low,
            "trigger_close": trigger_close,
            "current_price": trigger_close,
            "last_price": trigger_close,
            "invalidation_price": invalidation_price,
            "price_change_bps": round(signed_move_bps, 2),
            "price_change_pct": round(signed_move_bps / 100.0, 4),
            "window_lots": trigger_volume,
            "window_units": trigger_volume * lot,
            "volume_ratio": round(volume_ratio, 2),
            "signed_delta_qty": round(signed_delta_qty, 2),
            "delta_ratio": round(delta_ratio, 4),
            "trigger_trade_count": trade_count,
            "window_notional": effective_notional,
            "window_notional_currency": "price_units",
            "window_notional_window_seconds": bar_seconds,
            "window_notional_source": "five_minute_trigger_bar",
            "orderbook_imbalance_ratio": state.last_orderbook_imbalance_ratio,
            "lot": lot,
            **self._baseline_volatility_context(event, cfg),
        }
        if target_price is not None:
            base["target_price"] = target_price
        return base

    def _candidate_bull_trap_short(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.bull_trap_enabled:
            return None
        pattern = detect_bull_trap_short(
            state.five_minute_bars, self._bull_trap_config(cfg)
        )
        if pattern is None:
            return None

        signal_type = "bull_trap_short"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = (
            3
            if (
                pattern.flush_atr_multiple >= 2.6
                or pattern.broke_consolidation_low
                or pattern.volume_ratio >= 2.2
            )
            else 2
        )
        cons_minutes = round(
            pattern.consolidation_bars * pattern.bar_seconds / 60.0, 1
        )
        avg_bar_range_bps = (
            (pattern.avg_bar_range / pattern.fakeout_peak) * 10_000.0
            if pattern.fakeout_peak > 0
            else 1.0
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction="short",
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=-pattern.flush_drop_bps,
            invalidation_price=pattern.fakeout_peak,
            target_price=pattern.trigger_close - max(
                pattern.flush_drop_price * 0.65, pattern.trigger_close * 0.0020
            ),
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.flush_drop_bps),
            baseline_value=float(max(avg_bar_range_bps, 1e-6)),
            z_score=float(pattern.flush_z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} bull trap short: {pattern.consolidation_bars}x5m "
                f"consolidation [{pattern.range_low:.6g}..{pattern.range_high:.6g}], "
                f"fakeout peak {pattern.fakeout_peak:.6g} (+{pattern.breakout_bps:.1f} bps), "
                f"bearish rejection close {pattern.trigger_close:.6g} "
                f"(-{pattern.flush_drop_bps:.1f} bps, {pattern.flush_atr_multiple:.1f}x ATR, "
                f"vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "consolidation_bars": pattern.consolidation_bars,
                "consolidation_minutes": cons_minutes,
                "breakout_bars": pattern.breakout_bars,
                "range_low": pattern.range_low,
                "range_high": pattern.range_high,
                "box_height": pattern.box_height,
                "box_height_bps": round(pattern.box_height_bps, 2),
                "avg_bar_range": pattern.avg_bar_range,
                "box_atr_multiple": round(pattern.box_atr_multiple, 2),
                "efficiency_ratio": round(pattern.efficiency_ratio, 3),
                "fakeout_peak": pattern.fakeout_peak,
                "breakout_bps": round(pattern.breakout_bps, 2),
                "breakout_atr_multiple": round(pattern.breakout_atr_multiple, 2),
                "start_price": pattern.fakeout_peak,
                "flush_drop_price": pattern.flush_drop_price,
                "flush_drop_bps": round(pattern.flush_drop_bps, 2),
                "flush_atr_multiple": round(pattern.flush_atr_multiple, 2),
                "trigger_body_atr_multiple": round(
                    pattern.trigger_body_atr_multiple, 2
                ),
                "reentry_box_fraction": round(pattern.reentry_box_fraction, 3),
                "close_position_in_bar": round(pattern.close_position_in_bar, 3),
                "broke_consolidation_low": pattern.broke_consolidation_low,
                "avg_consolidation_volume": round(
                    pattern.avg_consolidation_volume, 2
                ),
            },
        )

    def _candidate_bear_trap_long(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.bear_trap_enabled:
            return None
        pattern = detect_bear_trap_long(
            state.five_minute_bars, self._bear_trap_config(cfg)
        )
        if pattern is None:
            return None

        signal_type = "bear_trap_long"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = (
            3
            if (
                pattern.reclaim_atr_multiple >= 2.6
                or pattern.broke_consolidation_high
                or pattern.volume_ratio >= 2.2
            )
            else 2
        )
        cons_minutes = round(
            pattern.consolidation_bars * pattern.bar_seconds / 60.0, 1
        )
        avg_bar_range_bps = (
            (pattern.avg_bar_range / pattern.spring_low) * 10_000.0
            if pattern.spring_low > 0
            else 1.0
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction="long",
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=pattern.reclaim_rise_bps,
            invalidation_price=pattern.spring_low,
            target_price=pattern.trigger_close + max(
                pattern.reclaim_rise_price * 0.65, pattern.trigger_close * 0.0020
            ),
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.reclaim_rise_bps),
            baseline_value=float(max(avg_bar_range_bps, 1e-6)),
            z_score=float(pattern.reclaim_z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} bear trap long (spring): {pattern.consolidation_bars}x5m "
                f"consolidation [{pattern.range_low:.6g}..{pattern.range_high:.6g}], "
                f"spring low {pattern.spring_low:.6g} (-{pattern.breakdown_bps:.1f} bps), "
                f"bullish reclaim close {pattern.trigger_close:.6g} "
                f"(+{pattern.reclaim_rise_bps:.1f} bps, {pattern.reclaim_atr_multiple:.1f}x ATR, "
                f"vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "consolidation_bars": pattern.consolidation_bars,
                "consolidation_minutes": cons_minutes,
                "breakout_bars": pattern.breakout_bars,
                "range_low": pattern.range_low,
                "range_high": pattern.range_high,
                "box_height": pattern.box_height,
                "box_height_bps": round(pattern.box_height_bps, 2),
                "avg_bar_range": pattern.avg_bar_range,
                "box_atr_multiple": round(pattern.box_atr_multiple, 2),
                "efficiency_ratio": round(pattern.efficiency_ratio, 3),
                "spring_low": pattern.spring_low,
                "breakdown_bps": round(pattern.breakdown_bps, 2),
                "breakdown_atr_multiple": round(pattern.breakdown_atr_multiple, 2),
                "start_price": pattern.spring_low,
                "reclaim_rise_price": pattern.reclaim_rise_price,
                "reclaim_rise_bps": round(pattern.reclaim_rise_bps, 2),
                "reclaim_atr_multiple": round(pattern.reclaim_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.reclaim_atr_multiple, 2),
                "trigger_body_atr_multiple": round(
                    pattern.trigger_body_atr_multiple, 2
                ),
                "reentry_box_fraction": round(pattern.reentry_box_fraction, 3),
                "close_position_in_bar": round(pattern.close_position_in_bar, 3),
                "broke_consolidation_high": pattern.broke_consolidation_high,
                "avg_consolidation_volume": round(
                    pattern.avg_consolidation_volume, 2
                ),
            },
        )

    def _candidate_absorption_pinbar(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.absorption_pinbar_enabled:
            return None
        pattern = detect_absorption_pinbar(
            state.five_minute_bars,
            AbsorptionPinbarConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
                min_stretch_bps=float(cfg.absorption_pinbar_min_stretch_bps),
                min_volume_ratio=float(cfg.absorption_pinbar_min_volume_ratio),
                min_wick_ratio=float(cfg.absorption_pinbar_min_wick_ratio),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"absorption_pinbar_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.volume_ratio >= 2.6 or pattern.wick_ratio >= 0.62) else 2
        signed_bps = (
            pattern.bar_range_bps if pattern.direction == "long" else -pattern.bar_range_bps
        )
        avg_rng_bps = (pattern.avg_bar_range / pattern.trigger_close) * 10_000.0
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.bar_range_bps),
            baseline_value=float(max(avg_rng_bps, 1e-6)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} absorption pinbar {pattern.direction}: "
                f"extremum {pattern.extremum_price:.6g} after {pattern.stretch_bps:.1f} bps stretch, "
                f"wick {pattern.wick_ratio * 100:.0f}%, close {pattern.trigger_close:.6g}, "
                f"vol {pattern.volume_ratio:.1f}x, delta {pattern.trigger_signed_delta_qty:+.0f}."
            ),
            payload={
                **common,
                "lookback_bars": pattern.lookback_bars,
                "extremum_price": pattern.extremum_price,
                "stretch_bps": round(pattern.stretch_bps, 2),
                "bar_range_bps": round(pattern.bar_range_bps, 2),
                "range_atr_multiple": round(pattern.range_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.range_atr_multiple, 2),
                "wick_ratio": round(pattern.wick_ratio, 3),
                "close_position_in_bar": round(pattern.close_position_in_bar, 3),
            },
        )

    def _candidate_ib_sweep_fade(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.ib_sweep_enabled:
            return None
        pattern = detect_ib_sweep_fade(
            state.five_minute_bars,
            InitialBalanceSweepConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_ib_bars=max(2, int(cfg.ib_sweep_min_ib_bars)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"ib_sweep_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.ib_sweep_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.rejection_atr_multiple >= 2.3 or pattern.volume_ratio >= 2.0) else 2
        signed_bps = (
            pattern.rejection_move_bps
            if pattern.direction == "long"
            else -pattern.rejection_move_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.rejection_move_bps),
            baseline_value=float(max(pattern.ib_range_bps * 0.25, 1e-6)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} IB sweep {pattern.direction}: "
                f"IB [{pattern.ib_low:.6g}..{pattern.ib_high:.6g}], "
                f"sweep {pattern.sweep_extreme:.6g} ({pattern.sweep_bps:.1f} bps), "
                f"reclaim close {pattern.trigger_close:.6g} ({pattern.rejection_atr_multiple:.1f}x ATR, "
                f"vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "ib_low": pattern.ib_low,
                "ib_high": pattern.ib_high,
                "ib_mid": pattern.ib_mid,
                "ib_range_bps": round(pattern.ib_range_bps, 2),
                "ib_bars_count": pattern.ib_bars_count,
                "sweep_extreme": pattern.sweep_extreme,
                "sweep_bps": round(pattern.sweep_bps, 2),
                "rejection_move_bps": round(pattern.rejection_move_bps, 2),
                "rejection_atr_multiple": round(pattern.rejection_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.rejection_atr_multiple, 2),
                "reentry_box_fraction": round(pattern.reentry_ib_fraction, 3),
            },
        )

    def _candidate_impulse_shelf(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.impulse_shelf_enabled:
            return None
        pattern = detect_impulse_shelf_continuation(
            state.five_minute_bars,
            ImpulseShelfConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
                min_impulse_bps=float(cfg.impulse_shelf_min_impulse_bps),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"impulse_shelf_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.impulse_bps >= 45.0 or pattern.volume_ratio >= 2.0) else 2
        signed_bps = (
            pattern.impulse_bps if pattern.direction == "long" else -pattern.impulse_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.impulse_bps),
            baseline_value=float(max(pattern.breakout_bps, 5.0)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} impulse+shelf {pattern.direction}: "
                f"impulse {pattern.impulse_bps:.1f} bps -> {pattern.shelf_bars}x5m tight shelf "
                f"[{pattern.shelf_low:.6g}..{pattern.shelf_high:.6g}] "
                f"(retrace {pattern.retracement_fraction * 100:.0f}%) -> breakout {pattern.trigger_close:.6g}."
            ),
            payload={
                **common,
                "impulse_bars": pattern.impulse_bars,
                "shelf_bars": pattern.shelf_bars,
                "shelf_minutes": round(pattern.shelf_bars * pattern.bar_seconds / 60.0, 1),
                "impulse_start_price": pattern.impulse_start_price,
                "impulse_end_price": pattern.impulse_end_price,
                "impulse_bps": round(pattern.impulse_bps, 2),
                "shelf_low": pattern.shelf_low,
                "shelf_high": pattern.shelf_high,
                "retracement_fraction": round(pattern.retracement_fraction, 3),
                "shelf_to_impulse_vol_ratio": round(
                    pattern.shelf_to_impulse_vol_ratio, 2
                ),
                "breakout_bps": round(pattern.breakout_bps, 2),
                "flush_atr_multiple": 2.4,
            },
        )

    def _candidate_oi_squeeze_breakout(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.oi_squeeze_breakout_enabled:
            return None
        pattern = detect_oi_squeeze_breakout(
            state.five_minute_bars,
            OiSqueezeBreakoutConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
                min_volume_ratio=float(cfg.oi_squeeze_min_volume_ratio),
                min_abs_delta_share=float(cfg.oi_squeeze_min_abs_delta_share),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"oi_squeeze_breakout_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.body_atr_multiple >= 2.2 or pattern.volume_ratio >= 2.5) else 2
        signed_bps = (
            pattern.breakout_bps
            if pattern.direction == "long"
            else -pattern.breakout_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.breakout_bps),
            baseline_value=float(max(pattern.box_height_bps * 0.2, 1e-6)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} OI squeeze breakout {pattern.direction}: "
                f"box [{pattern.box_low:.6g}..{pattern.box_high:.6g}] "
                f"(ATR squeeze {pattern.atr_compression_ratio:.2f}), "
                f"close {pattern.trigger_close:.6g} ({pattern.body_atr_multiple:.1f}x ATR), "
                f"ΔOI +{pattern.open_interest_delta:.0f}, vol {pattern.volume_ratio:.1f}x."
            ),
            payload={
                **common,
                "box_bars": pattern.box_bars,
                "box_low": pattern.box_low,
                "box_high": pattern.box_high,
                "box_height_bps": round(pattern.box_height_bps, 2),
                "atr_compression_ratio": round(pattern.atr_compression_ratio, 3),
                "open_interest_before": pattern.open_interest_before,
                "open_interest_after": pattern.open_interest_after,
                "open_interest_delta": pattern.open_interest_delta,
                "breakout_bps": round(pattern.breakout_bps, 2),
                "body_atr_multiple": round(pattern.body_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.body_atr_multiple, 2),
                "delta_share": round(pattern.delta_share, 4),
            },
        )

    def _candidate_pdh_pdl_sweep(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.pdh_pdl_sweep_enabled:
            return None
        pattern = detect_pdh_pdl_sweep(
            state.five_minute_bars,
            prev_day_high=state.prev_session_high,
            prev_day_low=state.prev_session_low,
            config=PdhPdlSweepConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            ),
        )
        if pattern is None:
            return None

        signal_type = "pdl_sweep_long" if pattern.direction == "long" else "pdh_sweep_short"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.ib_sweep_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.rejection_atr_multiple >= 2.2 or pattern.volume_ratio >= 2.0) else 2
        signed_bps = (
            pattern.rejection_move_bps
            if pattern.direction == "long"
            else -pattern.rejection_move_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        lvl_name = "PDL" if pattern.direction == "long" else "PDH"
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.rejection_move_bps),
            baseline_value=float(max(pattern.sweep_bps, 5.0)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} {lvl_name} liquidity sweep {pattern.direction}: "
                f"{lvl_name} {pattern.swept_level:.6g} swept to {pattern.sweep_extreme:.6g} "
                f"({pattern.sweep_bps:.1f} bps), reclaim close {pattern.trigger_close:.6g} "
                f"({pattern.rejection_atr_multiple:.1f}x ATR, vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "prev_day_high": pattern.prev_day_high,
                "prev_day_low": pattern.prev_day_low,
                "swept_level": pattern.swept_level,
                "sweep_extreme": pattern.sweep_extreme,
                "sweep_bps": round(pattern.sweep_bps, 2),
                "rejection_move_bps": round(pattern.rejection_move_bps, 2),
                "rejection_atr_multiple": round(pattern.rejection_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.rejection_atr_multiple, 2),
            },
        )

    def _candidate_us_judas_swing(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.us_judas_swing_enabled or not is_us_session_linked_ticker(
            event.ticker, event.class_code
        ):
            return None
        pattern = detect_us_open_judas_swing(
            state.five_minute_bars,
            UsOpenJudasConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_pre_us_bars=max(2, int(cfg.us_judas_min_pre_us_bars)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"us_judas_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.ib_sweep_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.rejection_atr_multiple >= 2.2 or pattern.volume_ratio >= 2.0) else 2
        signed_bps = (
            pattern.rejection_move_bps
            if pattern.direction == "long"
            else -pattern.rejection_move_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.rejection_move_bps),
            baseline_value=float(max(pattern.eu_range_bps * 0.25, 1e-6)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} US open Judas swing {pattern.direction}: "
                f"pre-US [{pattern.eu_low:.6g}..{pattern.eu_high:.6g}], "
                f"sweep {pattern.sweep_extreme:.6g} ({pattern.sweep_bps:.1f} bps), "
                f"reclaim close {pattern.trigger_close:.6g} ({pattern.rejection_atr_multiple:.1f}x ATR, "
                f"vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "eu_low": pattern.eu_low,
                "eu_high": pattern.eu_high,
                "eu_mid": pattern.eu_mid,
                "eu_range_bps": round(pattern.eu_range_bps, 2),
                "sweep_extreme": pattern.sweep_extreme,
                "sweep_bps": round(pattern.sweep_bps, 2),
                "rejection_move_bps": round(pattern.rejection_move_bps, 2),
                "rejection_atr_multiple": round(pattern.rejection_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.rejection_atr_multiple, 2),
                "reentry_box_fraction": round(pattern.reentry_fraction, 3),
            },
        )

    def _candidate_trapped_aggressor(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.trapped_aggressor_enabled:
            return None
        pattern = detect_trapped_aggressor_engulfing(
            state.five_minute_bars,
            TrappedAggressorConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"trapped_aggressor_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.reversal_atr_multiple >= 2.4 or pattern.volume_ratio >= 2.2) else 2
        signed_bps = (
            pattern.reversal_move_bps
            if pattern.direction == "long"
            else -pattern.reversal_move_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.reversal_move_bps),
            baseline_value=float(max(pattern.reversal_move_bps / max(pattern.reversal_atr_multiple, 1.0), 1e-6)),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} trapped aggressor engulfing {pattern.direction}: "
                f"prior bar trapped delta {pattern.trapped_delta_qty:+.0f} ({pattern.trapped_delta_share * 100:+.0f}%) "
                f"at {pattern.extremum_price:.6g}, engulfed to {pattern.trigger_close:.6g} "
                f"({pattern.reversal_atr_multiple:.1f}x ATR, vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "extremum_price": pattern.extremum_price,
                "trapped_bar_volume": pattern.trapped_bar_volume,
                "trapped_delta_qty": round(pattern.trapped_delta_qty, 2),
                "trapped_delta_share": round(pattern.trapped_delta_share, 3),
                "reversal_move_bps": round(pattern.reversal_move_bps, 2),
                "reversal_atr_multiple": round(pattern.reversal_atr_multiple, 2),
                "flush_atr_multiple": round(pattern.reversal_atr_multiple, 2),
            },
        )

    def _candidate_fvg_retest(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.fvg_retest_enabled:
            return None
        pattern = detect_fvg_displacement_retest(
            state.five_minute_bars,
            FvgRetestConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
                min_displacement_body_atr=float(cfg.fvg_min_displacement_body_atr),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"fvg_retest_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if (pattern.displacement_body_atr >= 2.5 or pattern.volume_ratio >= 1.8) else 2
        signed_bps = (
            pattern.fvg_gap_bps if pattern.direction == "long" else -pattern.fvg_gap_bps
        )
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(pattern.fvg_gap_bps),
            baseline_value=5.0,
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds),
            summary=(
                f"{event.ticker} FVG retest {pattern.direction}: "
                f"zone [{pattern.fvg_low:.6g}..{pattern.fvg_high:.6g}] "
                f"({pattern.displacement_body_atr:.1f}x ATR displacement {pattern.bars_since_displacement} bars ago), "
                f"bounce close {pattern.trigger_close:.6g} (vol {pattern.volume_ratio:.1f}x)."
            ),
            payload={
                **common,
                "bars_since_displacement": pattern.bars_since_displacement,
                "fvg_low": pattern.fvg_low,
                "fvg_high": pattern.fvg_high,
                "fvg_gap_bps": round(pattern.fvg_gap_bps, 2),
                "displacement_body_atr": round(pattern.displacement_body_atr, 2),
                "flush_atr_multiple": round(pattern.displacement_body_atr, 2),
            },
        )

    def _candidate_cross_metal_lead_lag(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not cfg.cross_metal_lead_lag_enabled or not state.five_minute_bars:
            return None
        trig_bucket = state.five_minute_bars[-1].bucket_start
        bars_view: dict[str, Sequence[FiveMinuteBar]] = {}
        for iid, st in self._states.items():
            if not iid.startswith("GD") or not iid.endswith("_SPBFUT"):
                continue
            seq_bars = list(st.five_minute_bars)
            if (
                st.active_five_minute_bar is not None
                and st.active_five_minute_bar.bucket_start == trig_bucket
                and (not seq_bars or seq_bars[-1].bucket_start < trig_bucket)
            ):
                seq_bars.append(st.active_five_minute_bar.to_closed())
            if seq_bars:
                bars_view[iid] = seq_bars

        if not bars_view:
            return None

        pattern = detect_cross_metal_lead_lag(
            follower_instrument_id=event.instrument_id,
            follower_bars=state.five_minute_bars,
            bars_by_instrument=bars_view,
            config=CrossMetalLeadLagConfig(
                bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
                min_bar_trades=max(1, int(cfg.bull_trap_min_bar_trades)),
                min_leader_move_bps=float(cfg.cross_metal_min_leader_move_bps),
                min_divergence_bps=float(cfg.cross_metal_min_divergence_bps),
            ),
        )
        if pattern is None:
            return None

        signal_type = f"cross_metal_lead_lag_{pattern.direction}"
        state.last_active_at[signal_type] = event.source_time
        cooldown_s = max(
            int(cfg.alert_cooldown_seconds), int(cfg.bull_trap_cooldown_seconds)
        )
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=cooldown_s,
        ):
            return None

        severity = 3 if abs(pattern.lag_bps) >= 32.0 else 2
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=pattern.direction,
            bar_seconds=pattern.bar_seconds,
            trigger_open=pattern.trigger_open,
            trigger_high=pattern.trigger_high,
            trigger_low=pattern.trigger_low,
            trigger_close=pattern.trigger_close,
            trigger_volume=pattern.trigger_volume,
            trigger_notional=pattern.trigger_notional,
            signed_delta_qty=pattern.trigger_signed_delta_qty,
            trade_count=pattern.trigger_trade_count,
            volume_ratio=pattern.volume_ratio,
            signed_move_bps=pattern.lag_bps,
            invalidation_price=pattern.invalidation_price,
            target_price=pattern.target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=severity,
            metric_value=float(abs(pattern.lag_bps)),
            baseline_value=float(cfg.cross_metal_min_divergence_bps),
            z_score=float(pattern.z_score),
            window_seconds=int(pattern.bar_seconds * 3),
            summary=(
                f"{event.ticker} cross-metal lead-lag {pattern.direction} vs {pattern.leader_ticker}: "
                f"{pattern.leader_ticker} moved {pattern.leader_move_bps:+.1f} bps (15m) while "
                f"{event.ticker} moved {pattern.follower_move_bps:+.1f} bps (beta-lag {pattern.lag_bps:+.1f} bps)."
            ),
            payload={
                **common,
                "leader_instrument_id": pattern.leader_instrument_id,
                "leader_ticker": pattern.leader_ticker,
                "leader_close": pattern.leader_close,
                "beta": pattern.beta,
                "leader_move_bps": round(pattern.leader_move_bps, 2),
                "follower_move_bps": round(pattern.follower_move_bps, 2),
                "expected_follower_bps": round(pattern.expected_follower_bps, 2),
                "lag_bps": round(pattern.lag_bps, 2),
                "flush_atr_multiple": round(max(2.0, abs(pattern.lag_bps) / 10.0), 2),
            },
        )

    @staticmethod
    def _latest_orderbook_spread_bps(state: InstrumentState) -> float | None:
        if not state.orderbook_depth_snapshots:
            return None
        snap = state.orderbook_depth_snapshots[-1]
        if snap.mid <= 0 or snap.best_ask < snap.best_bid:
            return None
        return ((snap.best_ask - snap.best_bid) / snap.mid) * 10_000.0

    def _build_promoted_shadow_signal(
        self,
        *,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        source_event_type: str,
        signal_type: str,
        direction: str,
        bar: FiveMinuteBar,
        metric_bps: float,
        baseline_bps: float,
        invalidation_price: float,
        target_price: float,
        reason_ru: str,
        extra_payload: dict[str, Any],
        cooldown_seconds: int,
        volume_ratio: float = 1.0,
        window_seconds: int = 300,
    ) -> TriggerSignal | None:
        state.last_active_at[signal_type] = event.source_time
        if not self._is_alert_ready_for(
            state=state,
            signal_type=signal_type,
            now=event.source_time,
            cooldown_seconds=max(int(cfg.alert_cooldown_seconds), cooldown_seconds),
        ):
            return None
        signed_bps = abs(metric_bps) if direction == "long" else -abs(metric_bps)
        common = self._common_five_minute_payload(
            event=event,
            state=state,
            cfg=cfg,
            direction=direction,
            bar_seconds=max(60, int(cfg.bull_trap_bar_seconds)),
            trigger_open=bar.open,
            trigger_high=bar.high,
            trigger_low=bar.low,
            trigger_close=bar.close,
            trigger_volume=bar.volume,
            trigger_notional=bar.notional,
            signed_delta_qty=bar.signed_delta_qty,
            trade_count=bar.trade_count,
            volume_ratio=volume_ratio,
            signed_move_bps=signed_bps,
            invalidation_price=invalidation_price,
            target_price=target_price,
        )
        return TriggerSignal(
            signal_id=str(uuid4()),
            detected_at=utc_now(),
            instrument_id=event.instrument_id,
            ticker=event.ticker,
            class_code=event.class_code,
            alias=event.alias,
            source_event_type=source_event_type,
            signal_type=signal_type,
            severity=2,
            metric_value=float(abs(metric_bps)),
            baseline_value=float(max(abs(baseline_bps), 1e-6)),
            z_score=round(float(abs(metric_bps)) / max(abs(baseline_bps), 1.0), 2),
            window_seconds=window_seconds,
            summary=f"{event.ticker} {reason_ru}",
            payload={
                **common,
                "signal_origin": "shadow_promoted",
                "reason_ru": reason_ru,
                **extra_payload,
            },
        )

    def _candidate_evening_thin_dislocation(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if state.main_vwap_volume <= 0 or not state.five_minute_bars:
            return None
        if EVENING_DISLOCATION_CAL.equities_only and event.class_code.strip().upper() != "TQBR":
            return None
        sp = self._latest_orderbook_spread_bps(state)
        if sp is not None and sp > EVENING_DISLOCATION_CAL.max_entry_spread_bps:
            return None
        bar = state.five_minute_bars[-1]
        main_vwap = state.main_vwap_notional / state.main_vwap_volume
        sig = detect_evening_thin_dislocation(
            ticker=event.instrument_id,
            at=bar.bucket_start,
            main_session_vwap=main_vwap,
            current_price=bar.close,
            min_dislocation_bps=EVENING_DISLOCATION_CAL.min_dislocation_bps,
        )
        if sig is None:
            return None
        is_long = sig.signal_type.endswith("_long")
        invalidation = bar.low * 0.996 if is_long else bar.high * 1.004
        return self._build_promoted_shadow_signal(
            event=event,
            state=state,
            cfg=cfg,
            source_event_type=source_event_type,
            signal_type=sig.signal_type,
            direction="long" if is_long else "short",
            bar=bar,
            metric_bps=sig.deviation_bps,
            baseline_bps=EVENING_DISLOCATION_CAL.min_dislocation_bps,
            invalidation_price=invalidation,
            target_price=main_vwap,
            reason_ru=sig.reason_ru,
            extra_payload={
                "main_session_vwap": round(main_vwap, 6),
                "deviation_bps": round(sig.deviation_bps, 2),
            },
            cooldown_seconds=14_400,
        )

    def _candidate_vwap_trend_pullback_short(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if event.class_code.strip().upper() != "SPBFUT":
            return None
        if state.main_vwap_volume <= 0 or len(state.five_minute_bars) < 7:
            return None
        sp = self._latest_orderbook_spread_bps(state)
        if sp is not None and sp > VWAP_PULLBACK_SHORT_CAL.max_entry_spread_bps:
            return None
        bars = list(state.five_minute_bars)
        bar = bars[-1]
        px_30m = bars[-7].close
        main_vwap = state.main_vwap_notional / state.main_vwap_volume
        sig = detect_vwap_trend_pullback_short(
            ticker=event.instrument_id,
            at=bar.bucket_start,
            is_futures=True,
            session_vwap=main_vwap,
            price_30m_ago=px_30m,
            current_price=bar.close,
            bar_falling=(bar.close < bar.open),
            min_prior_below_vwap_bps=VWAP_PULLBACK_SHORT_CAL.min_prior_below_vwap_bps,
            max_touch_band_bps=VWAP_PULLBACK_SHORT_CAL.max_touch_band_bps,
        )
        if sig is None:
            return None
        recent_low = min(b.low for b in bars[-7:])
        return self._build_promoted_shadow_signal(
            event=event,
            state=state,
            cfg=cfg,
            source_event_type=source_event_type,
            signal_type=sig.signal_type,
            direction="short",
            bar=bar,
            metric_bps=sig.metric_bps,
            baseline_bps=VWAP_PULLBACK_SHORT_CAL.min_prior_below_vwap_bps,
            invalidation_price=max(bar.high, main_vwap) * 1.003,
            target_price=min(recent_low, bar.close * 0.995),
            reason_ru=sig.reason_ru,
            extra_payload={
                "session_vwap": round(main_vwap, 6),
                "price_30m_ago": round(px_30m, 6),
                "metric_bps": round(sig.metric_bps, 2),
            },
            cooldown_seconds=21_600,
            window_seconds=1800,
        )

    def _candidate_prev_day_open_reversion(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if (
            state.prev_session_close is None
            or state.prev_session_close <= 0
            or state.prev_session_return_bps is None
            or not state.five_minute_bars
        ):
            return None
        sp = self._latest_orderbook_spread_bps(state)
        if sp is not None and sp > PREV_DAY_OPEN_REV_CAL.max_entry_spread_bps:
            return None
        bar = state.five_minute_bars[-1]
        is_fut = event.class_code.strip().upper() == "SPBFUT"
        sig = detect_prev_day_open_reversion(
            ticker=event.instrument_id,
            at=bar.bucket_start,
            is_futures=is_fut,
            prev_day_return_bps=state.prev_session_return_bps,
            current_price=bar.close,
            reference_price=state.prev_session_close,
            min_pump_bps=PREV_DAY_OPEN_REV_CAL.min_pump_bps,
            min_dump_bps=PREV_DAY_OPEN_REV_CAL.min_dump_bps,
        )
        if sig is None:
            return None
        is_long = sig.signal_type.endswith("_long")
        invalidation = bar.low * 0.995 if is_long else bar.high * 1.005
        target = bar.close * 1.006 if is_long else bar.close * 0.994
        baseline = PREV_DAY_OPEN_REV_CAL.min_dump_bps if is_long else PREV_DAY_OPEN_REV_CAL.min_pump_bps
        return self._build_promoted_shadow_signal(
            event=event,
            state=state,
            cfg=cfg,
            source_event_type=source_event_type,
            signal_type=sig.signal_type,
            direction="long" if is_long else "short",
            bar=bar,
            metric_bps=state.prev_session_return_bps,
            baseline_bps=baseline,
            invalidation_price=invalidation,
            target_price=target,
            reason_ru=sig.reason_ru,
            extra_payload={
                "prev_day_return_bps": round(state.prev_session_return_bps, 2),
                "prev_session_close": round(state.prev_session_close, 6),
            },
            cooldown_seconds=21_600,
        )

    def _candidate_oi_short_squeeze_fade(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if event.class_code.strip().upper() != "SPBFUT" or len(state.five_minute_bars) < 7:
            return None
        sp = self._latest_orderbook_spread_bps(state)
        if sp is not None and sp > OI_SQUEEZE_FADE_CAL.max_entry_spread_bps:
            return None
        bars = list(state.five_minute_bars)
        old = bars[-7]
        cur = bars[-1]
        if (
            old.close <= 0
            or cur.close <= 0
            or old.open_interest_close is None
            or old.open_interest_close <= 0
            or cur.open_interest_close is None
            or cur.open_interest_close <= 0
        ):
            return None
        price_mv_bps = ((cur.close - old.close) / old.close) * 10_000.0
        oi_chg_pct = (
            (cur.open_interest_close - old.open_interest_close)
            / old.open_interest_close
        ) * 100.0
        sig = detect_oi_short_squeeze_fade(
            ticker=event.instrument_id,
            at=cur.bucket_start,
            is_futures=True,
            price_move_30m_bps=price_mv_bps,
            oi_change_30m_pct=oi_chg_pct,
            current_price=cur.close,
            reference_price=old.close,
            min_price_move_bps=OI_SQUEEZE_FADE_CAL.min_price_move_bps,
            max_oi_drop_pct=OI_SQUEEZE_FADE_CAL.max_oi_drop_pct,
        )
        if sig is None:
            return None
        return self._build_promoted_shadow_signal(
            event=event,
            state=state,
            cfg=cfg,
            source_event_type=source_event_type,
            signal_type=sig.signal_type,
            direction="short",
            bar=cur,
            metric_bps=price_mv_bps,
            baseline_bps=OI_SQUEEZE_FADE_CAL.min_price_move_bps,
            invalidation_price=cur.high * 1.003,
            target_price=min(old.close, cur.close * 0.996),
            reason_ru=sig.reason_ru,
            extra_payload={
                "price_move_30m_bps": round(price_mv_bps, 2),
                "oi_change_30m_pct": round(oi_chg_pct, 3),
            },
            cooldown_seconds=OI_SQUEEZE_FADE_CAL.cooldown_minutes * 60,
            window_seconds=1800,
        )

    def _candidate_cross_asset_catchup(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not state.five_minute_bars:
            return None
        cur = state.five_minute_bars[-1]
        if not is_main_session_msk(cur.bucket_start):
            return None
        sp = self._latest_orderbook_spread_bps(state)
        for pairs, detector_fn, cal in (
            (GOLD_MINER_CATCHUP_PAIRS, detect_gold_miner_catchup, GOLD_MINER_CATCHUP_CAL),
            (ENERGY_FX_EXPORTER_PAIRS, detect_energy_fx_exporter_catchup, ENERGY_FX_CATCHUP_CAL),
        ):
            if sp is not None and sp > cal.max_entry_spread_bps:
                continue
            need = cal.lookback_bars_5m + 1
            if len(state.five_minute_bars) < need:
                continue
            f_bars = list(state.five_minute_bars)
            f_old = f_bars[-need]
            f_cur = f_bars[-1]
            if f_old.close <= 0 or f_cur.close <= 0:
                continue
            f_mv = ((f_cur.close - f_old.close) / f_old.close) * 10_000.0
            for leader_key, follower_key in pairs:
                if follower_key != event.instrument_id:
                    continue
                leader_state = self._states.get(leader_key)
                if leader_state is None or len(leader_state.five_minute_bars) < need:
                    continue
                l_bars = list(leader_state.five_minute_bars)
                l_old = l_bars[-need]
                l_cur = l_bars[-1]
                if abs((f_cur.bucket_start - l_cur.bucket_start).total_seconds()) > 900:
                    continue
                if l_old.close <= 0 or l_cur.close <= 0:
                    continue
                l_mv = ((l_cur.close - l_old.close) / l_old.close) * 10_000.0
                avg_vol = fmean(b.volume for b in l_bars[-cal.lookback_bars_5m :])
                vol_ratio = (l_cur.volume / avg_vol) if avg_vol > 0 else 1.0
                sig = detector_fn(
                    leader_ticker=leader_key,
                    follower_ticker=follower_key,
                    leader_move_bps=l_mv,
                    follower_move_bps=f_mv,
                    leader_volume_ratio=vol_ratio,
                    min_leader_move_bps=cal.min_leader_move_bps,
                    min_volume_ratio=cal.min_volume_ratio,
                    min_lag_bps=cal.min_lag_bps,
                )
                if sig is None:
                    continue
                is_long = sig.signal_type.endswith("_long")
                move_frac = max(0.004, min(0.012, abs(sig.lag_bps) / 10_000.0 * 0.65))
                target = f_cur.close * (1.0 + move_frac) if is_long else f_cur.close * (1.0 - move_frac)
                invalidation = f_cur.low * 0.995 if is_long else f_cur.high * 1.005
                leader_ticker = leader_key.split("_", maxsplit=1)[0]
                dir_word = "вырос" if l_mv >= 0 else "снизился"
                reason_ru = (
                    f"Лидер {leader_ticker} {dir_word} на {abs(l_mv):.0f} б.п., "
                    f"{event.ticker} отстал на {abs(sig.lag_bps):.0f} б.п. (объём ×{vol_ratio:.1f})"
                )
                return self._build_promoted_shadow_signal(
                    event=event,
                    state=state,
                    cfg=cfg,
                    source_event_type=source_event_type,
                    signal_type=sig.signal_type,
                    direction="long" if is_long else "short",
                    bar=f_cur,
                    metric_bps=sig.lag_bps,
                    baseline_bps=cal.min_lag_bps,
                    invalidation_price=invalidation,
                    target_price=target,
                    reason_ru=reason_ru,
                    extra_payload={
                        "leader_ticker": leader_ticker,
                        "leader_move_bps": round(l_mv, 1),
                        "follower_move_bps": round(f_mv, 1),
                        "lag_bps": round(sig.lag_bps, 1),
                    },
                    cooldown_seconds=cal.cooldown_minutes * 60,
                    volume_ratio=vol_ratio,
                    window_seconds=cal.lookback_minutes * 60,
                )
        return None

    def _get_cross_venue_provider(self) -> Callable[..., Any] | None:
        if not self._cross_venue_provider_initialized:
            self._cross_venue_provider_initialized = True
            enabled = os.getenv("CROSS_VENUE_LIVE_DETECTOR_ENABLED", "true").lower() in {
                "1",
                "true",
                "yes",
            }
            has_redis_env = any(
                bool(os.getenv(k)) for k in ("REDIS_URL", "REDIS_URL_FILE", "REDIS_HOST")
            )
            if enabled and has_redis_env:
                with contextlib.suppress(Exception):
                    from .services.cross_venue_context import (
                        RedisCrossVenueContextProvider,
                    )

                    self._cross_venue_provider = RedisCrossVenueContextProvider()
        return self._cross_venue_provider

    def _candidate_cross_venue_arbitrage(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
        *,
        source_event_type: str,
    ) -> TriggerSignal | None:
        if not is_cross_venue_local_ticker(event.ticker) or not state.five_minute_bars:
            return None
        provider = self._get_cross_venue_provider()
        if provider is None:
            return None
        bar = state.five_minute_bars[-1]
        if bar.close <= 0:
            return None
        try:
            weekend = classify_moex_session_phase(event.source_time) in (
                MoexSessionPhase.CLOSED,
                MoexSessionPhase.WEEKEND_THIN,
            )
            ctx = provider(event.source_time, weekend=weekend)
            if ctx is None or not ctx.quotes:
                return None
            base = event.ticker.strip().upper().split("_", maxsplit=1)[0]
            key = f"{base}_{event.class_code.strip().upper()}"
            prices = dict(ctx.moex_prices)
            prices[key] = {**(prices.get(key) or {}), "last": bar.close}
            sigs = collect_cross_venue_shadow_signals(
                ctx.quotes,
                prices,
                now_utc=event.source_time,
                basis_stats=ctx.basis_stats,
                weekend_only=weekend,
                active_tier1_news_tickers=ctx.tier1_news_tickers,
            )
            chosen = next(
                (s for s in sigs if s.ticker.upper().split("_", maxsplit=1)[0] == base),
                None,
            )
        except Exception:
            return None
        if chosen is None:
            return None
        ref_sig: tuple[str, str, float] | None = None
        if chosen.signal_type in FROZEN_REF_GUARD_SIGNAL_TYPES:
            ref_sig = build_cross_venue_ref_signature(
                chosen.external_symbol, chosen.anchor_price, event.source_time
            )
            if self._last_cross_venue_ref.get((chosen.signal_type, base)) == ref_sig:
                return None
        is_long = chosen.signal_type.endswith("_long")
        gap = abs(chosen.basis_bps) / 10_000.0
        target_frac = min(0.015, max(0.003, 0.6 * gap))
        stop_frac = min(0.02, max(0.004, 0.5 * gap))
        target = bar.close * (1.0 + target_frac) if is_long else bar.close * (1.0 - target_frac)
        invalidation = bar.close * (1.0 - stop_frac) if is_long else bar.close * (1.0 + stop_frac)
        sig = self._build_promoted_shadow_signal(
            event=event,
            state=state,
            cfg=cfg,
            source_event_type=source_event_type,
            signal_type=chosen.signal_type,
            direction="long" if is_long else "short",
            bar=bar,
            metric_bps=chosen.basis_bps,
            baseline_bps=25.0,
            invalidation_price=invalidation,
            target_price=target,
            reason_ru=chosen.reason_ru,
            extra_payload={
                "cross_venue": True,
                "external_venue": chosen.venue,
                "external_symbol": chosen.external_symbol,
                "anchor_price": chosen.anchor_price,
                "basis_bps": chosen.basis_bps,
            },
            cooldown_seconds=3600,
            window_seconds=300,
        )
        if sig is not None and ref_sig is not None:
            self._last_cross_venue_ref[(chosen.signal_type, base)] = ref_sig
        return sig

    def _process_candle_event(
        self,
        event: NormalizedEvent,
        state: InstrumentState,
        cfg: DetectorSettings,
    ) -> list[TriggerSignal]:
        o = quotation_to_float(event.payload.get("open"))
        h = quotation_to_float(event.payload.get("high"))
        low = quotation_to_float(event.payload.get("low"))
        close = quotation_to_float(event.payload.get("close"))
        signals: list[TriggerSignal] = []

        if (
            self._any_five_minute_pattern_enabled(cfg)
            and state.active_five_minute_bar is None
            and o is not None
            and h is not None
            and low is not None
            and close is not None
            and o > 0
            and low > 0
            and close > 0
            and h >= low
        ):
            vol = max(0.0, float(event.payload.get("volume", 0.0) or 0.0))
            lot = max(1, int(event.lot or 0))
            bucket = align_bar_bucket(event.source_time, cfg.bull_trap_bar_seconds)
            signed_est = (
                -vol * 0.5 if close < o else (vol * 0.5 if close > o else 0.0)
            )
            raw_delta = event.payload.get("signed_delta_qty")
            if raw_delta is not None:
                with contextlib.suppress(TypeError, ValueError):
                    signed_est = float(raw_delta)
            trades_cnt = max(
                1,
                int(
                    event.payload.get("trades", cfg.bull_trap_min_bar_trades)
                    or cfg.bull_trap_min_bar_trades
                ),
            )
            oi_o = event.payload.get("open_interest_open", state.latest_stream_open_interest)
            oi_c = event.payload.get("open_interest_close", state.latest_stream_open_interest)
            bar = FiveMinuteBar(
                bucket_start=bucket,
                open=o,
                high=h,
                low=low,
                close=close,
                volume=vol,
                notional=close * vol * lot,
                signed_delta_qty=signed_est,
                trade_count=trades_cnt,
                open_interest_open=float(oi_o) if oi_o is not None else None,
                open_interest_close=float(oi_c) if oi_c is not None else None,
            )
            if (
                state.five_minute_bars
                and state.five_minute_bars[-1].bucket_start == bucket
            ):
                state.five_minute_bars[-1] = bar
            elif (
                not state.five_minute_bars
                or bucket > state.five_minute_bars[-1].bucket_start
            ):
                self._record_closed_five_minute_bar(state, bar)
            signals.extend(
                self._evaluate_five_minute_patterns(
                    event, state, cfg, source_event_type="candle"
                )
            )

        if cfg.candle_range_zscore_threshold <= 0:
            return signals
        if o is None or h is None or low is None or o <= 0:
            return signals
        range_bps = (h - low) / o * 10_000.0
        signals.extend(
            self._maybe_emit_from_history(
                event=event,
                state=state,
                cfg=cfg,
                signal_type="candle_range_spike",
                source_event_type="candle",
                history=state.candle_range_history,
                threshold=cfg.candle_range_zscore_threshold,
                value=range_bps,
                baseline_label="candle range bps",
                window_seconds=int(cfg.trade_window_seconds),
                summary_template=(
                    "{ticker} candle range {metric:.1f} bps vs baseline {baseline:.1f} "
                    "(z={z_score:.2f})."
                ),
                payload_extra={
                    "open": o,
                    "high": h,
                    "low": low,
                    "close": close,
                    "range_bps": range_bps,
                    "range_pct": range_bps / 100.0,
                },
            )
        )
        state.candle_range_history.append(range_bps)
        self._trim_histories(state, cfg)
        return signals

    def _maybe_lead_lag(
        self, event: NormalizedEvent, cfg: DetectorSettings
    ) -> list[TriggerSignal]:
        if not cfg.lead_lag_enabled or not self._lead_lag_pairs:
            return []
        if event.event_type not in {"trade", "last_price", "orderbook"}:
            return []
        signals: list[TriggerSignal] = []
        window = timedelta(seconds=max(5, cfg.lead_lag_window_seconds))
        for leader_id, follower_id in self._lead_lag_pairs:
            if event.instrument_id != follower_id:
                continue
            leader_ring = self._mid_track.get(leader_id)
            follower_ring = self._mid_track.get(follower_id)
            if not leader_ring or not follower_ring:
                continue
            now = event.source_time
            leader_move = _range_bps_in_window(leader_ring, now, window)
            follower_move = _range_bps_in_window(follower_ring, now, window)
            leader_signed_move = _signed_move_bps_in_window(leader_ring, now, window)
            if (
                leader_move is None
                or follower_move is None
                or leader_signed_move is None
                or abs(leader_signed_move) <= 1e-12
            ):
                continue
            if leader_move < cfg.lead_lag_leader_move_bps:
                continue
            if follower_move > cfg.lead_lag_follower_max_bps:
                continue
            if not self._is_alert_ready(
                self._states[follower_id],
                "lead_lag_divergence",
                now,
                cfg,
            ):
                continue
            st = self._states[follower_id]
            st.last_alert_at["lead_lag_divergence"] = now
            signals.append(
                TriggerSignal(
                    signal_id=str(uuid4()),
                    detected_at=utc_now(),
                    instrument_id=follower_id,
                    ticker=event.ticker,
                    class_code=event.class_code,
                    alias=event.alias,
                    source_event_type=event.event_type,
                    signal_type="lead_lag_divergence",
                    severity=2,
                    metric_value=float(leader_move),
                    baseline_value=float(cfg.lead_lag_follower_max_bps),
                    z_score=float(follower_move),
                    window_seconds=cfg.lead_lag_window_seconds,
                    summary=(
                        f"{event.ticker} vs leader {leader_id}: leader range "
                        f"{leader_move:.1f} bps in {cfg.lead_lag_window_seconds}s "
                        f"while this leg moved {follower_move:.1f} bps."
                    ),
                    payload={
                        "leader_instrument_id": leader_id,
                        "follower_instrument_id": follower_id,
                        "leader_range_bps": leader_move,
                        "leader_signed_move_bps": leader_signed_move,
                        "follower_range_bps": follower_move,
                        "follower_expected_direction": (
                            "long" if leader_signed_move > 0 else "short"
                        ),
                    },
                )
            )
        return signals


def _sum_orderbook_depth(levels: list, n: int) -> float:
    total = 0.0
    for level in levels[: max(0, n)]:
        if isinstance(level, dict):
            total += float(level.get("quantity", 0.0))
    return total


def _range_bps_in_window(
    ring: deque[tuple[datetime, float]],
    now: datetime,
    window: timedelta,
) -> float | None:
    if not ring:
        return None
    start = now - window
    prices = [px for ts, px in ring if start <= ts <= now]
    if len(prices) < 2:
        return None
    lo, hi = min(prices), max(prices)
    mid = (lo + hi) / 2.0
    if mid <= 0:
        return None
    return (hi - lo) / mid * 10_000.0


def _signed_move_bps_in_window(
    ring: deque[tuple[datetime, float]],
    now: datetime,
    window: timedelta,
) -> float | None:
    start = now - window
    prices = [px for ts, px in ring if start <= ts <= now]
    if len(prices) < 2 or prices[0] <= 0:
        return None
    return ((prices[-1] - prices[0]) / prices[0]) * 10_000.0


def _realized_volatility_bps(
    ring: deque[tuple[datetime, float]],
) -> float | None:
    """Realized path volatility as sqrt(sum of squared simple returns)."""
    prices = [price for _, price in ring if price > 0 and math.isfinite(price)]
    if len(prices) < 3:
        return None
    returns = [
        ((current / previous) - 1.0) * 10_000.0
        for previous, current in pairwise(prices)
    ]
    return math.sqrt(sum(value * value for value in returns))


def _severity_from_z_score(z_score: float) -> int:
    if z_score >= 6:
        return 3
    if z_score >= 4:
        return 2
    return 1


def _optional_bool(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        t = value.strip().lower()
        if t in {"true", "1", "yes"}:
            return True
        if t in {"false", "0", "no"}:
            return False
    return None


def _z_score(history: Iterable[float], value: float) -> tuple[float, float]:
    samples = list(history)
    baseline = fmean(samples)
    variance = fmean((sample - baseline) ** 2 for sample in samples)
    std = math.sqrt(variance)
    if std <= 1e-12:
        return baseline, 999.0 if value > baseline else 0.0
    z_score = (value - baseline) / std
    return baseline, z_score


def _signed_quantity_from_trade_payload(
    payload: dict,
    *,
    quantity: float,
) -> float:
    raw_direction = payload.get("direction")
    if isinstance(raw_direction, str):
        text = raw_direction.strip().upper()
        if text in {"TRADE_DIRECTION_BUY", "BUY"}:
            return quantity
        if text in {"TRADE_DIRECTION_SELL", "SELL"}:
            return -quantity
        return 0.0
    if isinstance(raw_direction, int):
        if raw_direction == 1:
            return quantity
        if raw_direction == 2:
            return -quantity
    return 0.0
