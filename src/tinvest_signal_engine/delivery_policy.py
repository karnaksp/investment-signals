"""Notification delivery policy for enriched detector signals."""

from __future__ import annotations

import json
import logging
import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .domain.daily_positions import REPORT_SIGNAL_TYPE
from .domain.detector_overrides_control import (
    merge_manual_overrides,
    normalize_override_map,
    resolve_detector_effective_state,
)
from .domain.indicators import FIVE_MINUTE_PATTERN_SIGNAL_TYPES
from .domain.indicators.cross_venue_arbitrage import (
    ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES,
)
from .domain.indicators.wave2_patterns import (
    is_global_future_ticker,
    is_us_session_linked_ticker,
)
from .domain.session_open import SESSION_SIGNAL_TYPES
from .domain.shadow_evaluation import (
    is_quiet_hours_msk,
    is_thin_session_blocked_signal,
    resolve_effective_shadow_mode,
)
from .domain.shadow_live_bridge import SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES
from .serialization import utc_now

if TYPE_CHECKING:
    from collections.abc import Callable

    from .config import RuntimeSettings
    from .models import TriggerSignal

POLICY_VERSION = "delivery_v9"
DELIVERY_DELIVERED = "delivered"
DELIVERY_SUPPRESSED = "suppressed"
logger = logging.getLogger(__name__)

_NOTIONAL_DELIVERY_RULE = "signal_notional_gte_configured_threshold"

_FUTURES_CURVE_TYPES = {
    "calendar_spread_dislocation", "roll_migration_anomaly", "futures_curve_kink",
    "term_premium_shock", "futures_basis_momentum",
}

_ALWAYS_TYPES = {"trading_status_changed", "market_access_changed"}
INFORMATIONAL_NOTIFICATION_TYPES = SESSION_SIGNAL_TYPES | _ALWAYS_TYPES | {
    REPORT_SIGNAL_TYPE, "premarket_briefing",
}
MINIMUM_TRADING_NOTIONAL_RUB = 100_000_000.0
GLOBAL_FUTURES_MIN_NOTIONAL_RUB = 40_000_000.0
GLOBAL_FUTURES_FIVE_MINUTE_PATTERN_MIN_NOTIONAL_RUB = 40_000_000.0
# Per-root turnover floors for liquid MOEX futures (calibrated on 14d live SPBFUT percentiles)
# so normal intraday chop stays out of Telegram while genuine volume impulses pass.
LIQUID_FUTURES_ROOT_MIN_NOTIONAL_RUB: dict[str, float] = {
    "MX": 500_000_000.0,
    "SI": 500_000_000.0,
    "CR": 450_000_000.0,
    "GD": 350_000_000.0,
    "NG": 250_000_000.0,
    "SV": 150_000_000.0,
    "EU": 150_000_000.0,
    "RI": 150_000_000.0,
    "BR": 150_000_000.0,
    "NA": 100_000_000.0,
}


def _resolve_futures_notional_root(
    ticker: str | None, class_code: str | None = None
) -> str:
    if not ticker or (class_code or "").strip().upper() == "TQBR":
        return ""
    clean = ticker.strip().upper().split("_", maxsplit=1)[0]
    if len(clean) == 4 and clean[2] in "FGHJKMNQUVXZ" and clean[3].isdigit():
        return clean[:2]
    return ""
def _is_crypto_futures_ticker(ticker: str | None) -> bool:
    if not ticker:
        return False
    clean = ticker.strip().upper().split("_", maxsplit=1)[0]
    return clean in {
        "BTCUSDF",
        "ETHUSDF",
        "SOLUSDF",
        "BTCUSDPERPA",
        "ETHUSDPERPA",
        "SOLUSDPERPA",
    } or clean.startswith(("BTCUSD", "ETHUSD", "SOLUSD"))


BULL_TRAP_SHORT_MIN_NOTIONAL_RUB = 100_000_000.0
FIVE_MINUTE_PATTERN_MIN_NOTIONAL_RUB = BULL_TRAP_SHORT_MIN_NOTIONAL_RUB
PROMOTED_SHADOW_MIN_NOTIONAL_RUB = 15_000_000.0
CROSS_VENUE_PROMOTED_MIN_NOTIONAL_RUB = 15_000_000.0
CRYPTO_FUTURES_PROMOTED_MIN_NOTIONAL_RUB = 250_000.0
PROMOTED_SHADOW_SIGNAL_TYPES: frozenset[str] = (
    frozenset(
        {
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
        }
    )
    | ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES
    | SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES
)
_CALIBRATED_SIGNAL_MIN_FLOOR_RUB: dict[str, float] = {
    **dict.fromkeys(FIVE_MINUTE_PATTERN_SIGNAL_TYPES, FIVE_MINUTE_PATTERN_MIN_NOTIONAL_RUB),
    **dict.fromkeys(PROMOTED_SHADOW_SIGNAL_TYPES, PROMOTED_SHADOW_MIN_NOTIONAL_RUB),
    **dict.fromkeys(ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES, CROSS_VENUE_PROMOTED_MIN_NOTIONAL_RUB),
}
_COMBO_TYPES = {"microstructure_combo_long", "microstructure_combo_short"}
_LARGE_TRADE_TYPES = {"large_trade_print"}
_VALIDATED_LONG_HORIZON_TYPES = {"bond_maturity_convergence"}
_ACTIVITY_CONTEXT_TYPES = {
    "volume_spike",
    "trade_rate_spike",
    "microstructure_combo_long",
    "microstructure_combo_short",
}
_MOMENTUM_TYPES = {"volume_spike", "trade_rate_spike", "price_jump"}
_LIQUIDITY_TYPES = {"spread_widening", "orderbook_imbalance"}
_NOISE_SUPPRESSED_ADMIN_ONLY_TYPES = {
    "obi_dynamics",
    "orderbook_imbalance",
    "spread_widening",
    "liquidity_vacuum",
}
_REALTIME_ROLLOUT_TYPES = {
    "confirmed_impulse_long",
    "confirmed_impulse_short",
    *FIVE_MINUTE_PATTERN_SIGNAL_TYPES,
    "futures_positioning",
    "open_interest_spike",
    "aggressive_trade_burst",
}
_EXPERIMENTAL_ADMIN_ONLY_TYPES = {
    "candle_range_spike",
    "lead_lag_divergence",
}


def _is_natural_gas_ticker(ticker: str | None) -> bool:
    clean = (ticker or "").strip().upper()
    return clean.startswith(("NG", "NR"))


def _is_main_session_msk(at_utc: datetime) -> bool:
    """Return True during active MOEX weekday session (10:00-19:00 MSK)."""
    ref = at_utc.replace(tzinfo=UTC) if at_utc.tzinfo is None else at_utc.astimezone(UTC)
    msk = ref + timedelta(hours=3)
    return msk.weekday() < 5 and 10 <= msk.hour < 19


@dataclass(frozen=True)
class DeliveryDecision:
    status: str
    reason: str
    rule: str
    delivered_at: datetime | None = None
    channel: str | None = None

    @property
    def should_send(self) -> bool:
        return self.status == DELIVERY_DELIVERED


class DeliveryNotionalThresholds:
    """Hot-reloaded external-delivery turnover thresholds.

    Thresholds may be specialized by market class and may read a signal-specific
    payload field. Trading signals always require at least 100 million rubles.
    Invalid runtime files never replace the last known-good policy.
    """

    def __init__(self, settings: RuntimeSettings) -> None:
        configured_default = float(settings.signal_delivery_default_min_notional_rub)
        self._fallback_default = (
            configured_default
            if math.isfinite(configured_default) and configured_default >= 0.0
            else MINIMUM_TRADING_NOTIONAL_RUB
        )
        self._default = self._fallback_default
        self._overrides: dict[str, float] = {}
        self._class_overrides: dict[tuple[str, str], float] = {}
        self._notional_fields: dict[str, str] = {}
        self._global_futures_default: float = GLOBAL_FUTURES_MIN_NOTIONAL_RUB
        self._global_futures_overrides: dict[str, float] = {}
        self._ticker_root_overrides: dict[str, float] = dict(
            LIQUID_FUTURES_ROOT_MIN_NOTIONAL_RUB
        )
        self._path = Path(settings.signal_delivery_notional_policy_path)
        self._reload_interval = max(0.0, float(settings.config_reload_interval_seconds))
        self._last_poll = 0.0
        self._loaded_mtime_ns: int | None = None
        self.refresh(force=True)

    def refresh(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_poll < self._reload_interval:
            return
        self._last_poll = now
        try:
            mtime_ns = self._path.stat().st_mtime_ns
        except FileNotFoundError:
            if self._loaded_mtime_ns is not None:
                self._default = self._fallback_default
                self._overrides = {}
                self._class_overrides = {}
                self._notional_fields = {}
                self._global_futures_default = GLOBAL_FUTURES_MIN_NOTIONAL_RUB
                self._global_futures_overrides = {}
                self._ticker_root_overrides = dict(
                    LIQUID_FUTURES_ROOT_MIN_NOTIONAL_RUB
                )
                self._loaded_mtime_ns = None
            return
        except OSError:
            logger.exception("Failed to stat delivery notional policy")
            return
        if not force and mtime_ns == self._loaded_mtime_ns:
            return
        def _parse_policy_document(
            raw: object,
        ) -> tuple[
            float,
            dict[str, float],
            dict[tuple[str, str], float],
            dict[str, str],
            float,
            dict[str, float],
            dict[str, float],
        ]:
            if not isinstance(raw, dict):
                raise ValueError("delivery notional policy must be an object")
            default = _nonnegative_finite_number(
                raw.get("default_min_notional_rub"),
                field="default_min_notional_rub",
            )
            overrides_raw = raw.get("signal_min_notional_rub", {})
            if not isinstance(overrides_raw, dict):
                raise ValueError("signal_min_notional_rub must be an object")
            overrides = {
                str(signal_type).strip(): _nonnegative_finite_number(
                    value, field=f"signal_min_notional_rub.{signal_type}"
                )
                for signal_type, value in overrides_raw.items()
                if str(signal_type).strip()
            }
            class_overrides_raw = raw.get("class_signal_min_notional_rub", {})
            if not isinstance(class_overrides_raw, dict):
                raise ValueError("class_signal_min_notional_rub must be an object")
            class_overrides: dict[tuple[str, str], float] = {}
            for class_code, signal_overrides_raw in class_overrides_raw.items():
                normalized_class_code = str(class_code).strip().upper()
                if not normalized_class_code:
                    continue
                if not isinstance(signal_overrides_raw, dict):
                    raise ValueError(
                        f"class_signal_min_notional_rub.{class_code} must be an object"
                    )
                for signal_type, value in signal_overrides_raw.items():
                    normalized_signal_type = str(signal_type).strip()
                    if not normalized_signal_type:
                        continue
                    class_overrides[
                        (normalized_class_code, normalized_signal_type)
                    ] = _nonnegative_finite_number(
                        value,
                        field=(
                            "class_signal_min_notional_rub."
                            f"{class_code}.{signal_type}"
                        ),
                    )
            notional_fields_raw = raw.get("signal_notional_field", {})
            if not isinstance(notional_fields_raw, dict):
                raise ValueError("signal_notional_field must be an object")
            notional_fields: dict[str, str] = {}
            for signal_type, field_name in notional_fields_raw.items():
                normalized_signal_type = str(signal_type).strip()
                normalized_field_name = str(field_name).strip()
                if not normalized_signal_type:
                    continue
                if not normalized_field_name:
                    raise ValueError(
                        f"signal_notional_field.{signal_type} must be non-empty"
                    )
                notional_fields[normalized_signal_type] = normalized_field_name
            global_default_raw = raw.get("global_futures_min_notional_rub")
            if global_default_raw is None:
                global_futures_default = GLOBAL_FUTURES_MIN_NOTIONAL_RUB
            else:
                global_futures_default = _nonnegative_finite_number(
                    global_default_raw,
                    field="global_futures_min_notional_rub",
                )
            global_overrides_raw = raw.get("global_futures_signal_min_notional_rub")
            if global_overrides_raw is None:
                global_futures_overrides: dict[str, float] = {}
            elif not isinstance(global_overrides_raw, dict):
                raise ValueError(
                    "global_futures_signal_min_notional_rub must be an object"
                )
            else:
                global_futures_overrides = {
                    str(signal_type).strip(): _nonnegative_finite_number(
                        value,
                        field=f"global_futures_signal_min_notional_rub.{signal_type}",
                    )
                    for signal_type, value in global_overrides_raw.items()
                    if str(signal_type).strip()
                }
            root_overrides_raw = raw.get("ticker_root_min_notional_rub")
            if root_overrides_raw is None:
                ticker_root_overrides = dict(LIQUID_FUTURES_ROOT_MIN_NOTIONAL_RUB)
            elif not isinstance(root_overrides_raw, dict):
                raise ValueError("ticker_root_min_notional_rub must be an object")
            else:
                ticker_root_overrides = {
                    str(root).strip().upper(): _nonnegative_finite_number(
                        value,
                        field=f"ticker_root_min_notional_rub.{root}",
                    )
                    for root, value in root_overrides_raw.items()
                    if str(root).strip()
                }
            return (
                default,
                overrides,
                class_overrides,
                notional_fields,
                global_futures_default,
                global_futures_overrides,
                ticker_root_overrides,
            )

        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
            (
                default,
                overrides,
                class_overrides,
                notional_fields,
                global_futures_default,
                global_futures_overrides,
                ticker_root_overrides,
            ) = _parse_policy_document(raw)
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            logger.exception("Ignored invalid delivery notional policy")
            return
        self._default = default
        self._overrides = overrides
        self._class_overrides = class_overrides
        self._notional_fields = notional_fields
        self._global_futures_default = global_futures_default
        self._global_futures_overrides = global_futures_overrides
        self._ticker_root_overrides = ticker_root_overrides
        self._loaded_mtime_ns = mtime_ns

    def minimum_for(
        self,
        signal_type: str,
        class_code: str | None = None,
        *,
        ticker: str | None = None,
        is_shadow_promoted: bool = False,
    ) -> float:
        self.refresh()
        if signal_type in INFORMATIONAL_NOTIFICATION_TYPES or signal_type in _VALIDATED_LONG_HORIZON_TYPES:
            return 0.0
        root_floor = 0.0
        if ticker and self._ticker_root_overrides:
            clean_ticker = ticker.strip().upper().split("_", maxsplit=1)[0]
            if clean_ticker in self._ticker_root_overrides:
                root_floor = self._ticker_root_overrides[clean_ticker]
            else:
                fut_root = _resolve_futures_notional_root(ticker, class_code)
                if fut_root and fut_root in self._ticker_root_overrides:
                    root_floor = self._ticker_root_overrides[fut_root]
        if signal_type in PROMOTED_SHADOW_SIGNAL_TYPES or is_shadow_promoted:
            if _is_crypto_futures_ticker(ticker):
                floor = CRYPTO_FUTURES_PROMOTED_MIN_NOTIONAL_RUB
            else:
                floor = _CALIBRATED_SIGNAL_MIN_FLOOR_RUB.get(
                    signal_type, PROMOTED_SHADOW_MIN_NOTIONAL_RUB
                )
            override = self._overrides.get(signal_type)
            base_min = max(floor, override) if override is not None else floor
            return base_min
        if ticker and is_global_future_ticker(ticker, class_code or ""):
            global_floor = (
                GLOBAL_FUTURES_FIVE_MINUTE_PATTERN_MIN_NOTIONAL_RUB
                if signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES
                else GLOBAL_FUTURES_MIN_NOTIONAL_RUB
            )
            if signal_type in self._global_futures_overrides:
                base_min = max(global_floor, self._global_futures_overrides[signal_type])
            elif signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES:
                base_min = global_floor
            else:
                base_min = max(global_floor, self._global_futures_default)
            return max(base_min, root_floor)
        floor = _CALIBRATED_SIGNAL_MIN_FLOOR_RUB.get(
            signal_type, MINIMUM_TRADING_NOTIONAL_RUB
        )
        normalized_class_code = (class_code or "").strip().upper()
        if normalized_class_code:
            class_override = self._class_overrides.get(
                (normalized_class_code, signal_type)
            )
            if class_override is not None:
                return max(floor, class_override, root_floor)
        return max(floor, self._overrides.get(signal_type, self._default), root_floor)

    def field_for(self, signal_type: str) -> str:
        self.refresh()
        return self._notional_fields.get(signal_type, "window_notional")

    def observed_for(self, signal_type: str, payload_or_notional: object) -> object:
        if isinstance(payload_or_notional, dict):
            return payload_or_notional.get(self.field_for(signal_type))
        return payload_or_notional

    def allows(
        self,
        signal_type: str,
        payload_or_notional: object,
        *,
        class_code: str | None = None,
        ticker: str | None = None,
    ) -> bool:
        is_shadow_promoted = (
            isinstance(payload_or_notional, dict)
            and str(payload_or_notional.get("signal_origin") or "").strip().lower()
            == "shadow_promoted"
        )
        minimum = self.minimum_for(
            signal_type,
            class_code,
            ticker=ticker,
            is_shadow_promoted=is_shadow_promoted,
        )
        if minimum <= 0.0:
            return True
        observed = _finite_number_or_nan(
            self.observed_for(signal_type, payload_or_notional)
        )
        return math.isfinite(observed) and observed >= minimum


class DeliveryPolicy:
    """Stateful delivery gate for Telegram/webhook notifications.

    The detector still stores every enriched signal. This policy only decides
    whether a saved signal should also be sent to external notification sinks.
    """

    def __init__(
        self,
        settings: RuntimeSettings,
        *,
        delivered_count_since: Callable[[datetime, str | None, str | None], int]
        | None = None,
        shadow_policy_provider: Callable[[], tuple[dict[str, Any], dict[str, str]]]
        | None = None,
    ):
        self.enabled = bool(settings.signal_delivery_enabled)
        legacy_floor = settings.signal_min_quality_score
        configured_floor = settings.signal_delivery_min_quality
        if (
            legacy_floor is not None
            and settings.signal_delivery_min_quality_raw is None
        ):
            configured_floor = legacy_floor
        self.min_quality = max(0, int(configured_floor))
        self.max_per_hour = max(0, int(settings.signal_delivery_max_per_hour))
        self.instrument_cooldown = max(
            0, int(settings.signal_delivery_instrument_cooldown_seconds)
        )
        self._delivered_count_since = delivered_count_since
        self._shadow_policy_provider = shadow_policy_provider
        self._quiet_hours = settings.quiet_hours_policy
        self._redis_url = getattr(settings, "redis_url", "") or ""
        self._force_shadow_types: frozenset[str] = frozenset(
            getattr(settings, "signal_delivery_force_shadow_types", ()) or ()
        )
        self._promote_shadow_types: frozenset[str] = frozenset(
            getattr(settings, "signal_delivery_promote_shadow_types", ()) or ()
        )
        self._quiet_hours_blocked_types: frozenset[str] = frozenset(
            getattr(settings, "signal_delivery_quiet_hours_blocked_types", ()) or ()
        )
        self._quiet_hours_msk_start: int = int(
            getattr(settings, "signal_delivery_quiet_hours_msk_start", 0)
        )
        self._quiet_hours_msk_end: int = int(
            getattr(settings, "signal_delivery_quiet_hours_msk_end", 7)
        )
        self._shadow_policy_cache: tuple[float, dict[str, Any], dict[str, str]] | None = None
        self._shadow_policy_ttl_seconds = 60.0
        self._type_rules = _parse_type_rules(settings.signal_delivery_type_rules_json)
        self.notional_thresholds = DeliveryNotionalThresholds(settings)
        self._recent_activity: dict[str, deque[tuple[datetime, str]]] = defaultdict(
            deque
        )
        self._recent_deliveries: deque[datetime] = deque()
        self._recent_curve_deliveries: deque[datetime] = deque()
        self._last_instrument_delivery: dict[str, datetime] = {}
        self._last_obi_delivery: dict[str, datetime] = {}
        self._last_futures_positioning_delivery: dict[str, datetime] = {}
        self._last_primary_delivery: dict[str, datetime] = {}
        self._last_status_delivery: dict[tuple[str, str], datetime] = {}

    def apply(self, signal: TriggerSignal) -> TriggerSignal:
        now = signal.detected_at or utc_now()
        self._record_activity_context(signal, now)
        decision = self.decide(signal, now=now)
        return self._annotate(signal, decision)

    def suppress(
        self,
        signal: TriggerSignal,
        *,
        reason_code: str,
        rule: str,
        metadata: dict[str, object] | None = None,
    ) -> TriggerSignal:
        """Suppress without mutating cooldown, rate-limit, or context state."""
        decision = DeliveryDecision(
            status=DELIVERY_SUPPRESSED,
            reason=reason_code,
            rule=rule,
            channel="admin_only",
        )
        return self._annotate(signal, decision, metadata=metadata)

    def _annotate(
        self,
        signal: TriggerSignal,
        decision: DeliveryDecision,
        *,
        metadata: dict[str, object] | None = None,
    ) -> TriggerSignal:
        notional_field = self.notional_thresholds.field_for(signal.signal_type)
        raw_impact = signal.payload.get("impact_score")
        impact_score = (
            int(raw_impact)
            if isinstance(raw_impact, (int, float)) and not isinstance(raw_impact, bool)
            else None
        )
        raw_prio = signal.payload.get("priority")
        priority_hint = str(raw_prio).strip() if raw_prio is not None else None
        disable_notification = (
            self._quiet_hours.should_disable_notification(
                signal_type=signal.signal_type,
                at_utc=signal.detected_at or utc_now(),
                impact_score=impact_score,
                priority=priority_hint,
            )
            if decision.should_send
            else False
        )
        payload = {
            **signal.payload,
            "delivery_status": decision.status,
            "delivery_reason": decision.reason,
            "delivery_reason_code": decision.reason,
            "delivery_rule": decision.rule,
            "delivery_policy_version": POLICY_VERSION,
            "delivery_priority": self._priority(signal, decision),
            "delivery_channel": self._channel(decision),
            "disable_notification": disable_notification,
            "delivery_explanation_ru": self._explanation_ru(decision),
            "delivery_min_notional_rub": self.notional_thresholds.minimum_for(
                signal.signal_type, signal.class_code, ticker=signal.ticker
            ),
            "delivery_notional_field": notional_field,
            "delivery_observed_notional_rub": _finite_number_or_none(
                self.notional_thresholds.observed_for(
                    signal.signal_type, signal.payload
                )
            ),
            "delivered_at": (
                decision.delivered_at.isoformat()
                if decision.delivered_at is not None
                else None
            ),
            **(metadata or {}),
        }
        return replace(signal, payload=payload)

    def decide(
        self, signal: TriggerSignal, *, now: datetime | None = None
    ) -> DeliveryDecision:
        ts = now or signal.detected_at or utc_now()
        if not self.enabled:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="delivery_disabled",
                rule="global_disabled",
            )

        if signal.signal_type in {"us_judas_long", "us_judas_short"} and not is_us_session_linked_ticker(
            signal.ticker, signal.class_code
        ):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="us_session_unlinked_instrument",
                rule="session_venue_relevance",
            )

        candidate = self._candidate_decision(signal, ts)
        if not candidate.should_send:
            return candidate

        if signal.signal_type in self._quiet_hours_blocked_types and is_quiet_hours_msk(
            ts,
            start_hour_msk=self._quiet_hours_msk_start,
            end_hour_msk=self._quiet_hours_msk_end,
        ):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="quiet_hours_msk_blocked",
                rule="quiet_hours_msk_guard_v1",
                channel="admin_only",
            )

        cooled = self._instrument_cooldown_decision(signal, ts)
        if cooled is not None:
            return cooled

        limited = self._rate_limit_decision(ts)
        if limited is not None:
            return limited

        self._recent_deliveries.append(ts)
        if signal.signal_type in _FUTURES_CURVE_TYPES:
            self._recent_curve_deliveries.append(ts)
        if signal.signal_type not in _ALWAYS_TYPES:
            self._last_instrument_delivery[signal.instrument_id] = ts
        if (
            signal.signal_type in {"confirmed_impulse_long", "confirmed_impulse_short"}
            or signal.signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES
        ):
            self._last_primary_delivery[signal.instrument_id] = ts
        if signal.signal_type == "obi_dynamics":
            self._last_obi_delivery[signal.instrument_id] = ts
        if signal.signal_type == "futures_positioning":
            self._last_futures_positioning_delivery[signal.instrument_id] = ts
        if signal.signal_type in _ALWAYS_TYPES:
            self._last_status_delivery[(signal.instrument_id, signal.signal_type)] = ts
        return candidate

    def _load_shadow_policy_and_overrides(
        self,
    ) -> tuple[dict[str, Any], dict[str, str]]:
        now_mono = time.monotonic()
        if (
            self._shadow_policy_cache is not None
            and (now_mono - self._shadow_policy_cache[0]) < self._shadow_policy_ttl_seconds
        ):
            return self._shadow_policy_cache[1], self._shadow_policy_cache[2]
        policy_state: dict[str, Any] = {}
        manual_overrides: dict[str, str] = {}
        if self._shadow_policy_provider is not None:
            try:
                p_raw, o_raw = self._shadow_policy_provider()
                if isinstance(p_raw, dict):
                    policy_state = p_raw
                if isinstance(o_raw, dict):
                    manual_overrides = {
                        str(k): str(v).upper() for k, v in o_raw.items()
                    }
            except Exception as exc:
                logger.debug("Shadow policy provider error: %s", type(exc).__name__)
        elif self._redis_url:
            try:
                import redis

                rc = redis.Redis.from_url(
                    self._redis_url,
                    socket_timeout=1.5,
                    socket_connect_timeout=1.5,
                )
                try:
                    raw_p = rc.get("shadow:policy:state")
                    if raw_p:
                        txt = raw_p.decode("utf-8") if isinstance(raw_p, (bytes, bytearray)) else str(raw_p)
                        loaded = json.loads(txt)
                        if isinstance(loaded, dict):
                            policy_state = loaded
                    shadow_ov = _read_redis_override_map(rc, "shadow:manual:overrides")
                    live_ov = _read_redis_override_map(rc, "detector:manual:overrides")
                    manual_overrides = merge_manual_overrides(shadow_ov, live_ov)
                finally:
                    rc.close()
            except Exception as exc:
                logger.debug("Shadow policy Redis fetch skipped: %s", type(exc).__name__)
        self._shadow_policy_cache = (now_mono, policy_state, manual_overrides)
        return policy_state, manual_overrides

    def _candidate_decision(
        self, signal: TriggerSignal, now: datetime
    ) -> DeliveryDecision:
        import os

        st = signal.signal_type
        if is_thin_session_blocked_signal(st, signal.detected_at):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="thin_session_structural_blocked",
                rule="thin_session_structural_guard_v1",
                channel="admin_only",
            )
        if st in _REALTIME_ROLLOUT_TYPES:
            _, manual_overrides = self._load_shadow_policy_and_overrides()
            resolved_live = resolve_detector_effective_state(
                st,
                shadow_overrides=manual_overrides,
                default_mode="LIVE",
                config_shadow_types=self._force_shadow_types,
            )
            if resolved_live.effective_mode in {"SHADOW", "OFF"}:
                is_manual = resolved_live.is_manual
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="shadow_manual_override" if is_manual else "config_shadow_override",
                    rule="cockpit_shadow_override_v1" if is_manual else "detector_rotation_shadow_v1",
                    channel="admin_only",
                )
        if st in PROMOTED_SHADOW_SIGNAL_TYPES:
            policy_state, manual_overrides = self._load_shadow_policy_and_overrides()
            resolved_shadow = resolve_detector_effective_state(
                st,
                policy_state=policy_state,
                shadow_overrides=manual_overrides,
                default_mode="SHADOW",
                config_shadow_types=self._force_shadow_types,
                config_promote_shadow_types=self._promote_shadow_types,
            )
            if resolved_shadow.effective_mode != "LIVE":
                if resolved_shadow.reason_code == "config_shadow_override":
                    reason, rule = "config_shadow_override", "detector_rotation_shadow_v1"
                elif resolved_shadow.is_manual:
                    reason, rule = "shadow_manual_override", "cockpit_shadow_override_v1"
                else:
                    reason, rule = "shadow_policy_not_promoted", "shadow_promotion_gate_v1"
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason=reason,
                    rule=rule,
                    channel="admin_only",
                )
            if not self.notional_thresholds.allows(
                st, signal.payload, class_code=signal.class_code, ticker=signal.ticker
            ):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="notional_below_delivery_threshold",
                    rule=_NOTIONAL_DELIVERY_RULE,
                )
            return DeliveryDecision(
                status=DELIVERY_DELIVERED,
                reason=resolved_shadow.reason_code
                if resolved_shadow.reason_code in {"shadow_auto_promoted_live", "shadow_config_promoted_live"}
                else "shadow_auto_promoted_live",
                rule="detector_rotation_promote_v1"
                if resolved_shadow.reason_code == "shadow_config_promoted_live"
                else "shadow_promotion_gate_v1",
                delivered_at=now,
                channel="realtime",
            )
        if st not in _ALWAYS_TYPES and st not in INFORMATIONAL_NOTIFICATION_TYPES and st in self._force_shadow_types:
            _, manual_overrides = self._load_shadow_policy_and_overrides()
            if manual_overrides.get(st) != "LIVE":
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="config_shadow_override",
                    rule="detector_rotation_shadow_v1",
                    channel="admin_only",
                )

        tqbr_trap_promoted = False
        if signal.class_code == "TQBR" and st in FIVE_MINUTE_PATTERN_SIGNAL_TYPES:
            env_enabled = (
                os.getenv("TQBR_FIVE_MINUTE_LIVE_DELIVERY_ENABLED", "false").lower()
                in {"1", "true", "yes"}
            )
            if not env_enabled and st in {"bull_trap_short", "bear_trap_long"}:
                shadow_key = (
                    "tqbr_bull_trap_short"
                    if st == "bull_trap_short"
                    else "tqbr_bear_trap_long"
                )
                policy_state, manual_overrides = self._load_shadow_policy_and_overrides()
                tqbr_trap_promoted = (
                    resolve_effective_shadow_mode(
                        shadow_key,
                        policy_state=policy_state,
                        manual_overrides=manual_overrides,
                    )
                    == "LIVE"
                )
            if not env_enabled and not tqbr_trap_promoted:
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="tqbr_5m_shadow_only",
                    rule="tqbr_5m_shadow_guard",
                    channel="admin_only",
                )
        custom = self._custom_decision(signal, now)
        if custom is not None and not custom.should_send:
            return custom
        if st in _FUTURES_CURVE_TYPES:
            if not _strong_futures_curve(signal):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED, reason="futures_curve_below_strong_gate",
                    rule="futures_curve_strong_v1", channel="admin_only",
                )
            since = now - timedelta(hours=1)
            while self._recent_curve_deliveries and self._recent_curve_deliveries[0] < since:
                self._recent_curve_deliveries.popleft()
            if len(self._recent_curve_deliveries) >= 6:
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED, reason="futures_curve_hourly_limit",
                    rule="futures_curve_max_6_per_hour", channel="admin_only",
                )
            if self._delivered_count_since is not None:
                try:
                    sent = sum(int(self._delivered_count_since(since, None, kind))
                               for kind in _FUTURES_CURVE_TYPES)
                except Exception:
                    logger.exception("Futures curve delivery history unavailable")
                    sent = 6
                if sent >= 6:
                    return DeliveryDecision(
                        status=DELIVERY_SUPPRESSED, reason="futures_curve_hourly_limit",
                        rule="futures_curve_max_6_per_hour", channel="admin_only",
                    )
        if not self.notional_thresholds.allows(
            st, signal.payload, class_code=signal.class_code, ticker=signal.ticker
        ):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="notional_below_delivery_threshold",
                rule=_NOTIONAL_DELIVERY_RULE,
            )

        if st in _FUTURES_CURVE_TYPES:
            return DeliveryDecision(
                status=DELIVERY_DELIVERED, reason="futures_curve_strong_observation",
                rule="futures_curve_strong_v1", delivered_at=now, channel="realtime",
            )

        if custom is not None:
            return custom

        if st in _NOISE_SUPPRESSED_ADMIN_ONLY_TYPES:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="orderbook_noise_admin_only",
                rule="nondirectional_noise_gate_v1",
                channel="admin_only",
            )

        quality = _quality(signal)
        abs_z = abs(float(signal.z_score))

        if st in _REALTIME_ROLLOUT_TYPES:
            if (
                st in FIVE_MINUTE_PATTERN_SIGNAL_TYPES
                and signal.class_code.strip().upper() != "SPBFUT"
                and not (tqbr_trap_promoted and signal.class_code.strip().upper() == "TQBR")
            ):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="bull_trap_futures_only",
                    rule="bull_trap_spbfut_only",
                    channel="admin_only",
                )
            if st == "futures_positioning":
                abs_px = abs(_payload_number(signal, "price_change_bps"))
                if _is_natural_gas_ticker(signal.ticker):
                    min_move = 40.0
                elif is_global_future_ticker(signal.ticker, signal.class_code):
                    min_move = 12.0
                else:
                    min_move = 25.0
                if abs_z < 6.5 or abs_px < min_move:
                    return DeliveryDecision(
                        status=DELIVERY_SUPPRESSED,
                        reason="futures_positioning_below_materiality",
                        rule="futures_positioning_materiality_v1",
                        channel="admin_only",
                    )
            return DeliveryDecision(
                status=DELIVERY_DELIVERED,
                reason="owner_realtime_rollout",
                rule="realtime_signal_rollout_v1",
                delivered_at=now,
                channel="realtime",
            )

        if st in _ALWAYS_TYPES:
            key = (signal.instrument_id, st)
            last = self._last_status_delivery.get(key)
            if last is not None and now - last < timedelta(hours=1):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="status_cooldown",
                    rule="status_access_1h_cooldown",
                )
            return DeliveryDecision(
                status=DELIVERY_DELIVERED,
                reason="status_or_access_change",
                rule="status_access_always",
                delivered_at=now,
            )

        if st in _VALIDATED_LONG_HORIZON_TYPES:
            success_rate = _payload_number(signal, "historical_success_rate")
            lower_bound = _payload_number(signal, "historical_wilson_lower_bound")
            sample_size = _payload_number(signal, "historical_eligible_observations")
            if success_rate >= 0.90 and lower_bound >= 0.85 and sample_size >= 100:
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="validated_bond_convergence",
                    rule="bond_convergence_historical_gate_v1",
                    delivered_at=now,
                )
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="bond_convergence_evidence_below_gate",
                rule="bond_convergence_historical_gate_v1",
            )

        if st in _COMBO_TYPES:
            score = _payload_number(signal, "score")
            if score >= 6:
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="combo_score_ge_6",
                    rule="combo_score",
                    delivered_at=now,
                )
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="combo_score_below_6",
                rule="combo_score",
            )

        if st in _LARGE_TRADE_TYPES:
            if quality >= 90 or abs_z >= 10.0:
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="large_trade_high_quality_or_z",
                    rule="large_trade_quality_or_z",
                    delivered_at=now,
                )
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="large_trade_below_quality_and_z",
                rule="large_trade_quality_or_z",
            )

        if st in _MOMENTUM_TYPES:
            if st == "price_jump":
                if quality >= 90 and abs_z >= 8.0:
                    return DeliveryDecision(
                        status=DELIVERY_DELIVERED,
                        reason="price_extreme_quality_and_z",
                        rule="price_extreme_or_activity_confirmed",
                        delivered_at=now,
                    )
                if quality >= 75 and self._has_recent_activity(
                    signal.instrument_id, now
                ):
                    return DeliveryDecision(
                        status=DELIVERY_DELIVERED,
                        reason="price_near_activity",
                        rule="price_extreme_or_activity_confirmed",
                        delivered_at=now,
                    )
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="price_without_confirmation",
                    rule="price_extreme_or_activity_confirmed",
                )

            abs_px = abs(_payload_number(signal, "price_change_bps"))
            is_non_ng_global_future = (
                is_global_future_ticker(signal.ticker, signal.class_code)
                and not _is_natural_gas_ticker(signal.ticker)
            )
            normal_min_bps = 15.0 if is_non_ng_global_future else 25.0
            extreme_min_bps = 12.0 if is_non_ng_global_future else 20.0
            if st == "trade_rate_spike":
                if not _is_main_session_msk(signal.detected_at):
                    return DeliveryDecision(
                        status=DELIVERY_SUPPRESSED,
                        reason="trade_rate_thin_session",
                        rule="trade_rate_main_session_only",
                        channel="admin_only",
                    )
                if quality >= self.min_quality and abs_z >= 7.5 and abs_px >= normal_min_bps:
                    return DeliveryDecision(
                        status=DELIVERY_DELIVERED,
                        reason="momentum_quality_and_z",
                        rule="momentum_quality_and_z",
                        delivered_at=now,
                    )
                if abs_z >= 10.0 and abs_px >= extreme_min_bps:
                    return DeliveryDecision(
                        status=DELIVERY_DELIVERED,
                        reason="momentum_extreme_z",
                        rule="momentum_quality_and_z",
                        delivered_at=now,
                    )
                if (quality >= self.min_quality and abs_z >= 7.5) or abs_z >= 10.0:
                    return DeliveryDecision(
                        status=DELIVERY_SUPPRESSED,
                        reason="activity_without_price_move",
                        rule="activity_price_materiality_v1",
                        channel="admin_only",
                    )
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="momentum_below_quality_and_z",
                    rule="momentum_quality_and_z",
                )

            if quality >= self.min_quality and abs_z >= 7.0 and abs_px >= normal_min_bps:
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="momentum_quality_and_z",
                    rule="momentum_quality_and_z",
                    delivered_at=now,
                )
            if abs_z >= 10.0 and abs_px >= extreme_min_bps:
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="momentum_extreme_z",
                    rule="momentum_quality_and_z",
                    delivered_at=now,
                )
            if (quality >= self.min_quality and abs_z >= 7.0) or abs_z >= 10.0:
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="activity_without_price_move",
                    rule="activity_price_materiality_v1",
                    channel="admin_only",
                )
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="momentum_below_quality_and_z",
                rule="momentum_quality_and_z",
            )

        if st in _LIQUIDITY_TYPES:
            if quality >= 60 and self._has_recent_activity(signal.instrument_id, now):
                return DeliveryDecision(
                    status=DELIVERY_DELIVERED,
                    reason="liquidity_near_activity",
                    rule="liquidity_activity_confirmed",
                    delivered_at=now,
                )
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="liquidity_without_context",
                rule="liquidity_activity_confirmed",
            )

        if st in _EXPERIMENTAL_ADMIN_ONLY_TYPES:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="experimental_admin_only",
                rule="controlled_rollout_admin_only",
                channel="admin_only",
            )

        if quality >= max(90, self.min_quality):
            return DeliveryDecision(
                status=DELIVERY_DELIVERED,
                reason="quality_floor",
                rule="default_quality",
                delivered_at=now,
            )
        return DeliveryDecision(
            status=DELIVERY_SUPPRESSED,
            reason="quality_below_floor",
            rule="default_quality",
        )

    def _custom_decision(
        self, signal: TriggerSignal, now: datetime
    ) -> DeliveryDecision | None:
        rule = self._type_rules.get(signal.signal_type)
        if not isinstance(rule, dict):
            return None
        channel = _normalize_rule_channel(rule)
        if bool(rule.get("admin_only")) or channel == "admin_only":
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="type_rule_admin_only",
                rule="custom_type_rule",
                channel="admin_only",
            )
        matched_reason: str | None = None
        if bool(rule.get("always")):
            matched_reason = "type_rule_always"
        min_quality = rule.get("min_quality")
        min_abs_z = rule.get("min_abs_z")
        if matched_reason is None:
            if min_quality is not None and _quality(signal) >= float(min_quality):
                matched_reason = "type_rule_quality"
            elif min_abs_z is not None and abs(float(signal.z_score)) >= float(
                min_abs_z
            ):
                matched_reason = "type_rule_abs_z"
            elif channel == "digest" and min_quality is None and min_abs_z is None:
                matched_reason = "type_rule_digest"
        if matched_reason is None:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="custom_type_rule_not_matched",
                rule="custom_type_rule",
            )
        if channel == "digest":
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="type_rule_digest",
                rule="custom_type_rule",
                channel="digest",
            )
        return DeliveryDecision(
            status=DELIVERY_DELIVERED,
            reason=matched_reason,
            rule="custom_type_rule",
            delivered_at=now,
            channel="realtime",
        )

    def _instrument_cooldown_decision(
        self, signal: TriggerSignal, now: datetime
    ) -> DeliveryDecision | None:
        if self.instrument_cooldown <= 0 or signal.signal_type in _ALWAYS_TYPES:
            return None

        # Moderate boundary 1: repeated obi_dynamics on the same instrument requires cooldown
        if signal.signal_type == "obi_dynamics":
            obi_cooldown = max(180, self.instrument_cooldown)
            since_obi = now - timedelta(seconds=obi_cooldown)
            last_obi = self._last_obi_delivery.get(signal.instrument_id)
            if last_obi is not None and last_obi >= since_obi:
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="instrument_cooldown",
                    rule="obi_dynamics_instrument_cooldown",
                )
            last_primary = self._last_primary_delivery.get(signal.instrument_id)
            if last_primary is not None and last_primary >= now - timedelta(seconds=120):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="instrument_cooldown",
                    rule="obi_dynamics_after_impulse_cooldown",
                )

        # Moderate boundary 2: suppress secondary trade_rate_spike if primary impulse occurred in the last 60s
        if signal.signal_type == "trade_rate_spike":
            last_primary = self._last_primary_delivery.get(signal.instrument_id)
            if last_primary is not None and last_primary >= now - timedelta(seconds=60):
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="instrument_cooldown",
                    rule="secondary_after_impulse_cooldown",
                )

        # Moderate boundary 3: rate-limit futures_positioning per instrument (15m)
        if signal.signal_type == "futures_positioning":
            fp_cooldown = max(900, self.instrument_cooldown)
            since_fp = now - timedelta(seconds=fp_cooldown)
            last_fp = self._last_futures_positioning_delivery.get(signal.instrument_id)
            if last_fp is not None and last_fp >= since_fp:
                return DeliveryDecision(
                    status=DELIVERY_SUPPRESSED,
                    reason="instrument_cooldown",
                    rule="futures_positioning_instrument_cooldown",
                )

        if (
            signal.signal_type in _COMBO_TYPES
            or signal.signal_type in _REALTIME_ROLLOUT_TYPES
            or signal.signal_type in _FUTURES_CURVE_TYPES
        ):
            return None
        since = now - timedelta(seconds=self.instrument_cooldown)
        last = self._last_instrument_delivery.get(signal.instrument_id)
        if last is not None and last >= since:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="instrument_cooldown",
                rule="instrument_delivery_cooldown",
            )
        if (
            self._persistent_delivered_count(
                since=since,
                instrument_id=signal.instrument_id,
                signal_type=None,
            )
            > 0
        ):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="instrument_cooldown",
                rule="instrument_delivery_cooldown",
            )
        return None

    def _rate_limit_decision(self, now: datetime) -> DeliveryDecision | None:
        if self.max_per_hour <= 0:
            return None
        cutoff = now - timedelta(hours=1)
        while self._recent_deliveries and self._recent_deliveries[0] < cutoff:
            self._recent_deliveries.popleft()
        if len(self._recent_deliveries) >= self.max_per_hour:
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="rate_limit_per_hour",
                rule="global_max_per_hour",
            )
        if (
            self._persistent_delivered_count(
                since=cutoff,
                instrument_id=None,
                signal_type=None,
            )
            >= self.max_per_hour
        ):
            return DeliveryDecision(
                status=DELIVERY_SUPPRESSED,
                reason="rate_limit_per_hour",
                rule="global_max_per_hour",
            )
        return None

    def _persistent_delivered_count(
        self,
        *,
        since: datetime,
        instrument_id: str | None,
        signal_type: str | None,
    ) -> int:
        if self._delivered_count_since is None:
            return 0
        try:
            return int(self._delivered_count_since(since, instrument_id, signal_type))
        except Exception:
            logger.exception("Failed to read persistent delivery history")
            return 0

    def _record_activity_context(self, signal: TriggerSignal, now: datetime) -> None:
        dq = self._recent_activity[signal.instrument_id]
        cutoff = now - timedelta(minutes=5)
        while dq and dq[0][0] < cutoff:
            dq.popleft()
        if signal.signal_type in _ACTIVITY_CONTEXT_TYPES:
            dq.append((now, signal.signal_type))

    def _has_recent_activity(self, instrument_id: str, now: datetime) -> bool:
        dq = self._recent_activity.get(instrument_id)
        if not dq:
            return False
        cutoff = now - timedelta(minutes=5)
        return any(ts >= cutoff for ts, _ in dq)

    def _priority(self, signal: TriggerSignal, decision: DeliveryDecision) -> str:
        if decision.should_send:
            return "high"
        if decision.channel == "digest":
            return "medium"
        quality = _quality(signal)
        abs_z = abs(float(signal.z_score))
        if quality >= self.min_quality or abs_z >= 6.0 or int(signal.severity) >= 3:
            return "medium"
        return "low"

    @staticmethod
    def _channel(decision: DeliveryDecision) -> str:
        if decision.channel:
            return decision.channel
        return "realtime" if decision.should_send else "admin_only"

    @staticmethod
    def _explanation_ru(decision: DeliveryDecision) -> str:
        if decision.status == DELIVERY_DELIVERED:
            return _REASON_RU.get(
                decision.reason,
                "Сигнал прошёл delivery policy и отправлен в realtime-канал.",
            )
        return _REASON_RU.get(
            decision.reason,
            "Сигнал сохранён для анализа, но не отправлен в Telegram.",
        )


def _read_redis_override_map(rc: Any, key: str) -> dict[str, str]:
    """Read manual overrides from Redis supporting both HASH and JSON string formats."""
    try:
        raw_hash = rc.hgetall(key)
        if isinstance(raw_hash, dict) and raw_hash:
            normalized = normalize_override_map(raw_hash)
            if normalized:
                return normalized
    except Exception as exc:
        logger.debug("Redis hgetall skipped for %s: %s", key, type(exc).__name__)
    try:
        raw_str = rc.get(key)
        if raw_str:
            txt = raw_str.decode("utf-8") if isinstance(raw_str, (bytes, bytearray)) else str(raw_str)
            loaded = json.loads(txt)
            if isinstance(loaded, dict):
                return normalize_override_map(loaded)
    except Exception as exc:
        logger.debug("Redis get skipped for %s: %s", key, type(exc).__name__)
    return {}


def _parse_type_rules(raw: str) -> dict[str, Any]:
    text = (raw or "").strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _strong_futures_curve(signal: TriggerSignal) -> bool:
    p = signal.payload
    if (signal.class_code != "SPBFUT" or p.get("curve_strong") is not True
            or p.get("curve_version") != "futures_curve_v1"
            or p.get("evidence_status") != "experimental"):
        return False
    def number(value: object) -> float:
        return float(value) if isinstance(value, (float, int)) and not isinstance(value, bool) else math.nan
    checks = (
        (abs(number(signal.z_score)), 4.5, math.inf),
        (number(p.get("baseline_points")), 120, math.inf),
        (number(p.get("persistence_seconds")), 30, math.inf),
        (number(p.get("quote_age_seconds")), 0, 5),
        (number(p.get("quote_skew_seconds")), 0, 2),
    )
    if any(not math.isfinite(value) or not low <= value <= high for value, low, high in checks):
        return False
    legs = p.get("legs")
    needed = 3 if signal.signal_type == "futures_curve_kink" else 2
    if not isinstance(legs, list) or len(legs) < needed:
        return False
    identifiers: set[str] = set()
    for leg in legs:
        if not isinstance(leg, dict):
            return False
        identifier = str(leg.get("instrument_id") or "")
        if not identifier or identifier in identifiers:
            return False
        identifiers.add(identifier)
        notional, count = number(leg.get("notional_rub")), number(leg.get("trade_count"))
        if not math.isfinite(notional) or notional < 5_000_000 or not math.isfinite(count) or count < 20:
            return False
    return True


def _normalize_rule_channel(rule: dict[str, Any]) -> str | None:
    value = str(rule.get("channel") or "").strip().lower()
    if value in {"admin_only", "digest", "realtime"}:
        return value
    return None


def _quality(signal: TriggerSignal) -> float:
    value = signal.payload.get("quality_score")
    if isinstance(value, (int, float)):
        return float(value)
    return 0.0


def _payload_number(signal: TriggerSignal, key: str) -> float:
    value = signal.payload.get(key)
    if isinstance(value, (int, float)):
        return float(value)
    return 0.0


def _nonnegative_finite_number(value: object, *, field: str) -> float:
    if not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be numeric")
    parsed = float(value)
    if not math.isfinite(parsed) or parsed < 0.0:
        raise ValueError(f"{field} must be finite and non-negative")
    return parsed


def _finite_number_or_nan(value: object) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    return math.nan


def _finite_number_or_none(value: object) -> float | None:
    parsed = _finite_number_or_nan(value)
    return parsed if math.isfinite(parsed) else None


_REASON_RU: dict[str, str] = {
    "futures_curve_strong_observation": "Сильная аномалия между сроками подтверждена свежими котировками и активностью всех ног. Экспериментальное наблюдение.",
    "futures_curve_below_strong_gate": "Аномалия между сроками не прошла строгие проверки силы, активности или свежести.",
    "futures_curve_hourly_limit": "Достигнут отдельный лимит шести уведомлений по фьючерсной кривой за час.",
    "owner_realtime_rollout": "Тип включён владельцем в realtime-наблюдение и сразу отправлен в Telegram.",
    "bull_trap_futures_only": "Паттерн ложного пробоя со сливом включён только для срочного рынка SPBFUT.",
    "validated_bond_convergence": "Историческая проверка сигнала схождения облигации к номиналу прошла заданный порог; уведомление отправлено сразу.",
    "bond_convergence_evidence_below_gate": "Сигнал схождения облигации сохранён, но историческая проверка не прошла заданный порог.",
    "combo_score_ge_6": "Комбо-сигнал набрал проходной score и отправлен в realtime.",
    "status_or_access_change": "Режим торгов или доступ к заявкам изменился; статусные события отправляются в realtime.",
    "price_extreme_quality_and_z": "Сильное движение цены прошло строгий порог качества и |z|.",
    "price_near_activity": "Движение цены подтверждено недавней активностью по тому же инструменту.",
    "momentum_quality_and_z": "Momentum-сигнал прошёл одновременно порог качества и |z|.",
    "momentum_extreme_z": "Momentum-сигнал прошёл как экстремальный |z|.",
    "notional_below_delivery_threshold": (
        "Сигнал сохранён, но оборот за его рабочее окно не превышает "
        "настроенный порог доставки."
    ),
    "large_trade_high_quality_or_z": "Крупный принт прошёл высокий quality или экстремальный |z|.",
    "liquidity_near_activity": "Liquidity-сигнал подтверждён недавней активностью.",
    "quality_floor": "Сигнал прошёл общий высокий порог качества.",
    "delivery_disabled": "Delivery выключен: сигнал сохранён, но внешний канал не используется.",
    "combo_score_below_6": "Комбо-сигнал сохранён, но score ниже проходного realtime-порога.",
    "large_trade_below_quality_and_z": "Крупный принт сохранён, но не прошёл realtime-порог качества или |z|.",
    "momentum_below_quality_and_z": "Momentum-сигнал сохранён, но не прошёл одновременно quality и |z|.",
    "price_without_confirmation": "Price jump сохранён, но для Telegram не хватило экстремальности или соседней активности.",
    "liquidity_without_context": "Liquidity-сигнал сохранён, но без соседнего volume/trade/combo не отправляется.",
    "quality_below_floor": "Сигнал сохранён, но quality ниже общего realtime-порога.",
    "experimental_admin_only": "Новый или экспериментальный тип сигнала сохранён для анализа и не отправляется в Telegram до явного promotion.",
    "type_rule_admin_only": "Custom type rule оставил этот тип в admin-only режиме.",
    "type_rule_digest": "Custom type rule пометил сигнал как digest-кандидат без realtime-отправки.",
    "rate_limit_per_hour": "Сигнал сохранён, но подавлен глобальным лимитом сообщений в час.",
    "instrument_cooldown": "Сигнал сохранён, но подавлен cooldown по инструменту.",
    "status_cooldown": "Статусный сигнал сохранён, но повтор подавлен часовым cooldown.",
    "custom_type_rule_not_matched": "Сигнал сохранён, но custom type rule не дал realtime-доставку.",
    "delivery_event_age_exceeded": "Событие обработано для локальной статистики, но слишком устарело для Telegram или webhook.",
    "delivery_event_crossed_session": "Событие относится к предыдущей торговой сессии и сохранено только для локальной статистики.",
    "delivery_event_time_unavailable": "Время исходного события неизвестно, поэтому внешнее уведомление безопасно подавлено.",
    "delivery_event_time_in_future": "Время исходного события расходится с часами сервиса; внешнее уведомление безопасно подавлено.",
    "shadow_manual_override": "Детектор переведён в SHADOW/OFF ручным override в Cockpit; сигнал сохранён без отправки в Telegram.",
    "config_shadow_override": "Детектор переведён в SHADOW конфигурационным флагом ротации; сигнал сохранён без отправки в Telegram.",
    "shadow_policy_not_promoted": "Shadow-детектор не прошёл автоматический промоушен в LIVE (ожидает net-критерии или апрув).",
    "shadow_auto_promoted_live": "Shadow-детектор прошёл net-оценку после издержек и автоматически переведён в LIVE.",
    "shadow_config_promoted_live": "Shadow-детектор включён в LIVE конфигурационным флагом ротации (не заблокирован auto-disable).",
    "quiet_hours_msk_blocked": "Сигнал сохранён, но подавлен правилом тихих часов МСК (00–07 МСК по умолчанию).",
    "orderbook_noise_admin_only": "Стаканный/спредовый сигнал переведён в admin-only после 30-дневного аудита шума.",
    "activity_without_price_move": "Всплеск активности/объёма прошёл без достаточного движения цены (|ΔP| ниже порога материальности).",
    "trade_rate_thin_session": "Всплеск темпа сделок вне основной сессии (10:00–19:00 МСК) сохранён без отправки в Telegram.",
    "futures_positioning_below_materiality": "Сигнал futures_positioning не прошёл порог |z| ≥ 6.5 и минимального хода цены (25 б.п., глобальные фьючерсы — 12 б.п., NG — 40 б.п.).",
}
