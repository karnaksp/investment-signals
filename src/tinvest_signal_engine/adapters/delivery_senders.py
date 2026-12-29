"""HTTP delivery adapters for durable outbox tasks."""

from __future__ import annotations

import contextlib
import logging
import os
import time
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from tinvest_signal_engine.adapters.signal_turnover import normalize_signal_turnover
from tinvest_signal_engine.adapters.telegram_http import (
    TelegramMultiAddressHttpClient,
)
from tinvest_signal_engine.application.delivery import DeliveryFailure
from tinvest_signal_engine.config import RuntimeSettings, load_secret
from tinvest_signal_engine.delivery_policy import DeliveryNotionalThresholds
from tinvest_signal_engine.domain.asset_positions import ASSET_REPORT_VERSION
from tinvest_signal_engine.domain.channel_performance import (
    resolve_signal_direction,
)
from tinvest_signal_engine.domain.daily_positions import REPORT_SIGNAL_TYPE
from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from tinvest_signal_engine.domain.indicators.microstructure import (
    compute_confirmed_impulse_levels,
)
from tinvest_signal_engine.domain.indicators.wave2_patterns import (
    is_us_session_linked_ticker,
)
from tinvest_signal_engine.domain.session_open import (
    SESSION_SIGNAL_TYPES,
    should_silence_session_payload,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    is_thin_session_blocked_signal,
)
from tinvest_signal_engine.domain.short_availability import (
    ShortabilitySnapshot,
    extract_class_code,
    is_directional_short_signal,
    is_short_allowed_for_instrument,
)
from tinvest_signal_engine.domain.signal_alignment import (
    evaluate_pre_entry_alignment,
)
from tinvest_signal_engine.domain.signal_clustering import SignalClusterTracker
from tinvest_signal_engine.domain.us_market_calendar import is_us_market_trading_day
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.sinks import TelegramAlertSink, WebhookAlertSink

if TYPE_CHECKING:
    from collections.abc import Callable

    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask


logger = logging.getLogger(__name__)

_US_TRADING_DAY_REQUIRED_SIGNALS: frozenset[str] = frozenset(
    {
        "us_judas_long",
        "us_judas_short",
        "us_premarket_neo_lead_lag_long",
        "us_premarket_neo_lead_lag_short",
        "post_clearing_us_catchup_long",
        "post_clearing_us_catchup_short",
    }
)


def _is_us_stocks_only_session_alert(signal: TriggerSignal) -> bool:
    if signal.signal_type not in SESSION_SIGNAL_TYPES:
        return False
    payload = signal.payload or {}
    raw_events = payload.get("events")
    if isinstance(raw_events, list) and raw_events:
        sids = [str(r.get("session_id") or "").strip().lower() for r in raw_events if isinstance(r, dict)]
        return bool(sids) and all(sid == "us_stocks" for sid in sids)
    raw_sid = str(payload.get("session_id") or "").strip().lower()
    return raw_sid == "us_stocks"


class ConfiguredDeliverySender:
    def __init__(
        self,
        settings: RuntimeSettings,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._notional_thresholds = DeliveryNotionalThresholds(settings)
        self._instruments_path = settings.instruments_path
        self._quiet_hours = settings.quiet_hours_policy
        self._force_shadow_types: frozenset[str] = frozenset(
            getattr(settings, "signal_delivery_force_shadow_types", ()) or ()
        )
        self._clock = clock or (lambda: datetime.now(tz=UTC))
        self._cluster_tracker = SignalClusterTracker(window_seconds=60.0)
        self._shortability_cache: tuple[float, ShortabilitySnapshot | None] = (-120.0, None)
        self._forts_pos_cache: tuple[float, object | None] = (-120.0, None)
        self._global_venues_cache: tuple[float, tuple[object, ...]] = (-120.0, ())
        self._commodity_pos_cache: tuple[float, dict[str, object] | None] = (-360.0, None)
        self._webhook = WebhookAlertSink(settings.alert_webhook_url)
        self._signal_feedback_buttons_enabled = bool(
            settings.signal_feedback_buttons_enabled
        )
        self._telegram = TelegramAlertSink(
            bot_token=settings.telegram_bot_token,
            chat_id=settings.telegram_chat_id,
            message_thread_id=settings.telegram_message_thread_id,
            attach_feedback_buttons=self._signal_feedback_buttons_enabled,
        )
        self._session_alert_telegram_enabled = settings.session_alert_telegram_enabled
        self._session_alert_mode = settings.session_alert_mode
        self._session_alert_key_sessions = settings.session_alert_key_sessions
        self._session_telegram = TelegramAlertSink(
            bot_token=settings.session_alert_telegram_bot_token,
            chat_id=settings.session_alert_telegram_chat_id,
            message_thread_id=settings.session_alert_telegram_message_thread_id,
            attach_action_keyboard=False,
            attach_feedback_buttons=False,
        )

    def send(self, task: DeliveryTask) -> None:
        signal = normalize_signal_turnover(TriggerSignal.from_dict(task.payload), self._instruments_path)
        if not self._notional_thresholds.allows(
            signal.signal_type,
            signal.payload,
            class_code=signal.class_code,
            ticker=signal.ticker,
        ):
            raise DeliveryFailure("notional_below_delivery_threshold")
        if self._is_detector_muted_in_cockpit(signal.signal_type):
            raise DeliveryFailure("detector_muted_in_cockpit")
        if (
            signal.signal_type not in SESSION_SIGNAL_TYPES
            and signal.signal_type != REPORT_SIGNAL_TYPE
            and signal.signal_type in self._force_shadow_types
            and self._resolve_cockpit_manual_override(signal.signal_type) != "LIVE"
        ):
            raise DeliveryFailure("config_shadow_override")
        if signal.signal_type in {"us_judas_long", "us_judas_short"} and not is_us_session_linked_ticker(
            signal.ticker, signal.class_code
        ):
            raise DeliveryFailure("us_session_unlinked_instrument")
        if signal.signal_type in _US_TRADING_DAY_REQUIRED_SIGNALS and not is_us_market_trading_day(
            signal.detected_at
        ):
            raise DeliveryFailure("us_market_holiday_blocked")
        if _is_us_stocks_only_session_alert(signal) and not is_us_market_trading_day(signal.detected_at):
            raise DeliveryFailure("us_market_holiday_blocked")
        if is_thin_session_blocked_signal(signal.signal_type, signal.detected_at):
            raise DeliveryFailure("thin_session_structural_blocked")
        if self._is_short_blocked_by_tinvest(signal):
            raise DeliveryFailure("short_not_available_in_tinvest")
        is_bond_convergence = signal.signal_type == "bond_maturity_convergence"
        if not is_bond_convergence:
            align_reason = self._check_pre_entry_alignment(signal)
            if align_reason is not None:
                raise DeliveryFailure(f"pre_entry_{align_reason}")
        if task.destination_type not in {"webhook", "telegram"}:
            raise DeliveryFailure("unsupported_destination")
        try:
            if task.destination_type == "webhook":
                webhook = self._current_webhook_sink()
                try:
                    if not webhook.enabled:
                        raise DeliveryFailure("webhook_not_configured")
                    webhook.send(signal)
                finally:
                    webhook.close()
                return
            if task.destination_type == "telegram":
                is_session_signal = signal.signal_type in SESSION_SIGNAL_TYPES
                is_report_signal = signal.signal_type == REPORT_SIGNAL_TYPE
                is_informational = is_session_signal or is_report_signal
                skip_intraday_enrichment = is_informational or is_bond_convergence
                if self._session_alert_telegram_enabled and is_session_signal:
                    telegram = self._current_telegram_sink(session_alert=True)
                elif is_bond_convergence:
                    telegram = self._current_telegram_sink(swing=True)
                else:
                    telegram = self._current_telegram_sink()
                try:
                    if not telegram.enabled:
                        raise DeliveryFailure("telegram_not_configured")
                    if is_session_signal and should_silence_session_payload(
                        signal.signal_type,
                        signal.payload,
                        mode=self._session_alert_mode,
                        key_session_ids=self._session_alert_key_sessions,
                    ):
                        signal = replace(
                            signal,
                            payload={**signal.payload, "disable_notification": True},
                        )
                    raw_impact = (signal.payload or {}).get("impact_score")
                    impact_score = (
                        int(raw_impact)
                        if isinstance(raw_impact, (int, float))
                        and not isinstance(raw_impact, bool)
                        else None
                    )
                    raw_prio = (signal.payload or {}).get("priority")
                    priority_hint = str(raw_prio).strip() if raw_prio is not None else None
                    disable_notification = bool(
                        (signal.payload or {}).get("disable_notification") is True
                        or self._quiet_hours.should_disable_notification(
                            signal_type=signal.signal_type,
                            at_utc=self._clock(),
                            impact_score=impact_score,
                            priority=priority_hint,
                        )
                    )
                    if (is_report_signal
                            and signal.payload.get("daily_report_version") == ASSET_REPORT_VERSION):
                        from tinvest_signal_engine.adapters.telegram_position_cards import (
                            send_position_card,
                        )
                        extra_card_kwargs = (
                            {"disable_notification": True} if disable_notification else {}
                        )
                        send_position_card(client=telegram.client, bot_token=telegram.bot_token,
                                           chat_id=telegram.chat_id, message_thread_id=telegram.message_thread_id,
                                           payload=signal.payload, **extra_card_kwargs)
                    else:
                        if not skip_intraday_enrichment:
                            self._attach_trader_and_sizing_context(signal)
                            damp_mult = float(signal.payload.get("pattern_notional_multiplier") or 1.0)
                            if damp_mult > 1.01:
                                scaled_payload = dict(signal.payload)
                                for nt_key in ("notional_rub", "trade_notional_rub", "turnover_rub", "window_notional_rub"):
                                    if nt_key in scaled_payload and scaled_payload[nt_key] is not None:
                                        with contextlib.suppress(TypeError, ValueError):
                                            scaled_payload[nt_key] = float(scaled_payload[nt_key]) / damp_mult
                                if not self._notional_thresholds.allows(
                                    signal.signal_type,
                                    scaled_payload,
                                    class_code=signal.class_code,
                                    ticker=signal.ticker,
                                ):
                                    raise DeliveryFailure("pattern_dampened_below_threshold")
                            if self._try_consolidate_into_active_cluster(signal, telegram):
                                task.payload["disable_notification"] = disable_notification
                                return
                        if disable_notification:
                            telegram.send(signal, disable_notification=True)
                        else:
                            telegram.send(signal)
                        if not skip_intraday_enrichment:
                            self._register_cluster_leader(signal, telegram)
                            self._register_signal_lifecycle(signal, telegram)
                            try:
                                from tinvest_signal_engine.services.market_pulse import (
                                    build_redis_client,
                                )
                                from tinvest_signal_engine.services.portfolio_guardian_worker import (
                                    notify_portfolio_holders_of_signal,
                                )

                                rc_g = build_redis_client()
                                if rc_g is not None and telegram.bot_token:
                                    notify_portfolio_holders_of_signal(
                                        rc_g,
                                        signal=signal,
                                        telegram_token=telegram.bot_token,
                                    )
                            except Exception as exc:
                                logger.debug("Portfolio guardian signal DM skipped: %s", exc)
                    task.payload["disable_notification"] = disable_notification
                finally:
                    telegram.close()
                return
        except DeliveryFailure:
            raise
        except httpx.TimeoutException as error:
            logger.warning(
                "Delivery timeout signal_id=%s signal_type=%s dest=%s attempt=%s error=%s",
                signal.signal_id,
                signal.signal_type,
                task.destination_type,
                task.attempt_count,
                type(error).__name__,
            )
            raise DeliveryFailure("delivery_timeout") from error
        except httpx.HTTPStatusError as error:
            code = error.response.status_code
            desc = ""
            with contextlib.suppress(Exception):
                body = error.response.json()
                if isinstance(body, dict):
                    desc = str(body.get("description") or "")[:160]
            logger.warning(
                "Delivery HTTP error signal_id=%s signal_type=%s dest=%s attempt=%s status=%s description=%s",
                signal.signal_id,
                signal.signal_type,
                task.destination_type,
                task.attempt_count,
                code,
                desc,
            )
            raise DeliveryFailure(f"delivery_http_{code}") from error
        except httpx.RequestError as error:
            logger.warning(
                "Delivery network error signal_id=%s signal_type=%s dest=%s attempt=%s error=%s",
                signal.signal_id,
                signal.signal_type,
                task.destination_type,
                task.attempt_count,
                type(error).__name__,
            )
            raise DeliveryFailure("delivery_network_error") from error
        except Exception as error:
            logger.warning(
                "Delivery unexpected error signal_id=%s signal_type=%s dest=%s attempt=%s error=%s",
                signal.signal_id,
                signal.signal_type,
                task.destination_type,
                task.attempt_count,
                type(error).__name__,
            )
            raise DeliveryFailure("delivery_error") from error

    def _is_short_blocked_by_tinvest(self, signal: TriggerSignal) -> bool:
        """Check Redis-cached T-Invest short_enabled_flag for directional TQBR SHORT signals."""
        if not is_directional_short_signal(signal.signal_type, signal.payload):
            return False
        if extract_class_code(signal.class_code, signal.instrument_id) != "TQBR":
            return False
        now_mono = time.monotonic()
        cached_at, snap = self._shortability_cache
        if (now_mono - cached_at) >= 60.0:
            try:
                from tinvest_signal_engine.adapters.tinvest_shortable import (
                    RedisTInvestShortableStore,
                )
                from tinvest_signal_engine.services.market_pulse import (
                    build_redis_client,
                )

                rc = build_redis_client()
                snap = RedisTInvestShortableStore(rc).load() if rc is not None else None
            except Exception as exc:
                logger.debug("TQBR shortability cache read skipped: %s", type(exc).__name__)
                snap = None
            self._shortability_cache = (now_mono, snap)
        return not is_short_allowed_for_instrument(
            signal.ticker,
            signal.class_code,
            snapshot=snap,
            instrument_id=signal.instrument_id,
        )

    def _resolve_cockpit_manual_override(self, signal_type: str) -> str | None:
        """Resolve Redis / runtime-health manual override (OFF/SHADOW/LIVE) or None."""
        import json as _json
        from pathlib import Path as _Path

        from tinvest_signal_engine.delivery_policy import _read_redis_override_map
        from tinvest_signal_engine.domain.detector_overrides_control import (
            merge_manual_overrides,
            normalize_override_map,
        )

        try:
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            rc = build_redis_client()
            if rc is not None:
                live_ov = _read_redis_override_map(rc, "detector:manual:overrides")
                shadow_ov = _read_redis_override_map(rc, "shadow:manual:overrides")
                merged = merge_manual_overrides(shadow_ov, live_ov)
                mode = merged.get(signal_type)
                if mode in {"OFF", "SHADOW", "LIVE"}:
                    return mode
        except Exception as exc:
            logger.debug("Ignored recoverable error: %s", type(exc).__name__)
        file_shadow: dict[str, str] = {}
        file_live: dict[str, str] = {}
        ov_dir_raw = (os.getenv("DELIVERY_HEALTH_SNAPSHOT_PATH") or "").strip()
        ov_dir = (
            _Path(ov_dir_raw).parent
            if ov_dir_raw
            else _Path("/var/lib/investment-signals-pro/runtime-health")
        )
        for target_dict, filename in (
            (file_live, "detector-manual-overrides.json"),
            (file_shadow, "shadow-manual-overrides.json"),
        ):
            ov_file = ov_dir / filename
            if ov_file.is_file():
                try:
                    data = _json.loads(ov_file.read_text(encoding="utf-8"))
                    if isinstance(data, dict):
                        target_dict.update(normalize_override_map(data))
                except Exception as exc:
                    logger.debug("Ignored recoverable error: %s", type(exc).__name__)
        merged_file = merge_manual_overrides(file_shadow, file_live)
        mode_file = merged_file.get(signal_type)
        return mode_file if mode_file in {"OFF", "SHADOW", "LIVE"} else None

    def _is_detector_muted_in_cockpit(self, signal_type: str) -> bool:
        """Check Redis / runtime-health manual overrides (HASH or JSON; OFF/SHADOW mute Telegram)."""
        return self._resolve_cockpit_manual_override(signal_type) in {"OFF", "SHADOW"}

    def _resolve_signal_move_pct(self, signal: TriggerSignal) -> float | None:
        p = signal.payload or {}
        for k in ("price_change_pct", "change_pct", "move_pct", "return_pct"):
            v = p.get(k)
            if v is not None:
                try:
                    return float(v)
                except (TypeError, ValueError):
                    continue
        for k in ("price_move_bps", "move_bps"):
            v = p.get(k)
            if v is not None:
                try:
                    return float(v) / 100.0
                except (TypeError, ValueError):
                    continue
        return None

    def _try_consolidate_into_active_cluster(
        self,
        signal: TriggerSignal,
        telegram: TelegramAlertSink,
    ) -> bool:
        """Merge same-group, same-direction follower within 60s into leader message."""
        try:
            from tinvest_signal_engine.adapters.redis_signal_cluster import (
                RedisSignalClusterStore,
            )
            from tinvest_signal_engine.domain.signal_clustering import (
                format_cluster_followers_line_html,
                merge_cluster_message_html,
            )
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            rc = build_redis_client()
            if rc is None:
                return False
            store = RedisSignalClusterStore(rc)
            direction = str((signal.payload or {}).get("direction") or signal.signal_type)
            leader = store.find_active_leader(
                ticker=signal.ticker,
                direction=direction,
                chat_id=str(telegram.chat_id or ""),
                message_thread_id=telegram.message_thread_id,
            )
            if leader is None:
                return False
            move_pct = self._resolve_signal_move_pct(signal)
            updated = store.append_follower(
                leader,
                ticker=signal.ticker,
                move_pct=move_pct,
                signal_type=signal.signal_type,
            )
            merged_html = merge_cluster_message_html(
                updated.base_html,
                group_name=updated.group_name,
                followers=updated.followers,
            )
            if merged_html and telegram.edit_message_text(
                message_id=updated.message_id,
                text=merged_html,
            ):
                logger.info(
                    "Consolidated %s into cluster leader %s (msg=%s)",
                    signal.ticker,
                    updated.leader_ticker,
                    updated.message_id,
                )
                return True
            line = format_cluster_followers_line_html(
                updated.group_name,
                updated.followers[-1:],
            )
            if line and telegram.send_reply(
                reply_to_message_id=updated.message_id,
                text=line,
            ):
                return True
        except Exception as exc:
            logger.debug("Cluster consolidation skipped: %s", exc)
        return False

    def _register_cluster_leader(
        self,
        signal: TriggerSignal,
        telegram: TelegramAlertSink,
    ) -> None:
        """Persist freshly sent signal message as 60s cluster leader in Redis."""
        try:
            from tinvest_signal_engine.adapters.redis_signal_cluster import (
                RedisSignalClusterStore,
            )
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            msg_id = getattr(telegram, "last_message_id", None)
            base_html = str(getattr(telegram, "last_sent_html", "") or "")
            if not msg_id or not base_html:
                return
            rc = build_redis_client()
            if rc is None:
                return
            direction = str((signal.payload or {}).get("direction") or signal.signal_type)
            RedisSignalClusterStore(rc).register_leader(
                ticker=signal.ticker,
                direction=direction,
                chat_id=str(telegram.chat_id or ""),
                message_id=int(msg_id),
                message_thread_id=telegram.message_thread_id,
                base_html=base_html,
            )
        except Exception as exc:
            logger.debug("Cluster leader registration skipped: %s", exc)

    def _attach_trader_and_sizing_context(self, signal: TriggerSignal) -> None:
        """Attach R:R sizing, regime-aware pattern confidence/dampening, and trader badges (fail-open)."""
        try:
            if signal.signal_type in {"confirmed_impulse_long", "confirmed_impulse_short"} and (
                not signal.payload.get("target_price") or not signal.payload.get("invalidation_price")
            ):
                entry_px = (
                    signal.payload.get("current_price")
                    or signal.payload.get("price")
                    or signal.payload.get("last_price")
                )
                direction = str(
                    signal.payload.get("direction")
                    or ("long" if signal.signal_type.endswith("_long") else "short")
                )
                if isinstance(entry_px, (int, float)) and entry_px > 0:
                    raw_atr = signal.payload.get("atr_bps") or signal.payload.get("price_baseline_bps")
                    atr_bps = float(raw_atr) if isinstance(raw_atr, (int, float)) and raw_atr > 0 else None
                    levels = compute_confirmed_impulse_levels(
                        entry_price=float(entry_px),
                        direction=direction,
                        atr_bps=atr_bps,
                    )
                    if levels is not None:
                        signal.payload["target_price"] = levels[0]
                        signal.payload["invalidation_price"] = levels[1]
            import json as _json

            from tinvest_signal_engine.adapters.redis_market_regime import (
                RedisMarketRegimeStore,
            )
            from tinvest_signal_engine.adapters.redis_trader_profile import (
                RedisTraderProfileStore,
            )
            from tinvest_signal_engine.domain.pattern_adaptation import (
                format_regime_confidence_badge_ru,
                is_directional_pattern_type,
                is_volatility_context_detector,
                normalize_market_regime_bucket,
                resolve_signal_win_rate_pct,
                select_regime_pattern_stats,
            )
            from tinvest_signal_engine.domain.trade_sizing import (
                calibrate_short_term_levels,
                extract_trade_sizing,
                format_trade_sizing_html,
            )
            from tinvest_signal_engine.domain.trader_profile import (
                match_trader_context_badge,
            )
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            risk_rub: float | None = None
            rc = build_redis_client()
            if rc is not None:
                profile = RedisTraderProfileStore(rc).load()
                risk_rub = profile.risk_rub
                badge = match_trader_context_badge(
                    profile,
                    ticker=signal.ticker,
                    signal_direction=str(signal.payload.get("direction") or signal.signal_type),
                )
                if badge:
                    signal.payload["trader_context_badge_ru"] = badge
                try:
                    if is_directional_pattern_type(signal.signal_type):
                        from tinvest_signal_engine.adapters.moex_forts_positioning import (
                            RedisFortsPositioningStore,
                        )
                        from tinvest_signal_engine.domain.moex_forts_positioning import (
                            evaluate_intraday_positioning_multiplier,
                            format_positioning_badge_ru,
                            resolve_positioning_for_ticker,
                            resolve_positioning_zscores_for_ticker,
                        )

                        now_m = time.monotonic()
                        p_ts, p_snap = self._forts_pos_cache
                        if (now_m - p_ts) >= 60.0:
                            p_snap = RedisFortsPositioningStore(rc).load()
                            self._forts_pos_cache = (now_m, p_snap)
                        f_pos = resolve_positioning_for_ticker(p_snap, signal.ticker)  # type: ignore[arg-type]
                        f_z = resolve_positioning_zscores_for_ticker(p_snap, signal.ticker)  # type: ignore[arg-type]
                        if f_pos is not None:
                            sig_dir = str(
                                signal.payload.get("direction")
                                or ("long" if signal.signal_type.endswith("_long") else ("short" if signal.signal_type.endswith("_short") else ""))
                            )
                            pos_badge = format_positioning_badge_ru(
                                f_pos,
                                signal_direction=sig_dir,
                                requested_ticker=signal.ticker,
                                z_scores=f_z,
                            )
                            if pos_badge:
                                signal.payload["moex_positioning_badge_ru"] = pos_badge
                            pos_mult, _pos_note = evaluate_intraday_positioning_multiplier(
                                f_z,
                                sig_dir,
                                signal_type=signal.signal_type,
                            )
                            if pos_mult > 1.01:
                                cur_p_mult = float(signal.payload.get("pattern_notional_multiplier") or 1.0)
                                if pos_mult > cur_p_mult:
                                    signal.payload["pattern_notional_multiplier"] = pos_mult
                                signal.payload["moex_positioning_dampened"] = True
                except Exception as exc:
                    logger.debug("MOEX FORTS positioning badge skipped: %s", type(exc).__name__)
                try:
                    from tinvest_signal_engine.adapters.redis_global_venues import (
                        RedisGlobalVenueStore,
                    )
                    from tinvest_signal_engine.domain.global_venues import (
                        format_external_venues_badge_ru,
                    )

                    now_m_gv = time.monotonic()
                    gv_ts, gv_quotes_cached = self._global_venues_cache
                    if (now_m_gv - gv_ts) >= 30.0:
                        gv_quotes_cached = RedisGlobalVenueStore(rc).load_quotes()
                        self._global_venues_cache = (now_m_gv, gv_quotes_cached)
                    local_px_hint: float | None = None
                    for pk in ("price", "last_price", "entry_price", "current_price"):
                        pv = signal.payload.get(pk)
                        if isinstance(pv, (int, float)) and pv > 0:
                            local_px_hint = float(pv)
                            break
                    if gv_quotes_cached:
                        ext_badge = format_external_venues_badge_ru(
                            signal.ticker,
                            gv_quotes_cached,  # type: ignore[arg-type]
                            local_price=local_px_hint,
                        )
                        if ext_badge:
                            signal.payload["external_venues_badge_ru"] = ext_badge
                except Exception as exc:
                    logger.debug("External venues badge skipped: %s", type(exc).__name__)
                try:
                    if is_directional_pattern_type(signal.signal_type):
                        from tinvest_signal_engine.adapters.redis_commodity_positions import (
                            RedisCommodityPositionsStore,
                        )
                        from tinvest_signal_engine.domain.commodity_positions import (
                            format_global_commodity_positioning_badge_ru,
                        )

                        now_m_cp = time.monotonic()
                        cp_ts, cp_payload = self._commodity_pos_cache
                        if (now_m_cp - cp_ts) >= 300.0:
                            cp_payload = RedisCommodityPositionsStore(rc).load_payload()
                            self._commodity_pos_cache = (now_m_cp, cp_payload)
                        if cp_payload is not None:
                            sig_dir_cp = str(
                                signal.payload.get("direction")
                                or (
                                    "long"
                                    if signal.signal_type.endswith("_long")
                                    else ("short" if signal.signal_type.endswith("_short") else "")
                                )
                            )
                            gp_badge = format_global_commodity_positioning_badge_ru(
                                signal.ticker,
                                cp_payload,
                                signal_direction=sig_dir_cp,
                            )
                            if gp_badge:
                                signal.payload["global_positioning_badge_ru"] = gp_badge
                except Exception as exc:
                    logger.debug("Global commodity positioning badge skipped: %s", type(exc).__name__)
                from tinvest_signal_engine.adapters.redis_trade_journal import (
                    RedisTradeJournalStore,
                )
                from tinvest_signal_engine.domain.trade_journal import (
                    detect_anti_tilt_warning,
                )

                tilt_warn = detect_anti_tilt_warning(RedisTradeJournalStore(rc).load())
                if tilt_warn:
                    prev = str(signal.payload.get("trader_context_badge_ru") or "")
                    signal.payload["trader_context_badge_ru"] = f"{prev} · {tilt_warn}".strip(" ·")

                cur_regime_bucket = "RANGE"
                try:
                    reg_store = RedisMarketRegimeStore(rc)
                    reg = reg_store.load_regime()
                    if reg is not None:
                        cur_regime_bucket = normalize_market_regime_bucket(
                            equity_regime=reg.equity_regime.value,
                            session_phase=reg.session_phase.value,
                        )
                        signal.payload["market_regime_bucket"] = cur_regime_bucket
                    from tinvest_signal_engine.domain.calendar_guard import (
                        evaluate_calendar_guard,
                    )

                    cal_events = reg_store.load_calendar()
                    cal_guard = evaluate_calendar_guard(
                        ticker=signal.ticker,
                        now_utc=signal.detected_at,
                        calendar_flags=reg.calendar_flags if reg is not None else (),
                        events=cal_events,
                    )
                    if cal_guard.is_guarded:
                        signal.payload["calendar_warning_ru"] = cal_guard.warning_ru
                        cur_mult = float(signal.payload.get("pattern_notional_multiplier") or 1.0)
                        if cal_guard.notional_multiplier > cur_mult:
                            signal.payload["pattern_notional_multiplier"] = cal_guard.notional_multiplier
                except Exception:
                    cur_regime_bucket = "RANGE"

                now_m = time.monotonic()
                cached_wr = getattr(self, "_winrate_stats_cache", None)
                if isinstance(cached_wr, tuple) and len(cached_wr) == 5 and (now_m - cached_wr[0]) < 60.0:
                    _, reg_stats_dict, stats_14d_dict, shadow_audit_dict, meta_ts = cached_wr
                else:
                    def _load_json_key(key_name: str) -> dict[str, object] | None:
                        try:
                            raw_val = rc.get(key_name)
                            if not raw_val:
                                return None
                            txt = raw_val.decode("utf-8") if isinstance(raw_val, (bytes, bytearray)) else str(raw_val)
                            parsed = _json.loads(txt)
                            return parsed if isinstance(parsed, dict) else None
                        except Exception:
                            return None

                    reg_stats_dict = _load_json_key("patterns:stats:regime:v1")
                    stats_14d_dict = _load_json_key("patterns:stats:14d")
                    shadow_audit_dict = _load_json_key("shadow:audit:latest")
                    meta_dict = _load_json_key("patterns:stats:meta:v1")
                    meta_ts = float((meta_dict or {}).get("updated_at") or 0.0)
                    self._winrate_stats_cache = (
                        now_m,
                        reg_stats_dict,
                        stats_14d_dict,
                        shadow_audit_dict,
                        meta_ts,
                    )

                if meta_ts <= 0.0 or (time.time() - meta_ts) > 1800.0:
                    last_refresh_m = float(getattr(self, "_last_winrate_refresh_m", 0.0) or 0.0)
                    if (now_m - last_refresh_m) > 600.0:
                        self._last_winrate_refresh_m = now_m
                        import threading as _threading

                        def _bg_refresh_wr() -> None:
                            try:
                                from tinvest_signal_engine.services.phase6_audit import (
                                    refresh_pattern_confidence_stats,
                                )

                                refresh_pattern_confidence_stats(days=14)
                            except Exception as exc:
                                logger.debug("Background win-rate refresh skipped: %s", exc)

                        _threading.Thread(target=_bg_refresh_wr, daemon=True, name="wr-refresh").start()

                if is_directional_pattern_type(signal.signal_type) and isinstance(reg_stats_dict, dict):
                    chosen_reg_stats = select_regime_pattern_stats(
                        reg_stats_dict,
                        signal_type=signal.signal_type,
                        current_regime=cur_regime_bucket,
                    )
                    if chosen_reg_stats is not None:
                        signal.payload["pattern_confidence_ru"] = format_regime_confidence_badge_ru(
                            chosen_reg_stats
                        )
                        if chosen_reg_stats.dampened:
                            signal.payload["pattern_dampened"] = True
                            cur_r_mult = float(signal.payload.get("pattern_notional_multiplier") or 1.0)
                            signal.payload["pattern_notional_multiplier"] = max(
                                cur_r_mult,
                                chosen_reg_stats.notional_multiplier,
                            )

                if (
                    not signal.payload.get("pattern_confidence_ru")
                    and not is_volatility_context_detector(signal.signal_type)
                ):
                    wr_pct = resolve_signal_win_rate_pct(
                        signal_type=signal.signal_type,
                        current_regime=cur_regime_bucket,
                        regime_stats_payload=reg_stats_dict,
                        stats_14d_payload=stats_14d_dict,
                        shadow_audit_payload=shadow_audit_dict,
                        min_samples=1,
                    )
                    if wr_pct is not None:
                        signal.payload["pattern_confidence_ru"] = f"📊 Винрейт: {wr_pct:.0f}%"

            calibrated = calibrate_short_term_levels(
                signal.payload,
                ticker=signal.ticker,
                signal_type=signal.signal_type,
            )
            if calibrated.get("levels_calibrated"):
                signal.payload.update(calibrated)

            plan = extract_trade_sizing(
                signal.payload,
                signal_type=signal.signal_type,
                risk_rub=risk_rub,
            )
            if plan is not None:
                signal.payload["trade_sizing_html"] = format_trade_sizing_html(plan)

            # Pillar 2: Silent Move ("40 feeds quiet") & T-Bank Pulse crowd divergence badges (0 LLM tokens)
            if rc is not None:
                try:
                    from datetime import datetime

                    from tinvest_signal_engine.adapters.news_hub import (
                        RedisNewsHubStore,
                    )
                    from tinvest_signal_engine.domain.news_flow_anomaly import (
                        NewsFlowAnomaly,
                        evaluate_silent_move_badge,
                    )

                    recent_news = RedisNewsHubStore(rc).get_recent_news(
                        signal.ticker,
                        max_age_hours=6,
                        limit=1,
                    )
                    p_cur = signal.payload or {}
                    px_chg = p_cur.get("price_change_pct") or p_cur.get("return_pct") or p_cur.get("change_pct")
                    vol_rat = p_cur.get("volume_ratio")
                    silent_badge = evaluate_silent_move_badge(
                        ticker=signal.ticker,
                        price_change_pct=float(px_chg) if px_chg is not None else None,
                        volume_ratio=float(vol_rat) if vol_rat is not None else None,
                        recent_news_count=len(recent_news),
                        total_feeds=40,
                    )
                    if silent_badge:
                        signal.payload["news_anomaly_badge_ru"] = silent_badge
                        anom = NewsFlowAnomaly(
                            kind="SILENT_MOVE",
                            ticker=signal.ticker.upper().split("_", maxsplit=1)[0],
                            title_ru=f"Импульс {signal.signal_type} без новостей",
                            detail_ru=silent_badge,
                            detected_at=datetime.now(tz=UTC),
                            move_pct=float(px_chg or 0.0),
                            news_count=0,
                        )
                        raw_list = rc.get("news:anomalies:v1")
                        existing_anoms: list[dict[str, object]] = []
                        if raw_list:
                            txt = raw_list.decode("utf-8") if isinstance(raw_list, (bytes, bytearray)) else str(raw_list)
                            loaded = _json.loads(txt)
                            if isinstance(loaded, list):
                                existing_anoms = loaded
                        existing_anoms.insert(0, anom.to_dict())
                        rc.set("news:anomalies:v1", _json.dumps(existing_anoms[:40], ensure_ascii=False), ex=43_200)
                except Exception as exc:
                    logger.debug("Silent move badge skipped: %s", exc)

                try:
                    from tinvest_signal_engine.adapters.tbank_pulse_crowd import (
                        load_pulse_crowd_from_redis,
                    )
                    from tinvest_signal_engine.domain.pulse_crowd import (
                        format_crowd_signal_badge,
                    )

                    base_t = signal.ticker.upper().split("_", maxsplit=1)[0]
                    crowd_map = load_pulse_crowd_from_redis(rc)
                    crowd_badge = format_crowd_signal_badge(crowd_map.get(base_t))
                    if crowd_badge:
                        signal.payload["crowd_divergence_badge_ru"] = crowd_badge
                except Exception as exc:
                    logger.debug("Crowd divergence badge skipped: %s", exc)

                try:
                    from tinvest_signal_engine.adapters.redis_global_venues import (
                        RedisGlobalVenueStore,
                    )
                    from tinvest_signal_engine.domain.global_venues import (
                        format_signal_global_context_ru,
                    )

                    gv_store = RedisGlobalVenueStore(rc)
                    gv_quotes = gv_store.load_quotes()
                    if gv_quotes:
                        gv_ctx = format_signal_global_context_ru(
                            signal.ticker,
                            gv_quotes,
                            gv_store.load_snapshot(),
                        )
                        if gv_ctx:
                            signal.payload["global_venue_context_ru"] = gv_ctx
                except Exception as exc:
                    logger.debug("Global venue signal context skipped: %s", exc)
        except Exception as exc:
            logger.debug("Trader/sizing enrichment skipped: %s", exc)

    def _check_pre_entry_alignment(self, signal: TriggerSignal) -> str | None:
        """Gate counter-trend intraday entries opposing 1h momentum or session VWAP (fail-open)."""
        try:
            direction = resolve_signal_direction(
                signal.signal_type, signal.payload, signal.metric_value
            )
            if direction not in {"long", "short"}:
                return None
            import json as _json

            from tinvest_signal_engine.services.market_pulse import build_redis_client

            rc = build_redis_client()
            if rc is None:
                return None
            raw_prices = rc.get("market:moex:prices")
            if not raw_prices:
                return None
            txt = (
                raw_prices.decode("utf-8")
                if isinstance(raw_prices, (bytes, bytearray))
                else str(raw_prices)
            )
            prices = _json.loads(txt)
            if not isinstance(prices, dict):
                return None
            hit = lookup_moex_record(signal.instrument_id, prices) or lookup_moex_record(
                signal.ticker, prices
            )
            if not hit or not isinstance(hit[1], dict):
                return None
            rec = hit[1]
            p = signal.payload or {}
            entry_px = 0.0
            for k in ("price", "current_price", "last_price", "entry_price"):
                v = p.get(k)
                if isinstance(v, (int, float)) and v > 0:
                    entry_px = float(v)
                    break
            if entry_px <= 0:
                entry_px = float(rec.get("last") or 0.0)
            if entry_px <= 0:
                return None
            raw_60m = rec.get("px_60m_ago")
            raw_vwap = rec.get("main_vwap")
            verdict = evaluate_pre_entry_alignment(
                signal_type=signal.signal_type,
                direction=direction,
                entry_price=entry_px,
                px_60m_ago=float(raw_60m) if isinstance(raw_60m, (int, float)) and raw_60m > 0 else None,
                session_vwap=float(raw_vwap) if isinstance(raw_vwap, (int, float)) and raw_vwap > 0 else None,
                at_utc=signal.detected_at,
            )
        except Exception as exc:
            logger.debug("Pre-entry alignment check skipped (fail-open): %s", exc)
            return None
        else:
            return None if verdict.allowed else verdict.reason

    def _register_signal_lifecycle(self, signal: TriggerSignal, telegram: TelegramAlertSink) -> None:
        """Index delivered directional signals for +15m/+1h Copilot follow-up and +1R replies."""
        try:
            from datetime import datetime

            from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
                RedisSignalLifecycleStore,
            )
            from tinvest_signal_engine.domain.pattern_adaptation import (
                is_volatility_context_detector,
            )
            from tinvest_signal_engine.domain.signal_clustering import (
                normalize_cluster_direction,
            )
            from tinvest_signal_engine.domain.signal_lifecycle import (
                SignalFollowupRecord,
                TrackedSignal,
                build_opposite_reversal_update,
                find_opposite_active_signals,
            )
            from tinvest_signal_engine.domain.trade_sizing import extract_trade_sizing
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            if is_volatility_context_detector(signal.signal_type):
                return
            msg_id = getattr(telegram, "last_message_id", None)
            if not msg_id:
                return
            rc = build_redis_client()
            if rc is None:
                return
            store = RedisSignalLifecycleStore(rc)
            now_utc = datetime.now(tz=UTC)
            p = signal.payload or {}

            plan = extract_trade_sizing(signal.payload, signal_type=signal.signal_type)
            entry_px = plan.entry_price if plan is not None else 0.0
            if entry_px <= 0:
                for k in ("price", "last_price", "entry_price", "current_price"):
                    v = p.get(k)
                    if v is not None:
                        try:
                            import math as _math

                            fv = float(v)
                            if _math.isfinite(fv) and fv > 0:
                                entry_px = fv
                                break
                        except (TypeError, ValueError):
                            continue
            if entry_px <= 0 and signal.metric_value is not None and signal.metric_value > 0:
                # Avoid storing z-scores/bps as price; only accept explicit price payloads
                entry_px = 0.0

            dir_norm = (
                plan.direction
                if plan is not None
                else normalize_cluster_direction(str(p.get("direction") or signal.signal_type))
            )
            if entry_px > 0 and dir_norm in {"long", "short"}:
                store.save_followup(
                    SignalFollowupRecord(
                        signal_id=str(signal.signal_id),
                        ticker=signal.ticker,
                        instrument_id=signal.instrument_id,
                        signal_type=signal.signal_type,
                        direction=dir_norm,
                        entry_price=entry_px,
                        chat_id=str(telegram.chat_id),
                        message_id=int(msg_id),
                        opened_at=now_utc,
                        entry_regime=str(p.get("market_regime_bucket") or "UNKNOWN"),
                        stop_price=plan.stop_price if plan is not None else None,
                    )
                )

            if entry_px > 0 and dir_norm in {"long", "short"}:
                try:
                    opposites = find_opposite_active_signals(
                        store.list_active(),
                        ticker=signal.ticker,
                        new_direction=dir_norm,
                        chat_id=str(telegram.chat_id),
                        message_thread_id=telegram.message_thread_id,
                        exclude_signal_id=str(signal.signal_id),
                    )
                    for old in opposites:
                        _closed, rev_upd = build_opposite_reversal_update(
                            old,
                            new_direction=dir_norm,
                            current_price=entry_px,
                            now=now_utc,
                        )
                        store.remove(old.signal_id)
                        old_rec = store.load_followup_by_message(old.chat_id, old.message_id)
                        if old_rec is not None:
                            from dataclasses import replace as _dc_replace

                            signed_ret_bps = rev_upd.return_pct * 100.0
                            closed_rec = _dc_replace(
                                old_rec,
                                post_status="INVALIDATED",
                                last_price=entry_px,
                                mfe_bps=max(float(getattr(old_rec, "mfe_bps", 0.0) or 0.0), signed_ret_bps),
                                mae_bps=min(float(getattr(old_rec, "mae_bps", 0.0) or 0.0), signed_ret_bps),
                                updated_at=now_utc,
                            )
                            store.save_followup(closed_rec)
                            store.remove_followup_from_index(old.chat_id, old.message_id)
                        with contextlib.suppress(Exception):
                            telegram.send_reply(
                                reply_to_message_id=old.message_id,
                                text=rev_upd.reply_html,
                            )
                except Exception as exc:
                    logger.debug("Opposite signal reversal handling skipped: %s", exc)
                sign = 1.0 if dir_norm == "long" else -1.0
                stop_px = plan.stop_price if plan is not None else round(entry_px * (1.0 - sign * 0.005), 6)
                target_px = plan.target_price if plan is not None else round(entry_px * (1.0 + sign * 0.008), 6)
                tracked = TrackedSignal(
                    signal_id=str(signal.signal_id),
                    ticker=signal.ticker,
                    instrument_id=signal.instrument_id,
                    signal_type=signal.signal_type,
                    direction=dir_norm,
                    entry_price=entry_px,
                    stop_price=stop_px,
                    target_price=target_px,
                    chat_id=str(telegram.chat_id),
                    message_id=int(msg_id),
                    message_thread_id=telegram.message_thread_id,
                    opened_at=now_utc,
                    dynamic_exit_mode=True,
                )
                store.save(tracked)
        except Exception as exc:
            logger.debug("Lifecycle registration skipped: %s", exc)

    def _current_webhook_sink(self) -> WebhookAlertSink:
        current = load_secret("ALERT_WEBHOOK_URL", service_name="delivery_worker")
        webhook_url = self._webhook.webhook_url if current is None else current
        return WebhookAlertSink(webhook_url)

    def _resolve_swing_message_thread_id(self) -> int | None:
        thread_raw = (
            os.getenv("SWING_TELEGRAM_MESSAGE_THREAD_ID")
            or load_secret("SWING_TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
            or ""
        ).strip()
        if not thread_raw and os.getenv("SWING_TELEGRAM_MESSAGE_THREAD_ID") is None:
            secret_file = Path(
                "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/swing-telegram-message-thread-id"
            )
            try:
                if secret_file.is_file():
                    thread_raw = secret_file.read_text(encoding="utf-8").strip()
            except OSError as exc:
                logger.debug("Swing thread secret file unreadable: %s", exc)
        if not thread_raw:
            return None
        try:
            return int(thread_raw)
        except ValueError:
            return None

    def _current_telegram_sink(
        self,
        *,
        session_alert: bool = False,
        swing: bool = False,
    ) -> TelegramAlertSink:
        prefix = "SESSION_ALERT_" if session_alert else ""
        configured = self._session_telegram if session_alert else self._telegram
        current_bot_token = load_secret(
            prefix + "TELEGRAM_BOT_TOKEN", service_name="delivery_worker"
        )
        bot_token = (
            configured.bot_token
            if current_bot_token is None
            else current_bot_token
        )
        current_chat_id = load_secret(
            prefix + "TELEGRAM_CHAT_ID", service_name="delivery_worker"
        )
        chat_id = (
            configured.chat_id if current_chat_id is None else current_chat_id
        )
        thread_raw = load_secret(
            prefix + "TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker"
        )
        message_thread_id = configured.message_thread_id
        if thread_raw is not None:
            stripped_thread = thread_raw.strip()
            message_thread_id = int(stripped_thread) if stripped_thread else None
        if swing:
            swing_thread_id = self._resolve_swing_message_thread_id()
            if swing_thread_id is not None:
                message_thread_id = swing_thread_id
        return TelegramAlertSink(
            bot_token=bot_token,
            chat_id=chat_id,
            message_thread_id=message_thread_id,
            client=telegram_http_client(),
            attach_action_keyboard=not session_alert and not swing,
            attach_feedback_buttons=(
                False if (session_alert or swing) else self._signal_feedback_buttons_enabled
            ),
        )

    def close(self) -> None:
        self._webhook.close()
        self._telegram.close()
        self._session_telegram.close()


class ResilientTelegramProxyClient:
    """HTTPS proxy client for Telegram API with transport retries and instant proxy failover."""

    def __init__(
        self,
        *,
        primary_proxy: str,
        fallback_proxy: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        self._timeout = timeout
        self._primary_proxy = primary_proxy
        self._fallback_proxy = (
            fallback_proxy
            if fallback_proxy and fallback_proxy.strip() != primary_proxy.strip()
            else None
        )
        self._primary = httpx.Client(
            timeout=timeout,
            trust_env=False,
            transport=httpx.HTTPTransport(proxy=primary_proxy, retries=2),
        )
        self._fallback = (
            httpx.Client(
                timeout=timeout,
                trust_env=False,
                transport=httpx.HTTPTransport(proxy=self._fallback_proxy, retries=2),
            )
            if self._fallback_proxy
            else None
        )

    def _reset_primary(self) -> None:
        with contextlib.suppress(Exception):
            self._primary.close()
        self._primary = httpx.Client(
            timeout=self._timeout,
            trust_env=False,
            transport=httpx.HTTPTransport(proxy=self._primary_proxy, retries=2),
        )

    def request(self, method: str, url: str, **kwargs: object) -> httpx.Response:
        try:
            return self._primary.request(method, url, **kwargs)  # type: ignore[arg-type]
        except (
            httpx.ConnectError,
            httpx.RemoteProtocolError,
            httpx.ProxyError,
            httpx.TimeoutException,
        ) as primary_exc:
            self._reset_primary()
            if self._fallback is not None:
                try:
                    return self._fallback.request(method, url, **kwargs)  # type: ignore[arg-type]
                except Exception:
                    raise primary_exc from None
            return self._primary.request(method, url, **kwargs)  # type: ignore[arg-type]

    def get(self, url: str, **kwargs: object) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: object) -> httpx.Response:
        return self.request("POST", url, **kwargs)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._primary.close()
        if self._fallback is not None:
            with contextlib.suppress(Exception):
                self._fallback.close()

    def __enter__(self) -> ResilientTelegramProxyClient:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


def telegram_http_client(
    *, timeout: float = 10.0
) -> httpx.Client | TelegramMultiAddressHttpClient | ResilientTelegramProxyClient:
    """Use the operator's HTTPS proxy with automatic retry and failover to secondary egress."""
    if os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() in {"1", "true", "yes"}:
        # The system HTTPS transport also supports VPN synthetic DNS addresses.
        return httpx.Client(timeout=timeout, trust_env=False)
    primary = (
        os.environ.get("TELEGRAM_HTTPS_PROXY")
        or os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or ""
    ).strip()
    fallback = (
        os.environ.get("TELEGRAM_FALLBACK_HTTPS_PROXY")
        or os.environ.get("GEMINI_HTTPS_PROXY")
        or ""
    ).strip()
    if primary:
        return ResilientTelegramProxyClient(
            primary_proxy=primary,
            fallback_proxy=fallback or None,
            timeout=timeout,
        )
    if fallback:
        return ResilientTelegramProxyClient(
            primary_proxy=fallback,
            fallback_proxy=None,
            timeout=timeout,
        )
    return TelegramMultiAddressHttpClient()
