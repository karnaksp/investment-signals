"""HTTP delivery adapters for durable outbox tasks."""

from __future__ import annotations

import logging
import os
from datetime import UTC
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
from tinvest_signal_engine.domain.daily_positions import REPORT_SIGNAL_TYPE
from tinvest_signal_engine.domain.session_open import SESSION_SIGNAL_TYPES
from tinvest_signal_engine.domain.signal_clustering import SignalClusterTracker
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.sinks import TelegramAlertSink, WebhookAlertSink

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask


logger = logging.getLogger(__name__)


class ConfiguredDeliverySender:
    def __init__(self, settings: RuntimeSettings) -> None:
        self._notional_thresholds = DeliveryNotionalThresholds(settings)
        self._instruments_path = settings.instruments_path
        self._cluster_tracker = SignalClusterTracker(window_seconds=60.0)
        self._webhook = WebhookAlertSink(settings.alert_webhook_url)
        self._telegram = TelegramAlertSink(
            bot_token=settings.telegram_bot_token,
            chat_id=settings.telegram_chat_id,
            message_thread_id=settings.telegram_message_thread_id,
        )
        self._session_alert_telegram_enabled = settings.session_alert_telegram_enabled
        self._session_telegram = TelegramAlertSink(
            bot_token=settings.session_alert_telegram_bot_token,
            chat_id=settings.session_alert_telegram_chat_id,
            message_thread_id=settings.session_alert_telegram_message_thread_id,
            attach_action_keyboard=False,
        )

    def send(self, task: DeliveryTask) -> None:
        signal = normalize_signal_turnover(TriggerSignal.from_dict(task.payload), self._instruments_path)
        if not self._notional_thresholds.allows(
            signal.signal_type, signal.payload, class_code=signal.class_code
        ):
            raise DeliveryFailure("notional_below_delivery_threshold")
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
                if self._session_alert_telegram_enabled and is_session_signal:
                    telegram = self._current_telegram_sink(session_alert=True)
                else:
                    telegram = self._current_telegram_sink()
                try:
                    if not telegram.enabled:
                        raise DeliveryFailure("telegram_not_configured")
                    if (signal.signal_type == REPORT_SIGNAL_TYPE
                            and signal.payload.get("daily_report_version") == ASSET_REPORT_VERSION):
                        from tinvest_signal_engine.adapters.telegram_position_cards import (
                            send_position_card,
                        )
                        send_position_card(client=telegram.client, bot_token=telegram.bot_token,
                                           chat_id=telegram.chat_id, message_thread_id=telegram.message_thread_id,
                                           payload=signal.payload)
                    else:
                        if not is_session_signal:
                            ann = self._cluster_tracker.observe(
                                ticker=signal.ticker,
                                direction=str(signal.payload.get("direction") or signal.signal_type),
                                at=signal.detected_at,
                            )
                            if ann is not None:
                                signal.payload["cluster_annotation_ru"] = ann.badge_ru
                            self._attach_trader_and_sizing_context(signal)
                        telegram.send(signal)
                        if not is_session_signal:
                            self._register_signal_lifecycle(signal, telegram)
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
            logger.warning(
                "Delivery HTTP error signal_id=%s signal_type=%s dest=%s attempt=%s status=%s",
                signal.signal_id,
                signal.signal_type,
                task.destination_type,
                task.attempt_count,
                code,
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

    def _attach_trader_and_sizing_context(self, signal: TriggerSignal) -> None:
        """Attach R:R sizing, 14d pattern confidence, and personal watchlist/pos badges (fail-open)."""
        try:
            import json as _json

            from tinvest_signal_engine.adapters.redis_trader_profile import (
                RedisTraderProfileStore,
            )
            from tinvest_signal_engine.domain.trade_sizing import (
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
                raw_stats = rc.get("patterns:stats:14d")
                if raw_stats:
                    text = raw_stats.decode("utf-8") if isinstance(raw_stats, (bytes, bytearray)) else str(raw_stats)
                    st_info = (_json.loads(text) or {}).get(signal.signal_type)
                    if isinstance(st_info, dict) and int(st_info.get("n") or 0) >= 3:
                        med = round(float(st_info.get("median_minutes") or 0))
                        med_part = f", медиана {med} мин" if med > 0 else ""
                        signal.payload["pattern_confidence_ru"] = (
                            f"История 14д: {float(st_info['win_rate_pct']):.0f}% в плюс "
                            f"(n={int(st_info['n'])}{med_part})"
                        )

            plan = extract_trade_sizing(
                signal.payload,
                signal_type=signal.signal_type,
                risk_rub=risk_rub,
            )
            if plan is not None:
                signal.payload["trade_sizing_html"] = format_trade_sizing_html(plan)
        except Exception as exc:
            logger.debug("Trader/sizing enrichment skipped: %s", exc)

    def _register_signal_lifecycle(self, signal: TriggerSignal, telegram: TelegramAlertSink) -> None:
        """Track delivered directional 5m patterns for +1R / target / stop replies."""
        try:
            from datetime import datetime

            from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
                RedisSignalLifecycleStore,
            )
            from tinvest_signal_engine.domain.indicators import (
                FIVE_MINUTE_PATTERN_SIGNAL_TYPES,
            )
            from tinvest_signal_engine.domain.signal_lifecycle import TrackedSignal
            from tinvest_signal_engine.domain.trade_sizing import extract_trade_sizing
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            msg_id = getattr(telegram, "last_message_id", None)
            if not msg_id or signal.signal_type not in FIVE_MINUTE_PATTERN_SIGNAL_TYPES:
                return
            plan = extract_trade_sizing(signal.payload, signal_type=signal.signal_type)
            if plan is None:
                return
            rc = build_redis_client()
            if rc is None:
                return
            tracked = TrackedSignal(
                signal_id=str(signal.signal_id),
                ticker=signal.ticker,
                instrument_id=signal.instrument_id,
                signal_type=signal.signal_type,
                direction=plan.direction,
                entry_price=plan.entry_price,
                stop_price=plan.stop_price,
                target_price=plan.target_price,
                chat_id=str(telegram.chat_id),
                message_id=int(msg_id),
                message_thread_id=telegram.message_thread_id,
                opened_at=datetime.now(tz=UTC),
            )
            RedisSignalLifecycleStore(rc).save(tracked)
        except Exception as exc:
            logger.debug("Lifecycle registration skipped: %s", exc)

    def _current_webhook_sink(self) -> WebhookAlertSink:
        current = load_secret("ALERT_WEBHOOK_URL", service_name="delivery_worker")
        webhook_url = self._webhook.webhook_url if current is None else current
        return WebhookAlertSink(webhook_url)

    def _current_telegram_sink(self, *, session_alert: bool = False) -> TelegramAlertSink:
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
        return TelegramAlertSink(
            bot_token=bot_token,
            chat_id=chat_id,
            message_thread_id=message_thread_id,
            client=telegram_http_client(),
            attach_action_keyboard=not session_alert,
        )

    def close(self) -> None:
        self._webhook.close()
        self._telegram.close()
        self._session_telegram.close()


def telegram_http_client() -> httpx.Client | TelegramMultiAddressHttpClient:
    """Use the operator's HTTPS proxy when direct Telegram egress is blocked."""
    if os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() in {"1", "true", "yes"}:
        # The system HTTPS transport also supports VPN synthetic DNS addresses.
        return httpx.Client(timeout=10.0, trust_env=False)
    if os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy"):
        return httpx.Client(timeout=10.0, trust_env=True)
    return TelegramMultiAddressHttpClient()
