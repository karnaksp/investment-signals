"""Adapter from the legacy detector model to reliable-processing records."""

from __future__ import annotations

import json
import logging
import time
import zlib
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import uuid4
from zoneinfo import ZoneInfo

from tinvest_signal_engine.adapters.signal_turnover import normalize_signal_turnover
from tinvest_signal_engine.application.reliable_processing import (
    DetectionBatch,
    DetectorConfigAcknowledgement,
    DetectorConfigAcknowledgementSink,
    DetectorStateCheckpoint,
)
from tinvest_signal_engine.config import (
    RuntimeSettings,
    load_detector_config,
    load_secret,
)
from tinvest_signal_engine.delivery_policy import DELIVERY_DELIVERED, DeliveryPolicy
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.detector_state_persist import (
    export_instrument_state,
    replace_instrument_states,
)
from tinvest_signal_engine.domain.bond_convergence import (
    BOND_CONVERGENCE_EVENT_TYPE,
    BOND_CONVERGENCE_MAX_DELIVERY_AGE_SECONDS,
    BOND_CONVERGENCE_SIGNAL_TYPE,
    bond_convergence_freshness,
)
from tinvest_signal_engine.domain.configuration import content_version
from tinvest_signal_engine.domain.delivery_recovery import (
    DeliveryFreshnessDecision,
)
from tinvest_signal_engine.domain.market_schedule import MarketSchedule
from tinvest_signal_engine.domain.reliable_processing import (
    DeliveryTarget,
    PreparedSignal,
    SignalRecord,
)
from tinvest_signal_engine.models import NormalizedEvent, TriggerSignal
from tinvest_signal_engine.redis_detector_state import flush_detector_to_redis
from tinvest_signal_engine.serialization import json_dumps_bytes
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from tinvest_signal_engine.adapters.futures_curve_runtime import (
        FuturesCurveRuntimeAdapter,
    )
    from tinvest_signal_engine.application.delivery_recovery import (
        DeliveryRecoveryGuard,
    )

logger = logging.getLogger(__name__)
_STATE_SCHEMA_VERSION_V1 = "detector-state-v1"
_STATE_SCHEMA_VERSION = "detector-state-v2-zlib"


class LegacyDetectionAdapter:
    def __init__(
        self,
        settings: RuntimeSettings,
        *,
        delivered_count_since: Callable[..., int],
        checkpoints: Sequence[DetectorStateCheckpoint] = (),
        config_ack_sink: DetectorConfigAcknowledgementSink | None = None,
        detector_instance_id: str | None = None,
        delivery_recovery_guard: DeliveryRecoveryGuard | None = None,
        futures_curve: FuturesCurveRuntimeAdapter | None = None,
        checkpoint_interval_seconds: float = 0.0,
    ) -> None:
        self._settings = settings
        self._config_ack_sink = config_ack_sink
        self._detector_instance_id = detector_instance_id or str(uuid4())
        self._delivery_recovery_guard = delivery_recovery_guard
        self._futures_curve = futures_curve
        self._checkpoint_interval_seconds = max(0.0, float(checkpoint_interval_seconds))
        self._cached_checkpoints: dict[str, tuple[float, DetectorStateCheckpoint]] = {}
        self._last_redis_flush = 0.0
        self._last_curve_flush = 0.0
        self._market_schedule = MarketSchedule.from_strings(
            timezone_name=settings.market_schedule_timezone,
            collection_start=settings.market_collection_start,
            collection_end=settings.market_collection_end,
            signal_start=settings.market_signal_start,
            signal_end=settings.market_signal_end,
        )
        self._configured_instruments_count = 0
        self._loaded_detector_config_version = self._read_detector_config_version()
        self._detector = self._build_detector(
            detector_config_version=self._loaded_detector_config_version,
        )
        self._ack_detector_config("loaded", self._detector_config_version())
        self.replace_state(checkpoints)
        self._detector_mtime = settings.detector_path.stat().st_mtime
        self._overrides_mtime = self._current_overrides_mtime()
        self._last_config_poll = time.monotonic()
        self._policy = DeliveryPolicy(
            settings,
            delivered_count_since=(
                lambda since, instrument_id, signal_type: delivered_count_since(
                    since=since,
                    instrument_id=instrument_id,
                    signal_type=signal_type,
                )
            ),
        )

    def detect(self, payload: dict[str, object]) -> tuple[PreparedSignal, ...]:
        return self.detect_batch(payload).signals

    def detect_batch(self, payload: dict[str, object]) -> DetectionBatch:
        self._maybe_reload()
        event = NormalizedEvent.from_dict(payload)
        signals = self._detector.process(
            event,
            emit_signals=(
                (
                    event.event_type == BOND_CONVERGENCE_EVENT_TYPE
                    or self._market_schedule.is_signal_emission_active(
                        event.source_time
                    )
                )
                and not bool(event.payload.get("recovery_backfill"))
                and not (self._futures_curve is not None
                         and self._futures_curve.is_secondary(event.instrument_id))
            ),
        )
        if self._futures_curve is not None:
            curve_signals = self._futures_curve.process(
                event,
                emit_signals=(self._market_schedule.is_signal_emission_active(event.source_time)
                              and not bool(event.payload.get("recovery_backfill"))),
            )
            signals = list(signals) + [replace(
                signal,
                expectation_catalog_version=self._settings.expectation_catalog_version,
                delivery_config_version=self._settings.delivery_config_version,
                cost_model_version=self._settings.cost_model_version,
                provenance_status="complete" if all((
                    self._settings.expectation_catalog_version,
                    self._settings.delivery_config_version,
                    self._settings.cost_model_version,
                    signal.detector_config_version,
                )) else "legacy",
            ) for signal in curve_signals]
        observations = self._detector.drain_observations()
        signals = self._detector.enrich_signals_with_unary(signals)
        prepared: list[PreparedSignal] = []
        for signal in signals:
            normalized = normalize_signal_turnover(signal, self._settings.instruments_path)
            enriched = enrich_signal_for_delivery(normalized, llm_service=False)
            governed = self._govern_delivery(enriched)
            targets = (
                self._delivery_targets()
                if governed.payload.get("delivery_status") == DELIVERY_DELIVERED
                else ()
            )
            prepared.append(
                PreparedSignal(
                    signal=_signal_record(governed),
                    delivery_targets=targets,
                )
            )
        now_mono = time.monotonic()
        current_cfg_version = self._detector_config_version()
        cached_entry = self._cached_checkpoints.get(event.instrument_id)
        if (
            self._checkpoint_interval_seconds > 0.0
            and not prepared
            and cached_entry is not None
            and (now_mono - cached_entry[0]) < self._checkpoint_interval_seconds
            and cached_entry[1].detector_config_version == current_cfg_version
        ):
            checkpoint = cached_entry[1]
        else:
            state_payload = _compress_state_payload(
                json_dumps_bytes(
                    export_instrument_state(self._detector, event.instrument_id)
                )
            )
            checkpoint = DetectorStateCheckpoint(
                instrument_id=event.instrument_id,
                state_schema_version=_STATE_SCHEMA_VERSION,
                detector_config_version=current_cfg_version,
                payload=state_payload,
                payload_sha256=sha256(state_payload).digest(),
            )
            self._cached_checkpoints[event.instrument_id] = (now_mono, checkpoint)
        return DetectionBatch(tuple(prepared), observations, checkpoint)

    def _govern_delivery(self, signal: TriggerSignal) -> TriggerSignal:
        if self._delivery_recovery_guard is None:
            return self._policy.apply(signal)
        if signal.signal_type == BOND_CONVERGENCE_SIGNAL_TYPE:
            now = self._delivery_recovery_guard.clock()
            if signal.source_event_at is None:
                freshness = DeliveryFreshnessDecision(
                    allow_external_delivery=False,
                    reason_code="bond_convergence_time_unavailable",
                    event_age_seconds=None,
                    maximum_event_age_seconds=BOND_CONVERGENCE_MAX_DELIVERY_AGE_SECONDS,
                    source_session=None,
                    evaluated_session=now.astimezone(ZoneInfo("Europe/Moscow")).date().isoformat(),
                )
            else:
                freshness = bond_convergence_freshness(
                    source_event_at=signal.source_event_at,
                    detected_at=signal.detected_at,
                    evaluated_at=now,
                )
            if not freshness.allow_external_delivery:
                self._delivery_recovery_guard.metrics.stale_delivery_suppressed(
                    reason_code=freshness.reason_code,
                    signal_type=signal.signal_type,
                )
        else:
            freshness = self._delivery_recovery_guard.evaluate(
                source_event_at=signal.source_event_at,
                signal_type=signal.signal_type,
            )
        if freshness.allow_external_delivery:
            return self._policy.apply(signal)
        return self._policy.suppress(
            signal,
            reason_code=freshness.reason_code,
            rule="delivery_recovery_freshness_v1",
            metadata={
                "delivery_event_age_seconds": freshness.event_age_seconds,
                "delivery_max_event_age_seconds": (freshness.maximum_event_age_seconds),
                "delivery_source_session": freshness.source_session,
                "delivery_evaluated_session": freshness.evaluated_session,
                "delivery_recovery_only": True,
            },
        )

    def replace_state(
        self,
        checkpoints: Sequence[DetectorStateCheckpoint],
    ) -> None:
        if getattr(self, "_state_loaded", False) and self._futures_curve is not None:
            self._futures_curve.reset_after_rollback()
        payloads: list[dict[str, object]] = []
        for checkpoint in checkpoints:
            if checkpoint.state_schema_version not in {
                _STATE_SCHEMA_VERSION_V1,
                _STATE_SCHEMA_VERSION,
            }:
                raise ValueError("unsupported detector checkpoint schema")
            if sha256(checkpoint.payload).digest() != checkpoint.payload_sha256:
                raise ValueError("detector checkpoint checksum mismatch")
            payload = checkpoint.payload
            if checkpoint.state_schema_version == _STATE_SCHEMA_VERSION:
                try:
                    payload = zlib.decompress(payload)
                except zlib.error as error:
                    raise ValueError("detector checkpoint compression is invalid") from error
            decoded = json.loads(payload)
            if not isinstance(decoded, dict):
                raise ValueError("detector checkpoint must contain an object")
            if decoded.get("instrument_id") != checkpoint.instrument_id:
                raise ValueError("detector checkpoint instrument mismatch")
            payloads.append(decoded)
        replace_instrument_states(self._detector, payloads)
        self._cached_checkpoints.clear()
        self._state_loaded = True

    def checkpoint(self) -> None:
        if self._checkpoint_interval_seconds <= 0.0:
            self.flush_checkpoints()
            return
        now = time.monotonic()
        redis_interval = max(60.0, self._checkpoint_interval_seconds * 4.0)
        if now - self._last_redis_flush >= redis_interval:
            flush_detector_to_redis(self._detector, self._settings.redis_url)
            self._last_redis_flush = time.monotonic()
        if self._futures_curve is not None and (
            now - self._last_curve_flush >= self._checkpoint_interval_seconds
        ):
            self._futures_curve.checkpoint()
            self._last_curve_flush = time.monotonic()

    def flush_checkpoints(self) -> None:
        flush_detector_to_redis(self._detector, self._settings.redis_url)
        now = time.monotonic()
        self._last_redis_flush = now
        if self._futures_curve is not None:
            self._futures_curve.checkpoint()
            self._last_curve_flush = now

    def _build_detector(self, *, detector_config_version: str) -> SignalDetector:
        loaded = load_detector_config(
            self._settings.detector_path,
            self._settings.detector_overrides_path,
        )
        self._configured_instruments_count = len(loaded.per_instrument)
        return SignalDetector(
            loaded.default,
            loaded.per_instrument,
            lead_lag_pairs=loaded.lead_lag_pairs,
            expectation_catalog_version=(self._settings.expectation_catalog_version),
            detector_config_version=detector_config_version,
            delivery_config_version=self._settings.delivery_config_version,
            cost_model_version=self._settings.cost_model_version,
        )

    def _detector_config_version(self) -> str:
        # Checkpoint provenance belongs to the configuration actually loaded in
        # memory. Reading mounted YAML here adds host I/O to every market event
        # and can label old detector state with an unaccepted configuration.
        return self._loaded_detector_config_version

    def _read_detector_config_version(self) -> str:
        if self._settings.detector_config_version:
            return self._settings.detector_config_version
        paths = (
            self._settings.detector_path,
            self._settings.detector_overrides_path,
        )
        return content_version(path.read_bytes() for path in paths if path.exists())

    def _current_overrides_mtime(self) -> float | None:
        path = self._settings.detector_overrides_path
        return path.stat().st_mtime if path.exists() else None

    def _maybe_reload(self) -> None:
        interval = self._settings.config_reload_interval_seconds
        now = time.monotonic()
        if interval <= 0 or now - self._last_config_poll < interval:
            return
        self._last_config_poll = now
        detector_mtime = self._settings.detector_path.stat().st_mtime
        overrides_mtime = self._current_overrides_mtime()
        if (
            detector_mtime == self._detector_mtime
            and overrides_mtime == self._overrides_mtime
        ):
            return
        self.flush_checkpoints()
        payloads = [
            export_instrument_state(self._detector, instrument_id)
            for instrument_id in set(self._detector.instrument_states)
            | set(self._detector.mid_track)
        ]
        candidate_version = self._read_detector_config_version()
        try:
            replacement = self._build_detector(detector_config_version=candidate_version)
            replace_instrument_states(replacement, payloads)
        except Exception:
            self._ack_detector_config(
                "failed",
                candidate_version,
                failure_reason_code="detector_config_reload_failed",
            )
            raise
        self._detector = replacement
        self._loaded_detector_config_version = candidate_version
        self._detector_mtime = detector_mtime
        self._overrides_mtime = overrides_mtime
        self._ack_detector_config("loaded", self._detector_config_version())
        logger.info(
            "Reloaded detector config from %s (+ %s)",
            self._settings.detector_path,
            self._settings.detector_overrides_path,
        )

    def _ack_detector_config(
        self,
        status: str,
        detector_config_version: str,
        *,
        failure_reason_code: str | None = None,
    ) -> None:
        if self._config_ack_sink is None:
            return
        self._config_ack_sink.persist_detector_config_ack(
            DetectorConfigAcknowledgement(
                detector_instance_id=self._detector_instance_id,
                detector_config_version=detector_config_version,
                status=status,
                loaded_at=datetime.now(UTC),
                configured_instruments_count=self._configured_instruments_count,
                failure_reason_code=failure_reason_code,
            )
        )

    def _delivery_targets(self) -> tuple[DeliveryTarget, ...]:
        targets: list[DeliveryTarget] = []
        current_webhook = load_secret("ALERT_WEBHOOK_URL", service_name="detector")
        alert_webhook_url = (
            self._settings.alert_webhook_url
            if current_webhook is None
            else current_webhook
        )
        current_bot_token = load_secret("TELEGRAM_BOT_TOKEN", service_name="detector")
        telegram_bot_token = (
            self._settings.telegram_bot_token
            if current_bot_token is None
            else current_bot_token
        )
        current_chat_id = load_secret("TELEGRAM_CHAT_ID", service_name="detector")
        telegram_chat_id = (
            self._settings.telegram_chat_id
            if current_chat_id is None
            else current_chat_id
        )
        telegram_thread_raw = load_secret(
            "TELEGRAM_MESSAGE_THREAD_ID", service_name="detector"
        )
        telegram_message_thread_id = self._settings.telegram_message_thread_id
        if telegram_thread_raw is not None:
            stripped_thread = telegram_thread_raw.strip()
            telegram_message_thread_id = (
                int(stripped_thread) if stripped_thread else None
            )
        if alert_webhook_url:
            targets.append(DeliveryTarget("webhook", alert_webhook_url))
        if telegram_bot_token and telegram_chat_id:
            targets.append(
                DeliveryTarget(
                    "telegram",
                    f"{telegram_chat_id}:{telegram_message_thread_id or ''}",
                )
            )
        return tuple(targets)


def _compress_state_payload(payload: bytes) -> bytes:
    """Reduce PostgreSQL TOAST churn while keeping checkpoint bytes opaque."""
    return zlib.compress(payload, level=1)


def _signal_record(signal: TriggerSignal) -> SignalRecord:
    return SignalRecord(
        signal_id=signal.signal_id,
        detected_at=signal.detected_at,
        instrument_id=signal.instrument_id,
        ticker=signal.ticker,
        class_code=signal.class_code,
        alias=signal.alias,
        source_event_type=signal.source_event_type,
        signal_type=signal.signal_type,
        severity=signal.severity,
        metric_value=signal.metric_value,
        baseline_value=signal.baseline_value,
        z_score=signal.z_score,
        window_seconds=signal.window_seconds,
        summary=signal.summary,
        payload=dict(signal.payload),
        source_event_id=signal.source_event_id,
        source_event_at=signal.source_event_at,
        signal_schema_version=signal.signal_schema_version,
        expectation_catalog_version=signal.expectation_catalog_version,
        detector_config_version=signal.detector_config_version,
        delivery_config_version=signal.delivery_config_version,
        cost_model_version=signal.cost_model_version,
        provenance_status=signal.provenance_status,
    )
