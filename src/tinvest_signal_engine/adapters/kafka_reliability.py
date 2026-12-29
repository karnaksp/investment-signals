"""Kafka adapters and runtime loop for reliable detector processing."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime
from hashlib import sha256
from itertools import pairwise
from time import monotonic, time_ns
from typing import TYPE_CHECKING, Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import CommitFailedError, KafkaTimeoutError
from kafka.structs import OffsetAndMetadata, TopicPartition

from tinvest_signal_engine.application.reliable_processing import (
    BrokerEvent,
    ReliableEventProcessor,
)
from tinvest_signal_engine.application.worker_health import (
    NoopWorkerHealthReporter,
    WorkerHealthReporter,
)
from tinvest_signal_engine.data_quality import (
    log_validation_failure,
    validate_normalized_event_dict,
)
from tinvest_signal_engine.domain.reliable_processing import (
    EventReplayConflict,
    SignalRecord,
)
from tinvest_signal_engine.kafka_proto import (
    build_raw_value_deserializer,
    build_signal_value_serializer,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.schema_registry import (
    register_protobuf_schema,
    schema_subject_for_topic,
)
from tinvest_signal_engine.serialization import (
    json_dumps_bytes,
    kafka_json_serializer,
    to_plain_data,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from tinvest_signal_engine.application.observability import ReliabilityMetrics
    from tinvest_signal_engine.config import RuntimeSettings


logger = logging.getLogger(__name__)

_DETECTOR_MAX_POLL_RECORDS = 500
_DETECTOR_POLL_TIMEOUT_MS = 1_000
_DETECTOR_FETCH_MIN_BYTES = 65_536
_DETECTOR_FETCH_MAX_WAIT_MS = 250
_DETECTOR_MAX_POLL_INTERVAL_MS = 900_000
_CANDLE_MAX_SOURCE_AGE_MS = 390_000


def build_raw_consumer(settings: RuntimeSettings) -> KafkaConsumer:
    max_poll_records = max(
        1,
        int(os.getenv("DETECTOR_MAX_POLL_RECORDS", str(_DETECTOR_MAX_POLL_RECORDS))),
    )
    fetch_min_bytes = max(
        1,
        int(os.getenv("DETECTOR_FETCH_MIN_BYTES", str(_DETECTOR_FETCH_MIN_BYTES))),
    )
    fetch_max_wait_ms = max(
        0,
        int(os.getenv("DETECTOR_FETCH_MAX_WAIT_MS", str(_DETECTOR_FETCH_MAX_WAIT_MS))),
    )
    return KafkaConsumer(
        settings.kafka_raw_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        auto_offset_reset=settings.kafka_auto_offset_reset,
        enable_auto_commit=False,
        group_id=settings.kafka_consumer_group,
        fetch_min_bytes=fetch_min_bytes,
        fetch_max_wait_ms=fetch_max_wait_ms,
        max_poll_records=max_poll_records,
        max_poll_interval_ms=_DETECTOR_MAX_POLL_INTERVAL_MS,
        session_timeout_ms=60_000,
        heartbeat_interval_ms=5_000,
        value_deserializer=build_raw_value_deserializer(
            format_name=settings.kafka_raw_value_format,
        ),
    )


class KafkaSignalPublisher:
    def __init__(self, settings: RuntimeSettings) -> None:
        serializer = _signal_serializer(settings)
        producer_kwargs: dict[str, Any] = {
            "bootstrap_servers": settings.kafka_bootstrap_servers.split(","),
            "acks": "all",
            "retries": 10,
            "max_in_flight_requests_per_connection": 1,
            "linger_ms": settings.kafka_linger_ms,
            "batch_size": settings.kafka_batch_bytes,
            "key_serializer": lambda value: value.encode("utf-8"),
            "value_serializer": serializer,
        }
        compression = _compression_type(settings.kafka_compression_codec)
        if compression is not None:
            producer_kwargs["compression_type"] = compression
        self._producer = KafkaProducer(**producer_kwargs)
        self._topic = settings.kafka_signal_topic
        self._protobuf = settings.kafka_signal_value_format == "protobuf"

    def publish(self, signals: Sequence[SignalRecord]) -> None:
        futures = []
        for signal in signals:
            trigger = _trigger_signal(signal)
            value: Any = trigger if self._protobuf else trigger.to_dict()
            futures.append(
                self._producer.send(
                    self._topic,
                    key=signal.instrument_id,
                    value=value,
                )
            )
        for future in futures:
            future.get(timeout=30)

    def close(self) -> None:
        self._producer.flush(timeout=30)
        self._producer.close(timeout=30)


class KafkaDlqPublisher:
    def __init__(self, settings: RuntimeSettings) -> None:
        self._topic = settings.kafka_raw_dlq_topic
        self._producer = KafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
            acks="all",
            retries=10,
            max_in_flight_requests_per_connection=1,
            key_serializer=lambda value: value.encode("utf-8"),
            value_serializer=kafka_json_serializer,
        )

    def publish(
        self,
        message: Any,
        *,
        reason_code: str,
        details: Sequence[str],
    ) -> None:
        raw = message.value
        event_id = str(raw.get("event_id") or "") if isinstance(raw, dict) else ""
        envelope = {
            "reason_code": reason_code,
            "details": list(details),
            "source": {
                "topic": str(message.topic),
                "partition": int(message.partition),
                "offset": int(message.offset),
            },
            "event": to_plain_data(raw),
        }
        self._producer.send(
            self._topic,
            key=event_id or f"{message.partition}:{message.offset}",
            value=envelope,
        ).get(timeout=30)

    def close(self) -> None:
        self._producer.flush(timeout=30)
        self._producer.close(timeout=30)


class ReliableDetectorRuntime:
    def __init__(
        self,
        *,
        consumer: Any,
        processor: ReliableEventProcessor,
        signal_publisher: KafkaSignalPublisher,
        dlq_publisher: KafkaDlqPublisher,
        metrics: ReliabilityMetrics,
        checkpoint: Callable[[], None],
        health: WorkerHealthReporter | None = None,
        max_lag_fast_forward_seconds: int | None = None,
        clock_ms: Callable[[], int] = lambda: time_ns() // 1_000_000,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._signal_publisher = signal_publisher
        self._dlq_publisher = dlq_publisher
        self._metrics = metrics
        self._checkpoint = checkpoint
        self._health = health or NoopWorkerHealthReporter()
        self._max_lag_fast_forward_seconds = (
            max(0, int(max_lag_fast_forward_seconds))
            if max_lag_fast_forward_seconds is not None
            else 0
        )
        self._clock_ms = clock_ms

    def run(self) -> None:
        clean_shutdown = False
        try:
            while True:
                self._health.heartbeat()
                try:
                    processed = self.run_once()
                except (CommitFailedError, KafkaTimeoutError) as error:
                    self._health.failed("kafka_operation_retry")
                    logger.warning(
                        "Detector Kafka operation failed (%s); retained polled "
                        "records will be replayed before the next batch: %s",
                        type(error).__name__,
                        error,
                    )
                    continue
                self._health.succeeded(force=processed > 0)
        except KeyboardInterrupt:
            clean_shutdown = True
            logger.info("Detector service stopped by user")
        except Exception:
            self._health.failed("worker_cycle_failed")
            raise
        finally:
            if clean_shutdown:
                self._checkpoint()
            self._signal_publisher.close()
            self._dlq_publisher.close()
            self._consumer.close()

    def run_once(self) -> int:
        """Poll and safely finish one bounded batch.

        Detection and the PostgreSQL inbox transaction deliberately remain
        event-scoped.  Only the expensive external checkpoint and Kafka commit
        are coalesced.  If a record fails, the successfully completed prefix is
        checkpointed and committed; the failed record and every record after it
        remain uncommitted for replay.
        """
        polled = self._consumer.poll(
            timeout_ms=_DETECTOR_POLL_TIMEOUT_MS,
            max_records=_DETECTOR_MAX_POLL_RECORDS,
        )
        if not polled:
            return 0

        now_ms = self._clock_ms()
        threshold_ms = self._max_lag_fast_forward_seconds * 1_000
        if threshold_ms > 0:
            polled = self._fast_forward_stale_partitions(
                polled,
                now_ms=now_ms,
                threshold_ms=threshold_ms,
            )
            if not polled:
                return 0

        messages = tuple(
            message
            for partition_messages in polled.values()
            for message in partition_messages
        )
        if not messages:
            return 0

        started = monotonic()
        completed: list[Any] = []
        skipped_stale_count = 0
        try:
            process_batch_fn = getattr(self._processor, "process_batch", None)
            if process_batch_fn is None:
                for message in messages:
                    if threshold_ms > 0 and _is_stale_recovered_payload(
                        message.value,
                        now_ms=now_ms,
                        threshold_ms=threshold_ms,
                    ):
                        skipped_stale_count += 1
                        completed.append(message)
                        continue
                    self._process_message(message)
                    completed.append(message)
            else:
                pending_valid: list[tuple[Any, BrokerEvent]] = []
                for message in messages:
                    raw = message.value
                    if not isinstance(raw, dict):
                        self._flush_valid_run(
                            pending_valid, completed, process_batch_fn
                        )
                        self._dead_letter(
                            message,
                            reason_code="invalid_shape",
                            details=(
                                f"expected mapping, got {type(raw).__name__}",
                            ),
                        )
                        completed.append(message)
                        continue
                    issues = validate_normalized_event_dict(raw)
                    if issues:
                        self._flush_valid_run(
                            pending_valid, completed, process_batch_fn
                        )
                        log_validation_failure(errors=issues, sample=raw)
                        self._dead_letter(
                            message,
                            reason_code="invalid_payload",
                            details=tuple(issues),
                        )
                        completed.append(message)
                        continue
                    if threshold_ms > 0 and _is_stale_recovered_payload(
                        raw,
                        now_ms=now_ms,
                        threshold_ms=threshold_ms,
                    ):
                        self._flush_valid_run(
                            pending_valid, completed, process_batch_fn
                        )
                        skipped_stale_count += 1
                        completed.append(message)
                        continue
                    pending_valid.append((message, _broker_event(message, raw)))
                self._flush_valid_run(pending_valid, completed, process_batch_fn)
        except Exception:
            try:
                self._finish_batch(
                    completed,
                    outcome="partial_failure",
                    started=started,
                )
            finally:
                self._rewind_batch(messages)
            raise

        if skipped_stale_count:
            logger.warning(
                "Skipped %d stale recovered event(s) exceeding anti-catchup age (%ds); offsets will commit",
                skipped_stale_count,
                self._max_lag_fast_forward_seconds,
            )

        try:
            self._finish_batch(completed, outcome="completed", started=started)
        except Exception:
            self._rewind_batch(messages)
            raise
        return len(completed)

    def _fast_forward_stale_partitions(
        self,
        polled: dict[Any, Sequence[Any]],
        *,
        now_ms: int,
        threshold_ms: int,
    ) -> dict[Any, Sequence[Any]]:
        """Jump stale Kafka partitions straight to the live end offset."""
        stale_tps: dict[Any, tuple[TopicPartition, Any, float]] = {}
        for tp_key, partition_messages in polled.items():
            if not partition_messages:
                continue
            newest_msg = partition_messages[-1]
            raw_ts = getattr(newest_msg, "timestamp", None)
            if not isinstance(raw_ts, (int, float)) or raw_ts <= 0:
                continue
            lag_ms = now_ms - int(raw_ts)
            if lag_ms > threshold_ms:
                tp = TopicPartition(newest_msg.topic, newest_msg.partition)
                stale_tps[tp_key] = (tp, newest_msg, lag_ms / 1000.0)
        if not stale_tps:
            return polled

        end_offsets_fn = getattr(self._consumer, "end_offsets", None)
        end_map = (
            end_offsets_fn([item[0] for item in stale_tps.values()])
            if callable(end_offsets_fn)
            else {}
        )
        for tp, newest_msg, lag_s in stale_tps.values():
            target_offset = max(int(end_map.get(tp, 0)), int(newest_msg.offset) + 1)
            self._consumer.seek(tp, target_offset)
            self._consumer.commit(offsets={tp: OffsetAndMetadata(target_offset, "")})
            self._metrics.offset_committed()
            logger.warning(
                "Fast-forwarded stale partition %s:%d (lag %.1fs > %ds) from offset %d to live offset %d",
                tp.topic,
                tp.partition,
                lag_s,
                self._max_lag_fast_forward_seconds,
                int(newest_msg.offset),
                target_offset,
            )
        return {k: v for k, v in polled.items() if k not in stale_tps}

    def _rewind_batch(self, messages: Sequence[Any]) -> None:
        """Replay fetched records after an uncertain operation, including commits.

        Poll advances the local consumer position before processing starts.
        Durable inbox deduplication makes replaying a completed prefix safe;
        continuing from that advanced position could skip the unhandled suffix.
        Revoked partitions are recovered from their committed offsets by their
        new owner, so only seek partitions still assigned to this consumer.
        """
        first_offsets: dict[TopicPartition, int] = {}
        for message in messages:
            partition = TopicPartition(message.topic, message.partition)
            first_offsets[partition] = min(
                int(message.offset), first_offsets.get(partition, int(message.offset))
            )
        try:
            assigned = self._consumer.assignment()
            for partition, offset in first_offsets.items():
                if partition in assigned:
                    self._consumer.seek(partition, offset)
        except Exception as error:
            # A failed rewind must terminate the worker; treating its Kafka
            # timeout as retryable would resume from the advanced position.
            logger.exception("Could not rewind failed detector batch")
            raise RuntimeError("detector batch rewind failed; restart required") from error

    def _process_message(self, message: Any) -> None:
        raw = message.value
        if not isinstance(raw, dict):
            self._dead_letter(
                message,
                reason_code="invalid_shape",
                details=(f"expected mapping, got {type(raw).__name__}",),
            )
            return
        issues = validate_normalized_event_dict(raw)
        if issues:
            log_validation_failure(errors=issues, sample=raw)
            self._dead_letter(
                message,
                reason_code="invalid_payload",
                details=tuple(issues),
            )
            return
        event = _broker_event(message, raw)
        self._process_valid_event(message, event)

    def _process_valid_event(self, message: Any, event: BrokerEvent) -> None:
        try:
            self._processor.process(event)
        except EventReplayConflict as conflict:
            self._dead_letter(
                message,
                reason_code="replay_conflict",
                details=(str(conflict),),
            )

    def _flush_valid_run(
        self,
        pending_valid: list[tuple[Any, BrokerEvent]],
        completed: list[Any],
        process_batch_fn: Callable[[Sequence[BrokerEvent]], Any],
    ) -> None:
        if not pending_valid:
            return
        run = list(pending_valid)
        pending_valid.clear()
        if len(run) == 1:
            msg, ev = run[0]
            self._process_valid_event(msg, ev)
            completed.append(msg)
            return
        try:
            process_batch_fn([ev for _, ev in run])
        except Exception:
            for msg, ev in run:
                self._process_valid_event(msg, ev)
                completed.append(msg)
            return
        for msg, _ in run:
            completed.append(msg)

    def _finish_batch(
        self,
        messages: Sequence[Any],
        *,
        outcome: str,
        started: float,
    ) -> None:
        if not messages:
            self._metrics.detector_batch_completed(
                message_count=0,
                partition_count=0,
                outcome=outcome,
                duration_seconds=max(0.0, monotonic() - started),
            )
            return
        self._checkpoint()
        partition_count = self._commit_batch(messages)
        self._metrics.detector_batch_completed(
            message_count=len(messages),
            partition_count=partition_count,
            outcome=outcome,
            duration_seconds=max(0.0, monotonic() - started),
        )

    def _dead_letter(
        self,
        message: Any,
        *,
        reason_code: str,
        details: Sequence[str],
    ) -> None:
        self._dlq_publisher.publish(
            message,
            reason_code=reason_code,
            details=details,
        )
        self._metrics.dead_lettered(reason_code=reason_code)

    def _commit_batch(self, messages: Sequence[Any]) -> int:
        offsets_by_partition: dict[TopicPartition, list[int]] = {}
        for message in messages:
            partition = TopicPartition(message.topic, message.partition)
            offsets_by_partition.setdefault(partition, []).append(int(message.offset))
        position: dict[TopicPartition, OffsetAndMetadata] = {}
        for partition, offsets in offsets_by_partition.items():
            if any(
                current <= previous for previous, current in pairwise(offsets)
            ):
                raise RuntimeError("refusing to commit non-increasing Kafka offsets")
            # Kafka offsets may legitimately contain gaps (for example after
            # compaction).  Committing one past the last *handled* record is the
            # broker-defined safe position; no unhandled record is skipped.
            position[partition] = OffsetAndMetadata(offsets[-1] + 1, "")
        self._consumer.commit(offsets=position)
        self._metrics.offset_committed()
        return len(position)


def _parse_source_time_ms(raw: dict[str, object]) -> int | None:
    value = raw.get("source_time")
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return int(dt.timestamp() * 1000)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return int(dt.timestamp() * 1000)


def _is_stale_recovered_payload(
    raw: Any,
    *,
    now_ms: int,
    threshold_ms: int,
) -> bool:
    """Return True when a recovered event's source_time is already too old to emit."""
    if not isinstance(raw, dict):
        return False
    source_ms = _parse_source_time_ms(raw)
    if source_ms is None:
        return False
    max_age_ms = (
        max(threshold_ms, _CANDLE_MAX_SOURCE_AGE_MS)
        if str(raw.get("event_type") or "") == "candle"
        else threshold_ms
    )
    return (now_ms - source_ms) > max_age_ms


def _broker_event(message: Any, raw: dict[str, object]) -> BrokerEvent:
    canonical = json_dumps_bytes(raw)
    return BrokerEvent(
        event_id=str(raw["event_id"]),
        event_type=str(raw["event_type"]),
        topic=str(message.topic),
        partition_id=int(message.partition),
        offset_id=int(message.offset),
        payload_sha256=sha256(canonical).digest(),
        payload=raw,
    )


def _signal_serializer(settings: RuntimeSettings) -> Callable[[Any], bytes]:
    schema_id = settings.kafka_protobuf_schema_id_signal
    register = None
    if (
        settings.kafka_signal_value_format == "protobuf"
        and schema_id is None
        and settings.schema_registry_url
    ):
        proto_path = settings.proto_dir / "trigger_signal.proto"
        subject = schema_subject_for_topic(settings.kafka_signal_topic)

        def register() -> int:
            return register_protobuf_schema(
                settings.schema_registry_url or "",
                subject,
                proto_path,
            )

    return build_signal_value_serializer(
        format_name=settings.kafka_signal_value_format,
        schema_id=schema_id,
        register_schema=register,
    )


def _compression_type(value: str) -> str | None:
    normalized = (value or "").strip().lower()
    return None if normalized in {"", "none", "off", "plaintext"} else normalized


def _trigger_signal(signal: SignalRecord) -> TriggerSignal:
    return TriggerSignal(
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
