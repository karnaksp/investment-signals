from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar

import pytest

from tinvest_signal_engine.application.delivery import (
    DeliveryFailure,
    DurableDeliveryWorker,
)
from tinvest_signal_engine.application.reliable_processing import (
    BrokerEvent,
    DetectionBatch,
    ReliableEventProcessor,
    StoredEvent,
)
from tinvest_signal_engine.domain.delivery_recovery import (
    DeliveryFreshnessDecision,
)
from tinvest_signal_engine.domain.detector_observations import DetectorObservation
from tinvest_signal_engine.domain.reliable_processing import (
    DeliveryTask,
    PreparedSignal,
    SignalRecord,
)


@dataclass
class FakeMetrics:
    events: list[str] = field(default_factory=list)
    deliveries: list[str] = field(default_factory=list)

    def event_processed(self, **kwargs) -> None:
        self.events.append(str(kwargs["outcome"]))

    def dead_lettered(self, **kwargs) -> None:
        pass

    def offset_committed(self) -> None:
        pass

    def delivery_attempted(self, **kwargs) -> None:
        self.deliveries.append(str(kwargs["outcome"]))


def _signal() -> SignalRecord:
    timestamp = datetime(2026, 7, 1, tzinfo=UTC)
    return SignalRecord(
        signal_id="00000000-0000-0000-0000-000000000001",
        detected_at=timestamp,
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        source_event_type="trade",
        signal_type="price_jump",
        severity=2,
        metric_value=1.0,
        baseline_value=0.5,
        z_score=3.0,
        window_seconds=60,
        summary="signal",
        payload={"delivery_status": "delivered"},
        source_event_id="event-1",
        source_event_at=timestamp,
        signal_schema_version="1.0.0",
        expectation_catalog_version="1.0.0",
        detector_config_version="detector-1",
        delivery_config_version="delivery-1",
        cost_model_version="cost-1",
        provenance_status="complete",
    )


def _event() -> BrokerEvent:
    return BrokerEvent(
        event_id="event-1",
        event_type="trade",
        topic="marketdata.raw",
        partition_id=0,
        offset_id=42,
        payload_sha256=b"x" * 32,
        payload={"event_id": "event-1", "event_type": "trade"},
    )


def _observation() -> DetectorObservation:
    timestamp = datetime(2026, 7, 1, tzinfo=UTC)
    return DetectorObservation(
        observation_id="00000000-0000-0000-0000-000000000101",
        source_event_id="event-1",
        observed_at=timestamp,
        instrument_id="SBER_TQBR",
        source_event_type="trade",
        signal_type="price_jump",
        metric_value=1.0,
        baseline_value=0.5,
        z_score=2.0,
        threshold_value=3.0,
        threshold_passed=False,
        detector_passed=False,
        signal_emitted=False,
        window_seconds=60,
        sampling_policy_version="history-v1",
        detector_config_version="detector-1",
        expectation_catalog_version="catalog-1",
        provenance_status="complete",
    )


@dataclass
class FakeDetector:
    calls: int = 0
    restored: int = 0
    state_value: int = 0
    observed_states: list[int] = field(default_factory=list)
    fail_next_detect: bool = False

    def detect_batch(self, payload) -> DetectionBatch:
        del payload
        self.calls += 1
        self.state_value += 1
        self.observed_states.append(self.state_value)
        if self.fail_next_detect:
            self.fail_next_detect = False
            raise RuntimeError("detection adapter failed after mutation")
        return DetectionBatch(
            signals=(PreparedSignal(_signal()),),
            observations=(_observation(),),
        )

    def replace_state(self, checkpoints) -> None:
        del checkpoints
        self.restored += 1
        self.state_value = 0


@dataclass
class FakeStore:
    stored: StoredEvent | None = None
    fail_next_persist: bool = False
    observations: tuple[DetectorObservation, ...] = ()
    delivery_target_counts: tuple[int, ...] = ()

    def load_state_checkpoints(self):
        return ()

    def find_processed(self, event: BrokerEvent) -> StoredEvent | None:
        del event
        if self.stored is None:
            return None
        return StoredEvent(self.stored.signals, replayed=True)

    def persist_detection_once(self, event, batch) -> StoredEvent:
        del event
        if self.fail_next_persist:
            self.fail_next_persist = False
            raise RuntimeError("database unavailable")
        if self.stored is None:
            self.observations = batch.observations
            self.delivery_target_counts = tuple(
                len(item.delivery_targets) for item in batch.signals
            )
            self.stored = StoredEvent(
                tuple(item.signal for item in batch.signals),
                replayed=False,
            )
        return self.stored


@dataclass
class FakePublisher:
    fail_next: bool = False
    published: list[str] = field(default_factory=list)

    def publish(self, signals) -> None:
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("broker unavailable")
        self.published.extend(signal.signal_id for signal in signals)


def test_crash_after_database_commit_replays_without_duplicate_detection() -> None:
    detector = FakeDetector()
    store = FakeStore()
    publisher = FakePublisher(fail_next=True)
    processor = ReliableEventProcessor(
        detector=detector,
        store=store,
        publisher=publisher,
        metrics=FakeMetrics(),
    )

    with pytest.raises(RuntimeError, match="broker unavailable"):
        processor.process(_event())
    replayed = processor.process(_event())

    assert replayed.replayed is True
    assert detector.calls == 1
    assert detector.observed_states == [1]
    assert publisher.published == [_signal().signal_id]
    assert len(store.stored.signals) == 1  # type: ignore[union-attr]
    assert store.observations == (_observation(),)


def test_database_rollback_allows_retry_without_losing_signal() -> None:
    detector = FakeDetector()
    store = FakeStore(fail_next_persist=True)
    publisher = FakePublisher()
    processor = ReliableEventProcessor(
        detector=detector,
        store=store,
        publisher=publisher,
        metrics=FakeMetrics(),
    )

    with pytest.raises(RuntimeError, match="database unavailable"):
        processor.process(_event())
    stored = processor.process(_event())

    assert stored.replayed is False
    assert detector.calls == 2
    assert detector.restored == 1
    assert detector.observed_states == [1, 1]
    assert publisher.published == [_signal().signal_id]
    assert len(stored.signals) == 1


def test_complete_signal_provenance_requires_catalog_and_closed_status() -> None:
    with pytest.raises(ValueError, match="all versions"):
        replace(_signal(), expectation_catalog_version=None)
    with pytest.raises(ValueError, match="unsupported"):
        replace(_signal(), provenance_status="unknown")


def test_detection_failure_restores_durable_state_before_retry() -> None:
    detector = FakeDetector(fail_next_detect=True)
    store = FakeStore()
    processor = ReliableEventProcessor(
        detector=detector,
        store=store,
        publisher=FakePublisher(),
        metrics=FakeMetrics(),
    )

    with pytest.raises(RuntimeError, match="after mutation"):
        processor.process(_event())
    processor.process(_event())

    assert detector.observed_states == [1, 1]
    assert detector.restored == 1


def test_reprocessed_stale_signal_remains_local_without_delivery_target() -> None:
    class StaleDetector(FakeDetector):
        def detect_batch(self, payload) -> DetectionBatch:
            del payload
            self.calls += 1
            stale = replace(
                _signal(),
                payload={
                    "delivery_status": "suppressed",
                    "delivery_reason_code": "delivery_event_age_exceeded",
                    "delivery_recovery_only": True,
                },
            )
            return DetectionBatch(signals=(PreparedSignal(stale),))

    detector = StaleDetector()
    store = FakeStore()
    metrics = FakeMetrics()
    processor = ReliableEventProcessor(
        detector=detector,
        store=store,
        publisher=FakePublisher(),
        metrics=metrics,
    )

    first = processor.process(_event())
    replayed = processor.process(_event())

    assert first.signals[0].payload["delivery_reason_code"] == (
        "delivery_event_age_exceeded"
    )
    assert replayed.replayed is True
    assert detector.calls == 1
    assert store.delivery_target_counts == (0,)
    assert metrics.events == ["stored", "replayed"]


@dataclass
class FakeQueue:
    task: DeliveryTask | None
    failures: list[tuple[bool, int]] = field(default_factory=list)
    failure_reasons: list[str] = field(default_factory=list)
    delivered: int = 0

    def claim(self, **_kwargs) -> DeliveryTask | None:
        task, self.task = self.task, None
        return task

    def mark_delivered(self, task, **_kwargs) -> None:
        del task
        self.delivered += 1

    def mark_failed(self, task, **kwargs) -> None:
        self.failures.append((bool(kwargs["dead_letter"]), task.attempt_count))
        self.failure_reasons.append(str(kwargs["reason_code"]))


@dataclass
class FakeSender:
    failure: str | None = None
    sent: int = 0

    def send(self, task: DeliveryTask) -> None:
        del task
        self.sent += 1
        if self.failure:
            raise DeliveryFailure(self.failure)


def _delivery_task(
    attempt_count: int,
    *,
    previous_error_code: str | None = None,
) -> DeliveryTask:
    return DeliveryTask(
        outbox_id="00000000-0000-0000-0000-000000000002",
        signal_id=_signal().signal_id,
        destination_type="webhook",
        payload={},
        attempt_count=attempt_count,
        previous_error_code=previous_error_code,
    )


def _worker(
    queue: FakeQueue,
    sender: FakeSender,
    metrics: FakeMetrics,
    *,
    recovery_guard=None,
):
    now = datetime(2026, 7, 1, tzinfo=UTC)
    return DurableDeliveryWorker(
        queue=queue,
        sender=sender,
        metrics=metrics,
        clock=lambda: now,
        lease_seconds=30,
        maximum_attempts=3,
        retry_base_seconds=5,
        retry_maximum_seconds=60,
        recovery_guard=recovery_guard,
    )


def test_delivery_failure_is_retried_before_limit() -> None:
    queue = FakeQueue(_delivery_task(2))
    metrics = FakeMetrics()

    result = _worker(queue, FakeSender("delivery_timeout"), metrics).run_once()

    assert result.outcome == "retry"
    assert queue.failures == [(False, 2)]
    assert metrics.deliveries == ["retry"]


def test_delivery_failure_moves_to_dead_letter_at_limit() -> None:
    queue = FakeQueue(_delivery_task(3))
    metrics = FakeMetrics()

    result = _worker(queue, FakeSender("delivery_http_500"), metrics).run_once()

    assert result.outcome == "dead_letter"
    assert queue.failures == [(True, 3)]
    assert metrics.deliveries == ["dead_letter"]


def test_stale_queued_delivery_is_terminally_suppressed_before_sender() -> None:
    class StaleGuard:
        def evaluate(self, task: DeliveryTask) -> DeliveryFreshnessDecision:
            del task
            return DeliveryFreshnessDecision(
                allow_external_delivery=False,
                reason_code="delivery_event_age_exceeded",
                event_age_seconds=600.0,
                maximum_event_age_seconds=120,
                source_session="2026-07-01",
                evaluated_session="2026-07-01",
            )

    queue = FakeQueue(_delivery_task(1))
    sender = FakeSender()
    metrics = FakeMetrics()

    result = _worker(
        queue,
        sender,
        metrics,
        recovery_guard=StaleGuard(),
    ).run_once()

    assert result.outcome == "suppressed_stale"
    assert sender.sent == 0
    assert queue.failures == [(True, 1)]
    assert queue.failure_reasons == ["delivery_event_age_exceeded"]
    assert metrics.deliveries == ["suppressed_stale"]


def test_admitted_transient_retry_is_not_rejected_as_stale() -> None:
    class StaleGuard:
        def evaluate(self, task: DeliveryTask) -> DeliveryFreshnessDecision:
            del task
            raise AssertionError("admitted retry must not repeat the freshness gate")

    queue = FakeQueue(
        _delivery_task(
            2,
            previous_error_code="delivery_network_error",
        )
    )
    sender = FakeSender()
    metrics = FakeMetrics()

    result = _worker(
        queue,
        sender,
        metrics,
        recovery_guard=StaleGuard(),
    ).run_once()

    assert result.outcome == "delivered"
    assert sender.sent == 1
    assert queue.delivered == 1


def test_permanent_delivery_failure_is_dead_lettered_immediately() -> None:
    queue = FakeQueue(_delivery_task(1))
    metrics = FakeMetrics()

    result = _worker(
        queue,
        FakeSender("telegram_not_configured"),
        metrics,
    ).run_once()

    assert result.outcome == "dead_letter"
    assert queue.failures == [(True, 1)]
    assert queue.failure_reasons == ["telegram_not_configured"]


def test_redis_runtime_uses_aof_and_noeviction() -> None:
    config = (Path(__file__).resolve().parents[1] / "conf" / "redis.conf").read_text(
        encoding="utf-8"
    )

    assert "appendonly yes" in config
    assert "appendfsync everysec" in config
    assert "maxmemory-policy noeviction" in config


def test_process_batch_persists_new_events_in_one_call_and_restores_on_error() -> None:
    class BatchCapableStore(FakeStore):
        batch_calls = 0
        fail_batch = False
        seen_ids: ClassVar[set[str]] = set()

        def has_any_processed(self, events) -> bool:
            return any(ev.event_id in self.seen_ids for ev in events)

        def persist_detection_batch(self, events, batches):
            self.batch_calls += 1
            if self.fail_batch:
                self.fail_batch = False
                raise RuntimeError("batch tx failed")
            results = []
            for ev, b in zip(events, batches, strict=True):
                self.seen_ids.add(ev.event_id)
                results.append(
                    StoredEvent(
                        signals=tuple(item.signal for item in b.signals),
                        replayed=False,
                    )
                )
            return tuple(results)

    detector = FakeDetector()
    store = BatchCapableStore()
    store.fail_batch = True
    publisher = FakePublisher()
    metrics = FakeMetrics()
    processor = ReliableEventProcessor(
        detector=detector,
        store=store,
        publisher=publisher,
        metrics=metrics,
    )
    events = [
        replace(_event(), event_id="ev-1", offset_id=10),
        replace(_event(), event_id="ev-2", offset_id=11),
    ]

    with pytest.raises(RuntimeError, match="batch tx failed"):
        processor.process_batch(events)
    assert detector.restored == 1

    stored = processor.process_batch(events)
    assert len(stored) == 2
    assert store.batch_calls == 2
    assert len(publisher.published) == 2
    assert metrics.events == ["stored", "stored"]


def test_postgres_persist_detection_batch_inserts_observations_in_one_unnest() -> None:
    from hashlib import sha256

    from tinvest_signal_engine.adapters.postgres_reliability import (
        PostgresReliableProcessingStore,
    )
    from tinvest_signal_engine.application.reliable_processing import (
        DetectionBatch,
        DetectorStateCheckpoint,
    )
    from tinvest_signal_engine.domain.detector_observations import DetectorObservation
    from tinvest_signal_engine.domain.reliable_processing import EventReplayConflict

    def _obs(obs_id: str, event_id: str, metric: float = 1.0) -> DetectorObservation:
        return DetectorObservation(
            observation_id=obs_id,
            source_event_id=event_id,
            observed_at=datetime(2026, 7, 14, 10, 0, tzinfo=UTC),
            instrument_id="SBER_TQBR",
            source_event_type="trade",
            signal_type="price_jump",
            metric_value=metric,
            baseline_value=0.5,
            z_score=2.0,
            threshold_value=3.0,
            threshold_passed=False,
            detector_passed=False,
            signal_emitted=False,
            window_seconds=60,
            sampling_policy_version="history-v1",
            detector_config_version="cfg-1",
            expectation_catalog_version="cat-1",
            provenance_status="complete",
        )

    class _FakeCursor:
        def __init__(self, responses: list[list[dict[str, object]]]) -> None:
            self.queries: list[tuple[str, object]] = []
            self._responses = list(responses)
            self._current: list[dict[str, object]] = []

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def execute(self, sql: str, params: object = None) -> None:
            self.queries.append((sql, params))
            if sql.lstrip().startswith(("INSERT", "SELECT")):
                self._current = self._responses.pop(0) if self._responses else []
            else:
                self._current = []

        def fetchall(self):
            return list(self._current)

        def fetchone(self):
            return self._current[0] if self._current else None

    class _FakeConn:
        def __init__(self, cursor: _FakeCursor) -> None:
            self._cursor = cursor

        def transaction(self):
            from contextlib import nullcontext

            return nullcontext()

        def cursor(self, **_kw):
            return self._cursor

    ev1 = replace(
        _event(),
        event_id="ev-1",
        offset_id=1,
        payload={"event_id": "ev-1", "event_type": "trade", "instrument_id": "SBER_TQBR"},
    )
    ev2 = replace(
        _event(),
        event_id="ev-2",
        offset_id=2,
        payload={"event_id": "ev-2", "event_type": "trade", "instrument_id": "SBER_TQBR"},
    )
    ckpt = DetectorStateCheckpoint(
        instrument_id="SBER_TQBR",
        state_schema_version="v1",
        detector_config_version="cfg-1",
        payload=b"{}",
        payload_sha256=sha256(b"{}").digest(),
    )
    b1 = DetectionBatch(
        observations=(_obs("00000000-0000-0000-0000-000000000001", "ev-1"),),
        checkpoint=ckpt,
    )
    b2 = DetectionBatch(
        observations=(
            _obs("00000000-0000-0000-0000-000000000002", "ev-2"),
            _obs("00000000-0000-0000-0000-000000000003", "ev-2", metric=2.0),
        ),
        checkpoint=ckpt,
    )

    # Fast path: all 3 observations inserted in a single unnest statement.
    cur_ok = _FakeCursor([
        [{"event_id": "ev-1"}, {"event_id": "ev-2"}],
        [
            {"observation_id": "00000000-0000-0000-0000-000000000001"},
            {"observation_id": "00000000-0000-0000-0000-000000000002"},
            {"observation_id": "00000000-0000-0000-0000-000000000003"},
        ],
        [{"source_event_id": "ev-2"}],
    ])
    store_ok = PostgresReliableProcessingStore(_FakeConn(cur_ok), signal_table="market_signals")
    stored = store_ok.persist_detection_batch([ev1, ev2], [b1, b2])
    assert len(stored) == 2
    obs_inserts = [q for q in cur_ok.queries if "INSERT INTO detector_observation_outbox" in q[0]]
    assert len(obs_inserts) == 1
    assert "unnest(%s::uuid[], %s::text[], %s::jsonb[])" in obs_inserts[0][0]
    assert len(obs_inserts[0][1][0]) == 3

    # Conflict path with mismatched existing payload raises EventReplayConflict.
    cur_bad = _FakeCursor([
        [{"event_id": "ev-1"}, {"event_id": "ev-2"}],
        [
            {"observation_id": "00000000-0000-0000-0000-000000000001"},
            {"observation_id": "00000000-0000-0000-0000-000000000002"},
        ],
        [
            {
                "observation_id": "00000000-0000-0000-0000-000000000003",
                "source_event_id": "ev-2",
                "payload_json": {"tampered": True},
            }
        ],
    ])
    store_bad = PostgresReliableProcessingStore(_FakeConn(cur_bad), signal_table="market_signals")
    with pytest.raises(EventReplayConflict):
        store_bad.persist_detection_batch([ev1, ev2], [b1, b2])
    assert any("ANY(%s::uuid[])" in q[0] for q in cur_bad.queries)

    # Replay path with identical existing payload succeeds.
    from tinvest_signal_engine.adapters.postgres_reliability import (
        detector_observation_to_dict,
    )

    obs3 = _obs("00000000-0000-0000-0000-000000000003", "ev-2", metric=2.0)
    cur_replay = _FakeCursor([
        [{"event_id": "ev-1"}, {"event_id": "ev-2"}],
        [
            {"observation_id": "00000000-0000-0000-0000-000000000001"},
            {"observation_id": "00000000-0000-0000-0000-000000000002"},
        ],
        [
            {
                "observation_id": "00000000-0000-0000-0000-000000000003",
                "source_event_id": "ev-2",
                "payload_json": detector_observation_to_dict(obs3),
            }
        ],
        [{"source_event_id": "ev-2"}],
    ])
    store_replay = PostgresReliableProcessingStore(_FakeConn(cur_replay), signal_table="market_signals")
    assert len(store_replay.persist_detection_batch([ev1, ev2], [b1, b2])) == 2
