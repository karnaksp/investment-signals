"""Unit tests for Phase 1 DB hygiene and outcome worker idle backoff."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Event

import pytest

from tinvest_signal_engine.application.db_hygiene import DbHygieneUseCase
from tinvest_signal_engine.domain.db_hygiene import DbHygienePolicy
from tinvest_signal_engine.services.signal_outcome_worker import run_worker_loop


@dataclass
class FakeHygieneStore:
    obs_batches: list[int] = field(default_factory=list)
    event_batches: list[int] = field(default_factory=list)
    delivery_batches: list[int] = field(default_factory=list)
    order: list[str] = field(default_factory=list)

    def purge_published_observations(self, *, before: datetime, limit: int) -> int:
        del before, limit
        self.order.append("obs")
        return self.obs_batches.pop(0) if self.obs_batches else 0

    def purge_unreferenced_processed_events(self, *, before: datetime, limit: int) -> int:
        del before, limit
        self.order.append("events")
        return self.event_batches.pop(0) if self.event_batches else 0

    def purge_delivered_outbox(self, *, before: datetime, limit: int) -> int:
        del before, limit
        self.order.append("deliveries")
        return self.delivery_batches.pop(0) if self.delivery_batches else 0

    def vacuum_analyze(self, tables: tuple[str, ...]) -> tuple[str, ...]:
        self.order.append("vacuum")
        return tables

    def fetch_table_sizes_bytes(self, tables: tuple[str, ...]) -> dict[str, int]:
        return dict.fromkeys(tables, 1024)


def test_db_hygiene_runs_in_fk_safe_order_with_bounded_batches() -> None:
    store = FakeHygieneStore(
        obs_batches=[100, 40],
        event_batches=[100, 100, 15],
        delivery_batches=[12],
    )
    sleeps: list[float] = []
    use_case = DbHygieneUseCase(
        store=store,
        policy=DbHygienePolicy(batch_size=100, max_batches_per_table=5, batch_pause_seconds=0.05),
        clock=lambda: datetime(2026, 12, 19, 2, 15, tzinfo=UTC),
        sleeper=sleeps.append,
    )
    report = use_case.run()

    assert report.purged_observations == 140
    assert report.purged_processed_events == 215
    assert report.purged_deliveries == 12
    assert store.order == ["obs", "obs", "events", "events", "events", "deliveries", "vacuum"]
    assert sleeps == [0.05, 0.05, 0.05]


def test_db_hygiene_policy_rejects_unsafe_retention() -> None:
    with pytest.raises(ValueError, match="observation_retention_hours must be >= 24"):
        DbHygienePolicy(observation_retention_hours=12)
    with pytest.raises(ValueError, match="processed_event_retention_hours must be >= 24"):
        DbHygienePolicy(processed_event_retention_hours=6)
    with pytest.raises(ValueError, match="delivery_retention_days must be >= 7"):
        DbHygienePolicy(delivery_retention_days=1)


def test_outcome_worker_backs_off_when_idle_and_resets_on_work() -> None:
    @dataclass
    class _Result:
        scanned: int
        stored: int = 0
        pending: int = 0
        reason_counts: dict[str, int] = field(default_factory=dict)

    class _FakeWorker:
        def __init__(self) -> None:
            self.seq = [_Result(0), _Result(0), _Result(0), _Result(1, stored=1), _Result(0)]

        def process_due(self, *, now: datetime, limit: int) -> _Result:
            del now, limit
            return self.seq.pop(0)

    class _RecordingEvent(Event):
        def __init__(self, max_waits: int) -> None:
            super().__init__()
            self.waits: list[float] = []
            self._max_waits = max_waits

        def wait(self, timeout: float | None = None) -> bool:
            self.waits.append(float(timeout or 0.0))
            if len(self.waits) >= self._max_waits:
                self.set()
            return self.is_set()

    stop = _RecordingEvent(max_waits=4)
    run_worker_loop(
        _FakeWorker(),  # type: ignore[arg-type]
        batch_size=10,
        poll_seconds=5.0,
        max_idle_poll_seconds=30.0,
        stop_event=stop,
    )
    assert stop.waits == [5.0, 10.0, 20.0, 5.0]
