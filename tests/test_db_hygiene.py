"""Unit tests for Phase 1 DB hygiene and outcome worker idle backoff."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Event

import pytest

from tinvest_signal_engine.adapters.postgres_hygiene import PostgresDbHygieneStore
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
    assert report.budget_exhausted is False
    assert store.order == ["obs", "obs", "events", "events", "events", "deliveries", "vacuum"]
    assert sleeps == [0.05, 0.05, 0.05]


def test_db_hygiene_stops_events_at_soft_deadline_and_still_runs_deliveries_and_vacuum() -> None:
    now_mono = [0.0]

    @dataclass
    class _TimedStore(FakeHygieneStore):
        def purge_unreferenced_processed_events(self, *, before: datetime, limit: int) -> int:
            del before, limit
            self.order.append("events")
            now_mono[0] += 4.2
            return self.event_batches.pop(0) if self.event_batches else 0

    store = _TimedStore(
        obs_batches=[40],
        event_batches=[100, 100, 100],
        delivery_batches=[12],
    )
    sleeps: list[float] = []
    use_case = DbHygieneUseCase(
        store=store,
        policy=DbHygienePolicy(
            batch_size=100,
            max_batches_per_table=10,
            batch_pause_seconds=1.0,
            max_purge_seconds=10.0,
        ),
        clock=lambda: datetime(2026, 12, 28, 2, 15, tzinfo=UTC),
        sleeper=sleeps.append,
        monotonic=lambda: now_mono[0],
    )
    report = use_case.run()

    # With max_purge_seconds=10.0, soft_deadline=9.0 (1.0 reserved for deliveries).
    # After 2 event batches (t=8.4), sleep is skipped (8.4+1.0 >= 9.0) and deliveries + vacuum still run.
    assert report.purged_observations == 40
    assert report.purged_processed_events == 200
    assert report.purged_deliveries == 12
    assert report.budget_exhausted is True
    assert store.order == ["obs", "events", "events", "deliveries", "vacuum"]
    assert sleeps == [1.0]


def test_db_hygiene_policy_rejects_unsafe_retention() -> None:
    with pytest.raises(ValueError, match="observation_retention_hours must be >= 24"):
        DbHygienePolicy(observation_retention_hours=12)
    with pytest.raises(ValueError, match="processed_event_retention_hours must be >= 24"):
        DbHygienePolicy(processed_event_retention_hours=6)
    with pytest.raises(ValueError, match="delivery_retention_days must be >= 7"):
        DbHygienePolicy(delivery_retention_days=1)
    with pytest.raises(ValueError, match="max_purge_seconds must be positive"):
        DbHygienePolicy(max_purge_seconds=0)


def test_postgres_hygiene_store_uses_array_anti_filter_and_restores_statement_timeout() -> None:
    executed: list[tuple[str, object]] = []

    class _FakeCursor:
        rowcount = 42

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def execute(self, sql: str, params: object = None) -> None:
            executed.append((sql, params))
            if sql.startswith("VACUUM (ANALYZE) public.failing_table"):
                raise RuntimeError("boom")

        def fetchone(self) -> tuple[str]:
            return ("public.ok",)

    class _FakeConn:
        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    store = PostgresDbHygieneStore(_FakeConn())
    deleted = store.purge_unreferenced_processed_events(
        before=datetime(2026, 12, 26, 0, 0, tzinfo=UTC),
        limit=1000,
    )
    assert deleted == 42
    sql_text = executed[0][0]
    assert "ANY(" in sql_text
    assert "WHERE source_event_id IS NOT NULL" in sql_text
    assert "LEFT JOIN snapshot_events" not in sql_text

    executed.clear()
    with pytest.raises(RuntimeError, match="boom"):
        store.vacuum_analyze(("failing_table",))
    statements = [item[0] for item in executed]
    assert statements[0] == "SET statement_timeout = 180000"
    assert statements[-1] == "RESET statement_timeout"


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
