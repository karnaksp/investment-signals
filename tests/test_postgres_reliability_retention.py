from __future__ import annotations

from datetime import UTC, datetime
from typing import Self

from tinvest_signal_engine.adapters.postgres_reliability import (
    PostgresObservationPublicationQueue,
)
from tinvest_signal_engine.domain.market_schedule import MarketSchedule
from tinvest_signal_engine.services.observation_worker import (
    should_purge_processed_events,
)


class _Cursor:
    def __init__(self) -> None:
        self.rowcount = 37
        self.statement = ""
        self.params: tuple[object, ...] = ()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, statement: str, params: tuple[object, ...]) -> None:
        self.statement = statement
        self.params = params


class _Connection:
    def __init__(self) -> None:
        self.last_cursor: _Cursor | None = None

    def cursor(self) -> _Cursor:
        self.last_cursor = _Cursor()
        return self.last_cursor


def test_processed_event_purge_uses_bounded_physical_row_deletes() -> None:
    connection = _Connection()
    queue = PostgresObservationPublicationQueue(connection)  # type: ignore[arg-type]
    before = datetime(2026, 8, 1, tzinfo=UTC)

    assert queue.purge_processed_events(before=before, limit=5_000) == 37

    assert connection.last_cursor is not None
    sql = connection.last_cursor.statement
    assert "snapshot_events AS MATERIALIZED" in sql
    assert "WHERE source_event_id IS NOT NULL" in sql
    assert "purgeable AS MATERIALIZED" in sql
    assert "SELECT inbox.ctid" in sql
    assert "inbox.event_id NOT IN" in sql
    assert "SELECT source_event_id" in sql
    assert "FROM snapshot_events" in sql
    assert "ORDER BY inbox.processed_at" in sql
    assert "target.ctid = purgeable.ctid" in sql
    assert "OFFSET 0" not in sql
    assert connection.last_cursor.params == (before, 5_000)


def test_published_observation_purge_uses_bounded_retention_index_order() -> None:
    connection = _Connection()
    queue = PostgresObservationPublicationQueue(connection)  # type: ignore[arg-type]
    before = datetime(2026, 8, 1, tzinfo=UTC)

    assert queue.purge_published(before=before, limit=50_000) == 37

    assert connection.last_cursor is not None
    sql = connection.last_cursor.statement
    assert "WITH purgeable AS MATERIALIZED" in sql
    assert "status = 'published'" in sql
    assert "INTERVAL '24 hours'" in sql
    assert "ORDER BY published_at, observation_id" in sql
    assert connection.last_cursor.params == (before, 50_000)


def test_processed_event_purge_runs_only_outside_live_collection() -> None:
    schedule = MarketSchedule()

    assert not should_purge_processed_events(
        now=datetime(2026, 8, 4, 18, 0, tzinfo=UTC),
        market_schedule=schedule,
    )
    assert should_purge_processed_events(
        now=datetime(2026, 8, 4, 21, 0, tzinfo=UTC),
        market_schedule=schedule,
    )
    assert should_purge_processed_events(
        # Saturday noon in Moscow: no live collection to protect.
        now=datetime(2026, 8, 8, 9, 0, tzinfo=UTC),
        market_schedule=schedule,
    )
    assert should_purge_processed_events(
        now=datetime(2026, 8, 4, 18, 0, tzinfo=UTC),
        market_schedule=schedule,
        allow_live_window=True,
    )


def test_resolve_purge_batch_budget_respects_live_opt_in() -> None:
    from tinvest_signal_engine.services.observation_worker import (
        _resolve_purge_batch_budget,
    )

    schedule = MarketSchedule()
    live_now = datetime(2026, 8, 4, 18, 0, tzinfo=UTC)
    offhours_now = datetime(2026, 8, 4, 21, 0, tzinfo=UTC)

    assert _resolve_purge_batch_budget(
        now=live_now,
        market_schedule=schedule,
        allow_live_window=False,
    ) == (0, 0.0)
    assert _resolve_purge_batch_budget(
        now=live_now,
        market_schedule=schedule,
        allow_live_window=True,
    ) == (5, 0.5)
    assert _resolve_purge_batch_budget(
        now=offhours_now,
        market_schedule=schedule,
        allow_live_window=True,
    ) == (20, 0.2)


def test_purge_expired_storage_drains_until_partial_batch_or_max_batches() -> None:
    from types import SimpleNamespace

    from tinvest_signal_engine.services.observation_worker import (
        _purge_expired_storage,
    )

    class _FakeQueue:
        def __init__(self, obs_counts: list[int], ev_counts: list[int]) -> None:
            self._obs = list(obs_counts)
            self._ev = list(ev_counts)
            self.obs_calls = 0
            self.ev_calls = 0

        def purge_published(self, *, before, limit):
            del before, limit
            self.obs_calls += 1
            return self._obs.pop(0) if self._obs else 0

        def purge_processed_events(self, *, before, limit):
            del before, limit
            self.ev_calls += 1
            return self._ev.pop(0) if self._ev else 0

    sleeps: list[float] = []
    settings = SimpleNamespace(
        observation_retention_hours=24,
        observation_purge_batch_size=100,
        processed_event_retention_days=1,
        processed_event_purge_batch_size=100,
    )
    queue = _FakeQueue(obs_counts=[100, 100, 42, 100], ev_counts=[100, 100, 100, 100])
    purged_obs, purged_ev = _purge_expired_storage(
        queue=queue,
        utc_now=datetime(2026, 8, 8, 9, 0, tzinfo=UTC),
        settings=settings,
        max_batches=3,
        pause_seconds=0.2,
        sleeper=sleeps.append,
    )

    assert purged_obs == 242
    assert queue.obs_calls == 3
    assert purged_ev == 300
    assert queue.ev_calls == 3
    # 2 pauses between 3 obs batches + 2 pauses between 3 ev batches.
    assert sleeps == [0.2, 0.2, 0.2, 0.2]
