"""Application use case for safe ordered Postgres hygiene."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol

from tinvest_signal_engine.domain.db_hygiene import DbHygienePolicy, DbHygieneReport

if TYPE_CHECKING:
    from collections.abc import Callable


class DbHygieneStorePort(Protocol):
    """Port for bounded batched cleanup and maintenance."""

    def purge_published_observations(self, *, before: datetime, limit: int) -> int: ...

    def purge_unreferenced_processed_events(self, *, before: datetime, limit: int) -> int: ...

    def purge_delivered_outbox(self, *, before: datetime, limit: int) -> int: ...

    def vacuum_analyze(self, tables: tuple[str, ...]) -> tuple[str, ...]: ...

    def fetch_table_sizes_bytes(self, tables: tuple[str, ...]) -> dict[str, int]: ...


_VACUUM_TABLES: tuple[str, ...] = (
    "detector_observation_outbox",
    "processed_events",
    "delivery_outbox",
    "detector_state_snapshots",
    "market_signals",
    "signal_auto_verdicts",
    "signal_outcomes",
)


class DbHygieneUseCase:
    """Deletes expired operational rows in FK-safe order using small batches."""

    def __init__(
        self,
        *,
        store: DbHygieneStorePort,
        policy: DbHygienePolicy | None = None,
        clock: Callable[[], datetime] | None = None,
        sleeper: Callable[[float], None] | None = None,
    ) -> None:
        self._store = store
        self._policy = DbHygienePolicy() if policy is None else policy
        self._clock = clock or (lambda: datetime.now(tz=UTC))
        self._sleeper = sleeper or (lambda _s: None)

    def run(self) -> DbHygieneReport:
        now = self._clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("clock must return timezone-aware datetime")

        purged_obs = self._drain(
            lambda: self._store.purge_published_observations(
                before=now - timedelta(hours=self._policy.observation_retention_hours),
                limit=self._policy.batch_size,
            )
        )
        purged_events = self._drain(
            lambda: self._store.purge_unreferenced_processed_events(
                before=now - timedelta(hours=self._policy.processed_event_retention_hours),
                limit=self._policy.batch_size,
            )
        )
        purged_deliveries = self._drain(
            lambda: self._store.purge_delivered_outbox(
                before=now - timedelta(days=self._policy.delivery_retention_days),
                limit=self._policy.batch_size,
            )
        )
        vacuumed = self._store.vacuum_analyze(_VACUUM_TABLES)
        sizes = self._store.fetch_table_sizes_bytes(_VACUUM_TABLES)
        return DbHygieneReport(
            executed_at=now,
            purged_observations=purged_obs,
            purged_processed_events=purged_events,
            purged_deliveries=purged_deliveries,
            vacuumed_tables=vacuumed,
            table_sizes_bytes=sizes,
        )

    def _drain(self, purge_batch: Callable[[], int]) -> int:
        total = 0
        for _ in range(self._policy.max_batches_per_table):
            deleted = int(purge_batch())
            total += deleted
            if deleted < self._policy.batch_size:
                break
            if self._policy.batch_pause_seconds > 0:
                self._sleeper(self._policy.batch_pause_seconds)
        return total
