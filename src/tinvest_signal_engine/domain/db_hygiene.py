"""Pure domain models for scheduled database hygiene."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime


@dataclass(frozen=True, slots=True)
class DbHygienePolicy:
    """Bounded retention policy for Postgres operational tables."""

    observation_retention_hours: int = 25
    processed_event_retention_hours: int = 48
    delivery_retention_days: int = 14
    batch_size: int = 10_000
    max_batches_per_table: int = 200
    batch_pause_seconds: float = 0.05
    max_purge_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.observation_retention_hours < 24:
            raise ValueError("observation_retention_hours must be >= 24")
        if self.processed_event_retention_hours < 24:
            raise ValueError("processed_event_retention_hours must be >= 24")
        if self.delivery_retention_days < 7:
            raise ValueError("delivery_retention_days must be >= 7")
        if not 1 <= self.batch_size <= 50_000:
            raise ValueError("batch_size must be between 1 and 50000")
        if not 1 <= self.max_batches_per_table <= 500:
            raise ValueError("max_batches_per_table must be between 1 and 500")
        if self.batch_pause_seconds < 0:
            raise ValueError("batch_pause_seconds must be non-negative")
        if self.max_purge_seconds is not None and self.max_purge_seconds <= 0:
            raise ValueError("max_purge_seconds must be positive")


@dataclass(frozen=True, slots=True)
class DbHygieneReport:
    """Outcome summary of one hygiene run."""

    executed_at: datetime
    purged_observations: int
    purged_processed_events: int
    purged_deliveries: int
    vacuumed_tables: tuple[str, ...]
    table_sizes_bytes: dict[str, int]
    budget_exhausted: bool = False
