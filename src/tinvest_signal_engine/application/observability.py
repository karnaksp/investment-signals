"""Application-owned observability port."""

from __future__ import annotations

from typing import Protocol, TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


class ReliabilityMetrics(Protocol):
    def event_processed(
        self,
        *,
        event_type: str,
        outcome: str,
        signal_types: Sequence[str],
        duration_seconds: float,
    ) -> None: ...

    def dead_lettered(self, *, reason_code: str) -> None: ...

    def offset_committed(self) -> None: ...

    def detector_batch_completed(
        self,
        *,
        message_count: int,
        partition_count: int,
        outcome: str,
        duration_seconds: float,
    ) -> None: ...

    def delivery_attempted(
        self,
        *,
        destination_type: str,
        outcome: str,
        attempt_count: int,
    ) -> None: ...
