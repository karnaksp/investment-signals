"""Boundary mapper from research records to typed hypothesis features."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.hypothesis_formulas import (
    FeatureName,
    HypothesisFeatureSet,
    ObservedFeature,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


class ResearchHypothesisFeatureAdapter:
    @staticmethod
    def from_records(records: tuple[Mapping[str, object], ...]) -> HypothesisFeatureSet:
        return HypothesisFeatureSet.from_iterable(
            ResearchHypothesisFeatureAdapter._feature(record) for record in records
        )

    @staticmethod
    def _feature(record: Mapping[str, object]) -> ObservedFeature:
        try:
            return ObservedFeature(
                name=FeatureName(str(record["name"])),
                value=float(record["value"]),
                observed_at=_timestamp(record["observed_at"]),
                window_start=_timestamp(record["window_start"]),
                window_end=_timestamp(record["window_end"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"invalid research feature record: {exc}") from exc


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("feature timestamp must be RFC3339 text")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("feature timestamp must be timezone-aware")
    return parsed
