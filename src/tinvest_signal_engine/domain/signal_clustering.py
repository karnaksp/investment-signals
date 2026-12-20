"""Pure domain helper for 60-second correlated signal clustering."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime

CORRELATED_GROUPS: dict[str, tuple[str, ...]] = {
    "precious_metals": ("GD", "GL", "SV", "PT", "PD", "PLZL", "SELG", "UGLD", "GLDRUBF"),
    "sber": ("SBER", "SBERP", "SR"),
    "oil_gas": ("BR", "BM", "ROSN", "LKOH", "GAZP", "GZ", "NVTK", "SIBN", "TATN", "TATNP", "SNGS", "SNGSP", "TRNFP", "BANE", "RNFT"),
    "fx_rub": ("SI", "CR", "EU", "USDRUBF", "CNYRUBF", "EURRUBF"),
    "index": ("MX", "MM", "RI", "IMOEX", "IMOEXF"),
}

_FORTS_MONTH_CODES = frozenset("FGHJKMNQUVXZ")

_GROUP_LABELS_RU: dict[str, str] = {
    "precious_metals": "драгметаллы",
    "sber": "Сбер",
    "oil_gas": "нефтегаз",
    "fx_rub": "рубль/валюта",
    "index": "индекс",
}


def resolve_correlation_group(ticker: str) -> str | None:
    clean = (ticker or "").upper().strip().split("_", 1)[0]
    if not clean:
        return None
    for group, members in CORRELATED_GROUPS.items():
        if clean in members:
            return group
    if len(clean) == 4 and clean[2] in _FORTS_MONTH_CODES and clean[3].isdigit():
        root = clean[:2]
        for group, members in CORRELATED_GROUPS.items():
            if root in members:
                return group
    return None


@dataclass(frozen=True, slots=True)
class ClusterAnnotation:
    group_name: str
    group_label_ru: str
    leader_ticker: str
    follower_count: int
    is_secondary: bool
    badge_ru: str


def _normalize_direction(direction: str) -> str:
    d = (direction or "neutral").lower().strip()
    if (
        d in {"long", "up", "buy", "вверх"}
        or d.endswith(("_long", "_up"))
        or "sweep_low" in d
        or "bear_trap" in d
    ):
        return "long"
    if (
        d in {"short", "down", "sell", "вниз"}
        or d.endswith(("_short", "_down"))
        or "sweep_high" in d
        or "bull_trap" in d
    ):
        return "short"
    return d or "neutral"


class SignalClusterTracker:
    """Tracks recent signals per correlated group within a rolling window (default 60s)."""

    def __init__(self, *, window_seconds: float = 60.0) -> None:
        self._window = max(5.0, float(window_seconds))
        self._active: dict[tuple[str, str], tuple[str, float, int]] = {}

    def observe(
        self,
        *,
        ticker: str,
        direction: str,
        at: datetime,
    ) -> ClusterAnnotation | None:
        t_norm = (ticker or "").upper().strip().split("_", 1)[0]
        group = resolve_correlation_group(t_norm)
        if group is None:
            return None
        dir_key = _normalize_direction(direction)
        ts = at.timestamp()
        key = (group, dir_key)
        prev = self._active.get(key)
        if prev is None or (ts - prev[1]) > self._window:
            self._active[key] = (t_norm, ts, 0)
            return None
        leader, first_ts, count = prev
        if leader == t_norm:
            return None
        new_count = count + 1
        self._active[key] = (leader, first_ts, new_count)
        label = _GROUP_LABELS_RU.get(group, group)
        return ClusterAnnotation(
            group_name=group,
            group_label_ru=label,
            leader_ticker=leader,
            follower_count=new_count,
            is_secondary=True,
            badge_ru=f"Кластер «{label}»: ведомый за {leader} (+{new_count} за {int(self._window)}с)",
        )
