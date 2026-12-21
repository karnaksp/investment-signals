"""Pure domain helper for 60-second correlated signal clustering."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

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


def resolve_group_label_ru(group_name: str) -> str:
    return _GROUP_LABELS_RU.get(group_name, group_name)


def normalize_cluster_direction(direction: str) -> str:
    return _normalize_direction(direction)


@dataclass(frozen=True, slots=True)
class ClusterFollower:
    ticker: str
    move_pct: float | None = None
    signal_type: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "move_pct": self.move_pct,
            "signal_type": self.signal_type,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, object]) -> ClusterFollower:
        mp = raw.get("move_pct")
        return cls(
            ticker=str(raw.get("ticker") or ""),
            move_pct=float(mp) if mp is not None else None,  # type: ignore[arg-type]
            signal_type=str(raw.get("signal_type") or ""),
        )


@dataclass(frozen=True, slots=True)
class ClusterState:
    group_name: str
    direction: str
    leader_ticker: str
    chat_id: str
    message_id: int
    message_thread_id: int | None
    base_html: str
    created_at_ts: float
    followers: tuple[ClusterFollower, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "group_name": self.group_name,
            "direction": self.direction,
            "leader_ticker": self.leader_ticker,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "message_thread_id": self.message_thread_id,
            "base_html": self.base_html,
            "created_at_ts": self.created_at_ts,
            "followers": [f.to_dict() for f in self.followers],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, object]) -> ClusterState:
        tid = raw.get("message_thread_id")
        return cls(
            group_name=str(raw.get("group_name") or ""),
            direction=str(raw.get("direction") or "neutral"),
            leader_ticker=str(raw.get("leader_ticker") or ""),
            chat_id=str(raw.get("chat_id") or ""),
            message_id=int(raw.get("message_id") or 0),  # type: ignore[arg-type]
            message_thread_id=int(tid) if tid is not None else None,  # type: ignore[arg-type]
            base_html=str(raw.get("base_html") or ""),
            created_at_ts=float(raw.get("created_at_ts") or 0.0),  # type: ignore[arg-type]
            followers=tuple(
                ClusterFollower.from_dict(item)
                for item in (raw.get("followers") or ())  # type: ignore[union-attr]
                if isinstance(item, dict)
            ),
        )


def format_cluster_followers_line_html(
    group_name: str,
    followers: tuple[ClusterFollower, ...],
) -> str:
    """Format a compact cluster summary line appended to the leader Telegram message."""
    if not followers:
        return ""
    label = resolve_group_label_ru(group_name)
    parts: list[str] = []
    for f in followers[:6]:
        if f.move_pct is not None and abs(f.move_pct) >= 0.01:
            parts.append(f"<b>{f.ticker}</b> ({signed_float(f.move_pct, 2)}%)")
        else:
            parts.append(f"<b>{f.ticker}</b>")
    return f"🔗 Кластер «{label}»: также сработали " + ", ".join(parts)


def merge_cluster_message_html(
    base_html: str,
    *,
    group_name: str,
    followers: tuple[ClusterFollower, ...],
    max_len: int = 4096,
) -> str | None:
    """Append cluster summary line to leader HTML; return None if it exceeds max_len."""
    line = format_cluster_followers_line_html(group_name, followers)
    if not line:
        return base_html
    merged = f"{base_html.rstrip()}\n\n{line}"
    if len(merged) > max_len:
        return None
    return merged
