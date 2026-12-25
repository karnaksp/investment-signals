"""Pure domain logic for checking T-Invest short availability on TQBR equities."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

_NON_DIRECTIONAL_ANOMALY_TYPES = frozenset(
    {
        "price_jump",
        "volume_spike",
        "aggressive_trade_burst",
        "orderbook_imbalance",
        "liquidity_vacuum",
        "futures_positioning",
    }
)
_SHORT_DIRECTION_VALUES = frozenset({"short", "sell", "down", "bear", "bearish"})


@dataclass(frozen=True)
class ShortabilitySnapshot:
    """Cached snapshot of TQBR equities shortable vs unshortable in T-Invest."""

    shortable_tickers: frozenset[str]
    unshortable_tickers: frozenset[str]

    @property
    def is_populated(self) -> bool:
        return bool(self.shortable_tickers or self.unshortable_tickers)


def extract_class_code(
    class_code: str | None,
    instrument_id: str | None = None,
) -> str:
    """Resolve uppercase MOEX class code from explicit field or instrument_id suffix."""
    raw = str(class_code or "").strip().upper()
    if raw:
        return raw
    iid = str(instrument_id or "").strip().upper()
    if "_" in iid:
        return iid.rsplit("_", 1)[-1].strip()
    return ""


def is_directional_short_signal(
    signal_type: str,
    payload: Mapping[str, object] | None = None,
    *,
    direction: str | None = None,
) -> bool:
    """Return True only for actionable directional SHORT signals.

    Non-directional anomaly alerts (price_jump, volume_spike, aggressive_trade_burst,
    orderbook_imbalance, liquidity_vacuum, futures_positioning) return False even when
    their payload carries a downward side/direction so holders still see warnings.
    """
    if direction is not None:
        return str(direction).strip().lower() in _SHORT_DIRECTION_VALUES
    norm_type = str(signal_type or "").strip().lower()
    if norm_type in _NON_DIRECTIONAL_ANOMALY_TYPES:
        return False
    if norm_type.endswith("_short"):
        return True
    if payload:
        raw_dir = str(payload.get("direction") or payload.get("side") or "").strip().lower()
        if raw_dir in _SHORT_DIRECTION_VALUES:
            return True
    return False


def is_short_allowed_for_instrument(
    ticker: str,
    class_code: str | None,
    *,
    snapshot: ShortabilitySnapshot | None,
    instrument_id: str | None = None,
) -> bool:
    """Return whether opening a SHORT position is allowed for the instrument.

    - Non-TQBR instruments (e.g. SPBFUT, SPBDMFUT, CETS) are always allowed.
    - Missing/empty snapshots fail open so transient API/cache outages do not silence shorts.
    - Populated snapshots allow TQBR tickers in ``shortable_tickers`` and block all others.
    """
    norm_cc = extract_class_code(class_code, instrument_id)
    if norm_cc != "TQBR":
        return True
    if snapshot is None or not snapshot.is_populated:
        return True
    norm_ticker = str(ticker or "").strip().upper()
    if norm_ticker in snapshot.shortable_tickers:
        return True
    if norm_ticker in snapshot.unshortable_tickers:
        return False
    return False
